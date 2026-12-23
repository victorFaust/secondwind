// Package secondwind runs multi-step workflows that survive crashes.
//
// Every finished step is saved to a journal file before the workflow moves on.
// After a crash, Recover runs each unfinished workflow again from the top, and
// steps that already finished return their saved result instead of running again.
//
// A step that was running when the process died has no saved result, so it runs
// again. Steps therefore need to be safe to repeat. Context.Key gives each step a
// stable key to pass to other systems as an idempotency key.
//
// The code between steps must do the same thing on every run: anything that can
// change, such as the time, a random number or a network call, belongs in a step.
package secondwind

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	// ErrNotFound means no workflow was started with that ID.
	ErrNotFound = errors.New("secondwind: workflow not found")
	// ErrFailed means the workflow returned an error. It is not run again.
	ErrFailed = errors.New("secondwind: workflow failed")
)

// Engine runs workflows and keeps their progress in one journal file.
type Engine struct {
	journal   *journal
	workflows map[string]func(*Context, json.RawMessage) (any, error)
	sleep     func(time.Duration) // replaced in tests

	mu    sync.Mutex
	runs  map[string]*run
	order []string
}

type run struct {
	name   string
	input  json.RawMessage
	steps  map[string]json.RawMessage
	result json.RawMessage
	done   bool
	failed string
}

// Open loads the journal at path, creating it if needed.
func Open(path string) (*Engine, error) {
	j, err := openJournal(path)
	if err != nil {
		return nil, err
	}
	e := &Engine{
		journal:   j,
		workflows: map[string]func(*Context, json.RawMessage) (any, error){},
		runs:      map[string]*run{},
		sleep:     time.Sleep,
	}
	for _, rec := range j.records {
		e.apply(rec)
	}
	return e, nil
}

// Close closes the journal file.
func (e *Engine) Close() error { return e.journal.close() }

// Register adds a workflow under a name. Register every workflow before Recover.
func Register[In, Out any](e *Engine, name string, fn func(ctx *Context, input In) (Out, error)) {
	e.workflows[name] = func(c *Context, raw json.RawMessage) (any, error) {
		var input In
		if err := json.Unmarshal(raw, &input); err != nil {
			return nil, fmt.Errorf("decode input: %w", err)
		}
		return fn(c, input)
	}
}

// Start saves a new workflow so that it survives a crash, without running it yet.
// Starting the same ID again does nothing, so a caller that is unsure can retry.
func (e *Engine) Start(id, name string, input any) error {
	if _, ok := e.workflows[name]; !ok {
		return fmt.Errorf("secondwind: workflow %q is not registered", name)
	}
	e.mu.Lock()
	existing := e.runs[id]
	e.mu.Unlock()
	if existing != nil {
		if existing.name != name {
			return fmt.Errorf("secondwind: ID %q already belongs to a %q workflow", id, existing.name)
		}
		return nil
	}
	data, err := json.Marshal(input)
	if err != nil {
		return err
	}
	return e.record(record{Workflow: id, Kind: kindStarted, Name: name, Data: data})
}

// Run runs a started workflow to the end. Steps that finished in an earlier run are
// not repeated. It returns an error wrapping ErrFailed if the workflow failed.
func (e *Engine) Run(id string) error {
	e.mu.Lock()
	r := e.runs[id]
	var name, failed string
	var input json.RawMessage
	var done bool
	if r != nil {
		name, input, done, failed = r.name, r.input, r.done, r.failed
	}
	e.mu.Unlock()

	switch {
	case r == nil:
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	case done:
		return nil
	case failed != "":
		return fmt.Errorf("%w: %s", ErrFailed, failed)
	}
	fn, ok := e.workflows[name]
	if !ok {
		return fmt.Errorf("secondwind: workflow %q is not registered", name)
	}

	out, err := fn(&Context{engine: e, id: id, used: map[string]bool{}}, input)
	if err != nil {
		if recErr := e.record(record{Workflow: id, Kind: kindFailed, Error: err.Error()}); recErr != nil {
			return recErr
		}
		return fmt.Errorf("%w: %s", ErrFailed, err)
	}
	data, err := json.Marshal(out)
	if err != nil {
		return err
	}
	return e.record(record{Workflow: id, Kind: kindDone, Data: data})
}

// Recover runs every workflow that was started but has not finished, oldest first,
// and returns their IDs. Call it once when the program starts.
func (e *Engine) Recover() ([]string, error) {
	e.mu.Lock()
	var pending []string
	for _, id := range e.order {
		if r := e.runs[id]; !r.done && r.failed == "" {
			pending = append(pending, id)
		}
	}
	e.mu.Unlock()

	var resumed []string
	for _, id := range pending {
		if err := e.Run(id); err != nil && !errors.Is(err, ErrFailed) {
			return resumed, err
		}
		resumed = append(resumed, id)
	}
	return resumed, nil
}

// Result returns what a workflow returned. done is false while it is unfinished.
func Result[Out any](e *Engine, id string) (out Out, done bool, err error) {
	e.mu.Lock()
	r := e.runs[id]
	var result json.RawMessage
	var failed string
	if r != nil {
		result, done, failed = r.result, r.done, r.failed
	}
	e.mu.Unlock()

	switch {
	case r == nil:
		return out, false, fmt.Errorf("%w: %s", ErrNotFound, id)
	case failed != "":
		return out, false, fmt.Errorf("%w: %s", ErrFailed, failed)
	case !done:
		return out, false, nil
	}
	return out, true, json.Unmarshal(result, &out)
}

// Context identifies the workflow a step belongs to.
type Context struct {
	engine *Engine
	id     string
	used   map[string]bool
}

// ID returns the workflow's ID.
func (c *Context) ID() string { return c.id }

// Key returns a key that is the same every time this step of this workflow runs.
// Pass it to other systems so that a repeated step is not applied twice.
func (c *Context) Key(step string) string { return c.id + "/" + step }

// maxRetryWait caps how long Retry waits between two attempts.
const maxRetryWait = time.Minute

// StepOption changes how one step runs.
type StepOption func(*stepConfig)

type stepConfig struct {
	attempts int
	wait     time.Duration
}

// Retry lets a step that returns an error try again, up to attempts times in total.
// It waits before the second attempt and doubles the wait each time after that, up
// to one minute. An error wrapped with Permanent is not retried.
//
// The count is kept in memory: a crash in the middle starts it again from one.
func Retry(attempts int, wait time.Duration) StepOption {
	return func(c *stepConfig) { c.attempts, c.wait = attempts, wait }
}

// Permanent marks an error that trying again cannot fix, such as a declined card.
// Retry stops at once when a step returns it.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

type permanentError struct{ err error }

func (p *permanentError) Error() string { return p.err.Error() }
func (p *permanentError) Unwrap() error { return p.err }

// Step runs fn and saves its result. If the result was saved in an earlier run, fn
// is not called and the saved result is returned. Step names must be unique within
// a workflow. Without Retry, an error from fn fails the workflow at once.
func Step[T any](c *Context, name string, fn func() (T, error), options ...StepOption) (T, error) {
	var out T
	config := stepConfig{attempts: 1}
	for _, option := range options {
		option(&config)
	}
	if c.used[name] {
		return out, fmt.Errorf("secondwind: step %q is used twice in workflow %s", name, c.id)
	}
	c.used[name] = true

	c.engine.mu.Lock()
	saved, ok := c.engine.runs[c.id].steps[name]
	c.engine.mu.Unlock()

	if !ok {
		fresh, err := fn()
		for attempt, wait := 1, config.wait; err != nil; attempt++ {
			var permanent *permanentError
			if errors.As(err, &permanent) || attempt >= config.attempts {
				if attempt > 1 {
					err = fmt.Errorf("step %q failed after %d attempts: %w", name, attempt, err)
				}
				return out, err
			}
			c.engine.sleep(wait)
			wait = min(wait*2, maxRetryWait)
			fresh, err = fn()
		}
		if saved, err = json.Marshal(fresh); err != nil {
			return out, err
		}
		if err := c.engine.record(record{Workflow: c.id, Kind: kindStep, Name: name, Data: saved}); err != nil {
			return out, err
		}
	}
	// A fresh result takes the same path as a saved one, so both runs see the same value.
	if err := json.Unmarshal(saved, &out); err != nil {
		return out, fmt.Errorf("secondwind: decode step %q: %w", name, err)
	}
	return out, nil
}

func (e *Engine) record(rec record) error {
	if err := e.journal.append(rec); err != nil {
		return err
	}
	e.mu.Lock()
	e.apply(rec)
	e.mu.Unlock()
	return nil
}

func (e *Engine) apply(rec record) {
	r := e.runs[rec.Workflow]
	switch {
	case rec.Kind == kindStarted:
		e.runs[rec.Workflow] = &run{name: rec.Name, input: rec.Data, steps: map[string]json.RawMessage{}}
		e.order = append(e.order, rec.Workflow)
	case r == nil:
	case rec.Kind == kindStep:
		r.steps[rec.Name] = rec.Data
	case rec.Kind == kindDone:
		r.done, r.result = true, rec.Data
	case rec.Kind == kindFailed:
		r.failed = rec.Error
	}
}

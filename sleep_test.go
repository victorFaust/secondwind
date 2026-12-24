package secondwind

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// clock is a pretend clock: sleeping moves it forward and takes no real time.
type clock struct {
	at    time.Time
	waits []time.Duration
}

func (k *clock) use(e *Engine) {
	e.now = func() time.Time { return k.at }
	e.sleep = func(d time.Duration) {
		k.waits = append(k.waits, d)
		k.at = k.at.Add(d)
	}
}

func timerRecords(e *Engine) int {
	n := 0
	for _, rec := range e.journal.records {
		if rec.Kind == kindTimer {
			n++
		}
	}
	return n
}

func TestSleepWaitsOnlyForWhatIsLeftAfterACrash(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	k := &clock{at: start}
	var before, after int
	open := func() *Engine {
		e := mustOpen(t, path)
		k.use(e)
		Register(e, "trial", func(c *Context, input int) (string, error) {
			if _, err := Step(c, "welcome", func() (int, error) { before++; return 0, nil }); err != nil {
				return "", err
			}
			if err := Sleep(c, "trial-period", time.Hour); err != nil {
				return "", err
			}
			return Step(c, "invoice", func() (string, error) { after++; return "sent", nil })
		})
		return e
	}

	// The process dies as soon as the wait begins.
	e := open()
	e.sleep = func(time.Duration) { panic("power cut") }
	if err := e.Start("w1", "trial", 0); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { recover() }()
		e.Run("w1")
	}()
	e.Close()
	if after != 0 {
		t.Fatal("the step after the Sleep ran before the wait was over")
	}

	// It comes back 40 minutes later, so 20 minutes are left.
	k.at = start.Add(40 * time.Minute)
	e = open()
	defer e.Close()
	if _, err := e.Recover(); err != nil {
		t.Fatal(err)
	}
	if want := []time.Duration{20 * time.Minute}; !reflect.DeepEqual(k.waits, want) {
		t.Fatalf("waits after the restart = %v, want %v", k.waits, want)
	}
	if out, done, err := Result[string](e, "w1"); err != nil || !done || out != "sent" {
		t.Fatalf("Result() = %q, %v, %v, want sent", out, done, err)
	}
	if before != 1 || after != 1 {
		t.Fatalf("steps ran %d and %d times, want once each", before, after)
	}
	if n := timerRecords(e); n != 1 {
		t.Fatalf("journal has %d timer records, want 1", n)
	}
}

func TestSleepDoesNotWaitOnceItsTimeHasPassed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	k := &clock{at: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	open := func() *Engine {
		e := mustOpen(t, path)
		k.use(e)
		Register(e, "trial", func(c *Context, input int) (string, error) {
			if err := Sleep(c, "trial-period", time.Hour); err != nil {
				return "", err
			}
			return "over", nil
		})
		return e
	}

	e := open()
	e.sleep = func(time.Duration) { panic("power cut") }
	if err := e.Start("w1", "trial", 0); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { recover() }()
		e.Run("w1")
	}()
	e.Close()

	k.at = k.at.Add(3 * time.Hour)
	e = open()
	defer e.Close()
	if err := e.Run("w1"); err != nil {
		t.Fatal(err)
	}
	if len(k.waits) != 0 {
		t.Fatalf("waited %v for a time that had passed", k.waits)
	}
}

func TestSleepNameCannotBeSharedWithAStep(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	(&clock{}).use(e)
	Register(e, "trial", func(c *Context, input int) (int, error) {
		if _, err := Step(c, "wait", func() (int, error) { return 0, nil }); err != nil {
			return 0, err
		}
		return 0, Sleep(c, "wait", time.Second)
	})
	if err := e.Start("w1", "trial", 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Run("w1"); !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), "used twice") {
		t.Fatalf("Run() = %v, want ErrFailed for the repeated name", err)
	}
}

func TestSleepIsSkippedWhileUndoing(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	k := &clock{at: start}
	k.use(e)
	refundWorks := false
	refunds := 0
	Register(e, "order", func(c *Context, input int) (int, error) {
		if _, err := Step(c, "charge", func() (int, error) { return 0, nil }, Undo(func(int) error {
			if !refundWorks {
				return errors.New("bank is down")
			}
			refunds++
			return nil
		})); err != nil {
			return 0, err
		}
		if err := Sleep(c, "cool-off", time.Hour); err != nil {
			return 0, err
		}
		return Step(c, "ship", func() (int, error) { return 0, errors.New("no courier") })
	})
	if err := e.Start("w1", "order", 0); err != nil {
		t.Fatal(err)
	}

	// The step after the Sleep fails, and then the refund fails too.
	if err := e.Run("w1"); err == nil || errors.Is(err, ErrFailed) {
		t.Fatalf("Run() = %v, want the refund's error", err)
	}

	// Even with the clock set back, a workflow that is being undone does not wait.
	k.at = start
	refundWorks = true
	e.sleep = func(time.Duration) { t.Fatal("waited while undoing") }
	if err := e.Run("w1"); !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), "no courier") {
		t.Fatalf("Run() = %v, want ErrFailed with the cause", err)
	}
	if refunds != 1 {
		t.Fatalf("refunded %d times, want 1", refunds)
	}
}

func TestInspectShowsWhenASleepEnds(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	e := mustOpen(t, path)
	defer e.Close()
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	k := &clock{at: start}
	k.use(e)
	var during []Status
	e.sleep = func(d time.Duration) {
		during, _ = Inspect(path)
		k.at = k.at.Add(d)
	}
	Register(e, "trial", func(c *Context, input int) (int, error) {
		if err := Sleep(c, "trial-period", time.Hour); err != nil {
			return 0, err
		}
		return Step(c, "invoice", func() (int, error) { return 1, nil })
	})
	if err := e.Start("w1", "trial", 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Run("w1"); err != nil {
		t.Fatal(err)
	}

	if len(during) != 1 || !during[0].WakeAt.Equal(start.Add(time.Hour)) {
		t.Fatalf("Inspect() during the Sleep = %+v, want WakeAt one hour on", during)
	}
	after, err := Inspect(path)
	if err != nil || len(after) != 1 || !after[0].WakeAt.IsZero() || !after[0].Done {
		t.Fatalf("Inspect() afterwards = %+v, %v, want done with no WakeAt", after, err)
	}
}

func TestSleepingWorkflowsCanRunSideBySide(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	Register(e, "trial", func(c *Context, input int) (int, error) {
		if err := Sleep(c, "trial-period", 500*time.Millisecond); err != nil {
			return 0, err
		}
		return Step(c, "invoice", func() (int, error) { return input, nil })
	})
	ids := []string{"w1", "w2", "w3", "w4"}
	for i, id := range ids {
		if err := e.Start(id, "trial", i); err != nil {
			t.Fatal(err)
		}
	}

	began := time.Now()
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := e.Run(id); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	took := time.Since(began)

	if took < 500*time.Millisecond {
		t.Fatalf("finished in %v, before the Sleep was over", took)
	}
	if took > 1500*time.Millisecond {
		t.Fatalf("took %v, so the workflows waited one after another", took)
	}
	for i, id := range ids {
		if out, done, err := Result[int](e, id); err != nil || !done || out != i {
			t.Fatalf("Result(%s) = %v, %v, %v, want %d", id, out, done, err, i)
		}
	}
}

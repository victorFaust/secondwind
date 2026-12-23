package secondwind

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestFinishedStepsAreNotRepeatedAfterACrash(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	var first, second int
	crash := true
	open := func() *Engine {
		e := mustOpen(t, path)
		Register(e, "sum", func(c *Context, input int) (int, error) {
			a, err := Step(c, "first", func() (int, error) { first++; return input + 1, nil })
			if err != nil {
				return 0, err
			}
			return Step(c, "second", func() (int, error) {
				second++
				if crash {
					panic("power cut")
				}
				return a * 2, nil
			})
		})
		return e
	}

	e := open()
	if err := e.Start("w1", "sum", 20); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { recover() }()
		e.Run("w1")
	}()
	e.Close()

	crash = false
	e = open()
	defer e.Close()
	resumed, err := e.Recover()
	if err != nil || !reflect.DeepEqual(resumed, []string{"w1"}) {
		t.Fatalf("Recover() = %v, %v, want [w1]", resumed, err)
	}
	out, done, err := Result[int](e, "w1")
	if err != nil || !done || out != 42 {
		t.Fatalf("Result() = %v, %v, %v, want 42, true", out, done, err)
	}
	if first != 1 || second != 2 {
		t.Fatalf("first ran %d times and second %d, want 1 and 2", first, second)
	}

	if resumed, _ := e.Recover(); len(resumed) != 0 {
		t.Fatalf("a finished workflow was resumed again: %v", resumed)
	}
}

func TestStartingTheSameIDTwiceDoesNothing(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	Register(e, "echo", func(c *Context, input string) (string, error) { return input, nil })
	Register(e, "other", func(c *Context, input string) (string, error) { return input, nil })

	for range 2 {
		if err := e.Start("w1", "echo", "hello"); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(e.journal.records); got != 1 {
		t.Fatalf("journal has %d records, want 1", got)
	}
	if err := e.Start("w1", "other", "hello"); err == nil {
		t.Fatal("reusing an ID for another workflow should fail")
	}
	if err := e.Start("w2", "missing", "hello"); err == nil {
		t.Fatal("starting an unregistered workflow should fail")
	}
}

func TestAFailedWorkflowStaysFailed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	runs := 0
	open := func() *Engine {
		e := mustOpen(t, path)
		Register(e, "pay", func(c *Context, input int) (int, error) {
			return Step(c, "charge", func() (int, error) { runs++; return 0, errors.New("card declined") })
		})
		return e
	}

	e := open()
	if err := e.Start("w1", "pay", 5); err != nil {
		t.Fatal(err)
	}
	if err := e.Run("w1"); !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), "card declined") {
		t.Fatalf("Run() = %v, want ErrFailed with the cause", err)
	}
	e.Close()

	e = open()
	defer e.Close()
	if resumed, err := e.Recover(); err != nil || len(resumed) != 0 {
		t.Fatalf("Recover() = %v, %v, want nothing to resume", resumed, err)
	}
	if _, done, err := Result[int](e, "w1"); done || !errors.Is(err, ErrFailed) {
		t.Fatalf("Result() = done %v, %v, want ErrFailed", done, err)
	}
	if runs != 1 {
		t.Fatalf("the failing step ran %d times, want 1", runs)
	}
}

func TestStepNamesMustBeUnique(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	Register(e, "twice", func(c *Context, input int) (int, error) {
		if _, err := Step(c, "same", func() (int, error) { return 1, nil }); err != nil {
			return 0, err
		}
		return Step(c, "same", func() (int, error) { return 2, nil })
	})

	if err := e.Start("w1", "twice", 0); err != nil {
		t.Fatal(err)
	}
	if err := e.Run("w1"); err == nil || !strings.Contains(err.Error(), "used twice") {
		t.Fatalf("Run() = %v, want a duplicate step error", err)
	}
}

func TestUnknownWorkflowID(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	if err := e.Run("nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Run() = %v, want ErrNotFound", err)
	}
	if _, _, err := Result[int](e, "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Result() = %v, want ErrNotFound", err)
	}
}

func mustOpen(t *testing.T, path string) *Engine {
	t.Helper()
	e, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

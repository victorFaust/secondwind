package secondwind

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// undoWorld records what an order workflow did, and can make things fail.
type undoWorld struct {
	log         []string
	courierFull bool
	refundDown  bool
}

func (w *undoWorld) register(e *Engine) {
	Register(e, "order", func(c *Context, item string) (string, error) {
		payment, err := Step(c, "charge", func() (string, error) {
			w.log = append(w.log, "charge")
			return "payment-7", nil
		}, Undo(func(payment string) error {
			if w.refundDown {
				return errors.New("refund service is down")
			}
			w.log = append(w.log, "refund "+payment)
			return nil
		}))
		if err != nil {
			return "", err
		}
		if _, err := Step(c, "reserve", func() (int, error) {
			w.log = append(w.log, "reserve")
			return 3, nil
		}, Undo(func(shelf int) error {
			w.log = append(w.log, "release shelf", string(rune('0'+shelf)))
			return nil
		})); err != nil {
			return "", err
		}
		return Step(c, "ship", func() (string, error) {
			w.log = append(w.log, "ship")
			if w.courierFull {
				return "", errors.New("no courier available")
			}
			return "sent " + item + " for " + payment, nil
		}, Undo(func(string) error {
			w.log = append(w.log, "cancel shipment")
			return nil
		}))
	})
}

func TestFailedWorkflowUndoesFinishedStepsNewestFirst(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	w := &undoWorld{courierFull: true}
	w.register(e)
	if err := e.Start("w1", "order", "book"); err != nil {
		t.Fatal(err)
	}

	err := e.Run("w1")
	if !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), "no courier available") {
		t.Fatalf("Run() = %v, want ErrFailed with the cause", err)
	}
	// The step that failed is not undone, and each undo gets its step's result.
	want := []string{"charge", "reserve", "ship", "release shelf", "3", "refund payment-7"}
	if !reflect.DeepEqual(w.log, want) {
		t.Fatalf("log = %q, want %q", w.log, want)
	}
	if err := e.Run("w1"); !errors.Is(err, ErrFailed) || len(w.log) != len(want) {
		t.Fatalf("running a failed workflow again did more work: %v, %q", err, w.log)
	}
}

func TestSuccessfulWorkflowUndoesNothing(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	w := &undoWorld{}
	w.register(e)
	if err := e.Start("w1", "order", "book"); err != nil {
		t.Fatal(err)
	}
	if err := e.Run("w1"); err != nil {
		t.Fatal(err)
	}
	if want := []string{"charge", "reserve", "ship"}; !reflect.DeepEqual(w.log, want) {
		t.Fatalf("log = %q, want %q", w.log, want)
	}
}

func TestAFailedUndoIsTriedAgainLater(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	w := &undoWorld{courierFull: true, refundDown: true}
	e := mustOpen(t, path)
	w.register(e)
	Register(e, "echo", func(c *Context, input string) (string, error) { return input, nil })
	if err := e.Start("w1", "order", "book"); err != nil {
		t.Fatal(err)
	}
	if err := e.Start("w2", "echo", "hello"); err != nil {
		t.Fatal(err)
	}

	// The refund fails. The stuck order must not stop the workflow behind it.
	resumed, err := e.Recover()
	if err == nil || errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), "refund service is down") {
		t.Fatalf("Recover() error = %v, want the undo's error", err)
	}
	if !reflect.DeepEqual(resumed, []string{"w2"}) {
		t.Fatalf("Recover() resumed %v, want [w2]", resumed)
	}
	if _, done, err := Result[string](e, "w1"); done || err != nil {
		t.Fatalf("Result() = done %v, %v, want unfinished", done, err)
	}
	e.Close()

	// After a restart the courier has room again, but the order already failed:
	// it must finish undoing, not ship.
	w.courierFull, w.refundDown = false, false
	e = mustOpen(t, path)
	defer e.Close()
	w.register(e)
	if resumed, err := e.Recover(); err != nil || !reflect.DeepEqual(resumed, []string{"w1"}) {
		t.Fatalf("Recover() = %v, %v, want [w1]", resumed, err)
	}
	if _, _, err := Result[string](e, "w1"); !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), "no courier available") {
		t.Fatalf("Result() = %v, want ErrFailed with the first cause", err)
	}
	want := []string{"charge", "reserve", "ship", "release shelf", "3", "refund payment-7"}
	if !reflect.DeepEqual(w.log, want) {
		t.Fatalf("log = %q, want %q", w.log, want)
	}

	statuses, err := Inspect(path)
	if err != nil || len(statuses) != 2 || !reflect.DeepEqual(statuses[0].Undone, []string{"reserve", "charge"}) {
		t.Fatalf("Inspect() = %+v, %v, want reserve then charge undone", statuses, err)
	}
}

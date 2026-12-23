package secondwind

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// runRetrying runs a one-step workflow whose step is fn, and returns the waits
// between attempts and the error from Run.
func runRetrying(t *testing.T, fn func() (string, error), options ...StepOption) (*Engine, []time.Duration, error) {
	t.Helper()
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	t.Cleanup(func() { e.Close() })
	var waits []time.Duration
	e.sleep = func(d time.Duration) { waits = append(waits, d) }
	Register(e, "pay", func(c *Context, input int) (string, error) {
		return Step(c, "charge", fn, options...)
	})
	if err := e.Start("w1", "pay", 0); err != nil {
		t.Fatal(err)
	}
	return e, waits, e.Run("w1")
}

func TestRetryTriesAgainWithLongerWaits(t *testing.T) {
	calls := 0
	e, _, err := runRetrying(t, func() (string, error) {
		if calls++; calls < 4 {
			return "", errors.New("timeout")
		}
		return "paid", nil
	}, Retry(5, time.Second))
	if err != nil {
		t.Fatal(err)
	}

	out, done, err := Result[string](e, "w1")
	if err != nil || !done || out != "paid" {
		t.Fatalf("Result() = %q, %v, %v, want paid", out, done, err)
	}
	if calls != 4 {
		t.Fatalf("step ran %d times, want 4", calls)
	}
	steps := 0
	for _, rec := range e.journal.records {
		if rec.Kind == kindStep {
			steps++
		}
	}
	if steps != 1 {
		t.Fatalf("journal has %d step records, want only the successful one", steps)
	}
}

func TestRetryWaitsDoubleUpToTheCap(t *testing.T) {
	e := mustOpen(t, filepath.Join(t.TempDir(), "journal"))
	defer e.Close()
	var waits []time.Duration
	e.sleep = func(d time.Duration) { waits = append(waits, d) }
	Register(e, "pay", func(c *Context, input int) (string, error) {
		return Step(c, "charge", func() (string, error) { return "", errors.New("timeout") }, Retry(5, 20*time.Second))
	})
	if err := e.Start("w1", "pay", 0); err != nil {
		t.Fatal(err)
	}
	e.Run("w1")

	want := []time.Duration{20 * time.Second, 40 * time.Second, time.Minute, time.Minute}
	if !reflect.DeepEqual(waits, want) {
		t.Fatalf("waits = %v, want %v", waits, want)
	}
}

func TestRetryGivesUpAfterTheLastAttempt(t *testing.T) {
	calls := 0
	_, _, err := runRetrying(t, func() (string, error) {
		calls++
		return "", errors.New("timeout")
	}, Retry(3, time.Millisecond))

	if !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), `step "charge" failed after 3 attempts: timeout`) {
		t.Fatalf("Run() = %v, want ErrFailed naming the step and attempts", err)
	}
	if calls != 3 {
		t.Fatalf("step ran %d times, want 3", calls)
	}
}

func TestPermanentErrorIsNotRetried(t *testing.T) {
	calls := 0
	declined := errors.New("card declined")
	_, _, err := runRetrying(t, func() (string, error) {
		calls++
		return "", Permanent(declined)
	}, Retry(5, time.Millisecond))

	if !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), "card declined") {
		t.Fatalf("Run() = %v, want ErrFailed with the cause", err)
	}
	if calls != 1 {
		t.Fatalf("step ran %d times, want 1", calls)
	}
	if !errors.Is(Permanent(declined), declined) || Permanent(nil) != nil {
		t.Fatal("Permanent should wrap its error and pass nil through")
	}
}

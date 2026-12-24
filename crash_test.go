package secondwind

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// These tests kill a real process at every point where the journal is written, start
// it again, and check that the order finished and nothing was done twice that should
// not have been. The test binary runs itself as the process to kill.

const crashExitCode = 3

type order struct {
	Item   string
	Amount int
}

type receipt struct {
	Payment, Reservation, Tracking string
}

func TestMain(m *testing.M) {
	if dir := os.Getenv("SECONDWIND_CHILD_DIR"); dir != "" {
		switch os.Getenv("SECONDWIND_SCENARIO") {
		case "undo":
			os.Exit(runFailingOrderProcess(dir, os.Getenv("SECONDWIND_CRASH")))
		case "sleep":
			os.Exit(runSleepingOrderProcess(dir, os.Getenv("SECONDWIND_CRASH")))
		}
		os.Exit(runOrderProcess(dir, os.Getenv("SECONDWIND_CRASH")))
	}
	os.Exit(m.Run())
}

// runOrderProcess is the program under test: start an order, then finish whatever is
// unfinished. crashAt is "stage:position", or empty for no crash.
func runOrderProcess(dir, crashAt string) int {
	e, err := Open(filepath.Join(dir, "journal"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if crashAt != "" {
		stage, number, _ := strings.Cut(crashAt, ":")
		position, _ := strconv.Atoi(number)
		e.journal.crash = func(at string, pos int, file *os.File, line []byte) {
			switch {
			case pos != position:
			case stage == "torn" && at == "before":
				file.Write(line[:len(line)/2])
				os.Exit(crashExitCode)
			case stage == at:
				os.Exit(crashExitCode)
			}
		}
	}

	// The outside world: a file that records every call it receives.
	call := func(key string) (string, error) {
		world, err := os.OpenFile(filepath.Join(dir, "world"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return "", err
		}
		defer world.Close()
		_, err = world.WriteString(key + "\n")
		return "ok " + key, err
	}
	Register(e, "order", func(c *Context, o order) (receipt, error) {
		var r receipt
		var err error
		if r.Payment, err = Step(c, "charge", func() (string, error) { return call(c.Key("charge")) }); err != nil {
			return r, err
		}
		if r.Reservation, err = Step(c, "reserve", func() (string, error) { return call(c.Key("reserve")) }); err != nil {
			return r, err
		}
		if r.Tracking, err = Step(c, "ship", func() (string, error) { return call(c.Key("ship")) }); err != nil {
			return r, err
		}
		return r, nil
	})

	if err := e.Start("order-1", "order", order{Item: "book", Amount: 25}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if _, err := e.Recover(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func TestOrderSurvivesACrashAtEveryJournalWrite(t *testing.T) {
	// A run without a crash shows how many writes there are and which are steps.
	clean := t.TempDir()
	if code := runChild(t, clean, ""); code != 0 {
		t.Fatalf("clean run exited with %d", code)
	}
	cleanJournal := mustOpenJournal(t, filepath.Join(clean, "journal"))
	kinds := make([]string, len(cleanJournal.records))
	for i, rec := range cleanJournal.records {
		kinds[i] = rec.Kind
	}
	cleanJournal.close()
	if len(kinds) != 5 {
		t.Fatalf("clean run wrote %v, want started, three steps and done", kinds)
	}

	for position := 1; position <= len(kinds); position++ {
		for _, stage := range []string{"before", "torn", "after"} {
			t.Run(fmt.Sprintf("%s_write_%d_%s", stage, position, kinds[position-1]), func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				if code := runChild(t, dir, fmt.Sprintf("%s:%d", stage, position)); code != crashExitCode {
					t.Fatalf("crash run exited with %d, want %d", code, crashExitCode)
				}
				if code := runChild(t, dir, ""); code != 0 {
					t.Fatalf("recovery run exited with %d", code)
				}

				e := mustOpen(t, filepath.Join(dir, "journal"))
				defer e.Close()
				got, done, err := Result[receipt](e, "order-1")
				want := receipt{"ok order-1/charge", "ok order-1/reserve", "ok order-1/ship"}
				if err != nil || !done || got != want {
					t.Fatalf("Result() = %+v, %v, %v, want %+v", got, done, err, want)
				}
				if n := len(e.journal.records); n != len(kinds) {
					t.Fatalf("journal has %d records, want %d", n, len(kinds))
				}

				// Only the step that was running when the process died may run twice,
				// and only if the crash came before its result was saved.
				wantRepeats := 0
				if kinds[position-1] == kindStep && stage != "after" {
					wantRepeats = 1
				}
				calls := worldCalls(t, dir)
				repeats := 0
				for _, step := range []string{"charge", "reserve", "ship"} {
					n := calls["order-1/"+step]
					if n == 0 {
						t.Errorf("%s never ran", step)
					}
					repeats += n - 1
				}
				if repeats != wantRepeats {
					t.Errorf("%d repeated calls, want %d: %v", repeats, wantRepeats, calls)
				}
			})
		}
	}
}

func runChild(t *testing.T, dir, crashAt string) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), "SECONDWIND_CHILD_DIR="+dir, "SECONDWIND_CRASH="+crashAt)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &exit):
		if exit.ExitCode() != crashExitCode {
			t.Logf("child output: %s", out)
		}
		return exit.ExitCode()
	default:
		t.Fatal(err)
		return -1
	}
}

func worldCalls(t *testing.T, dir string) map[string]int {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "world"))
	if err != nil {
		t.Fatal(err)
	}
	calls := map[string]int{}
	for _, key := range strings.Fields(string(data)) {
		calls[key]++
	}
	return calls
}

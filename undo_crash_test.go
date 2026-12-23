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

// runFailingOrderProcess is an order whose last step always fails, so the charge and
// the reservation have to be undone. Every call and every undo is written to the
// world file.
func runFailingOrderProcess(dir, crashAt string) int {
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

	call := func(key string) (string, error) {
		world, err := os.OpenFile(filepath.Join(dir, "world"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return "", err
		}
		defer world.Close()
		_, err = world.WriteString(key + "\n")
		return key, err
	}
	undo := func(key string) error {
		_, err := call("undo:" + key)
		return err
	}
	Register(e, "order", func(c *Context, o order) (receipt, error) {
		var r receipt
		var err error
		if r.Payment, err = Step(c, "charge", func() (string, error) { return call(c.Key("charge")) }, Undo(undo)); err != nil {
			return r, err
		}
		if r.Reservation, err = Step(c, "reserve", func() (string, error) { return call(c.Key("reserve")) }, Undo(undo)); err != nil {
			return r, err
		}
		r.Tracking, err = Step(c, "ship", func() (string, error) {
			if _, err := call(c.Key("ship")); err != nil {
				return "", err
			}
			return "", errors.New("no courier available")
		})
		return r, err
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

func TestUndoSurvivesACrashAtEveryJournalWrite(t *testing.T) {
	clean := t.TempDir()
	if code := runScenario(t, "undo", clean, ""); code != 0 {
		t.Fatalf("clean run exited with %d", code)
	}
	cleanJournal := mustOpenJournal(t, filepath.Join(clean, "journal"))
	var kinds []string
	for _, rec := range cleanJournal.records {
		kinds = append(kinds, rec.Kind)
	}
	cleanJournal.close()
	wantKinds := []string{kindStarted, kindStep, kindStep, kindUndoing, kindUndone, kindUndone, kindFailed}
	if strings.Join(kinds, " ") != strings.Join(wantKinds, " ") {
		t.Fatalf("clean run wrote %v, want %v", kinds, wantKinds)
	}

	for position := 1; position <= len(kinds); position++ {
		for _, stage := range []string{"before", "torn", "after"} {
			t.Run(fmt.Sprintf("%s_write_%d_%s", stage, position, kinds[position-1]), func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				if code := runScenario(t, "undo", dir, fmt.Sprintf("%s:%d", stage, position)); code != crashExitCode {
					t.Fatalf("crash run exited with %d, want %d", code, crashExitCode)
				}
				if code := runScenario(t, "undo", dir, ""); code != 0 {
					t.Fatalf("recovery run exited with %d", code)
				}

				e := mustOpen(t, filepath.Join(dir, "journal"))
				defer e.Close()
				if _, _, err := Result[receipt](e, "order-1"); !errors.Is(err, ErrFailed) || !strings.Contains(err.Error(), "no courier available") {
					t.Fatalf("Result() = %v, want ErrFailed with the cause", err)
				}
				if n := len(e.journal.records); n != len(kinds) {
					t.Fatalf("journal has %d records, want %d", n, len(kinds))
				}

				// Everything ran, both steps were undone, and the reservation was
				// released before the charge was refunded.
				data, err := os.ReadFile(filepath.Join(dir, "world"))
				if err != nil {
					t.Fatal(err)
				}
				lines := strings.Fields(string(data))
				first := map[string]int{}
				repeats := 0
				for i, key := range lines {
					if _, seen := first[key]; seen {
						repeats++
					} else {
						first[key] = i
					}
				}
				keys := []string{"order-1/charge", "order-1/reserve", "order-1/ship", "undo:order-1/reserve", "undo:order-1/charge"}
				for i, key := range keys {
					at, ran := first[key]
					if !ran {
						t.Fatalf("%s never ran: %v", key, lines)
					}
					if i > 0 && at < first[keys[i-1]] {
						t.Errorf("%s ran before %s: %v", key, keys[i-1], lines)
					}
				}

				// Only the call that was in flight when the process died may repeat,
				// and only if the crash came before its record was saved.
				wantRepeats := 0
				if kind := kinds[position-1]; stage != "after" && (kind == kindStep || kind == kindUndoing || kind == kindUndone) {
					wantRepeats = 1
				}
				if repeats != wantRepeats {
					t.Errorf("%d repeated calls, want %d: %v", repeats, wantRepeats, lines)
				}
			})
		}
	}
}

func runScenario(t *testing.T, scenario, dir, crashAt string) int {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), "SECONDWIND_CHILD_DIR="+dir, "SECONDWIND_CRASH="+crashAt, "SECONDWIND_SCENARIO="+scenario)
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

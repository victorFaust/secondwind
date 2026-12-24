package secondwind

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const crashTestSleep = 500 * time.Millisecond

// runSleepingOrderProcess is an order that waits between the charge and the
// shipment. The shipment's result is the time it ran.
func runSleepingOrderProcess(dir, crashAt string) int {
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

	call := func(key string) (time.Time, error) {
		world, err := os.OpenFile(filepath.Join(dir, "world"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return time.Time{}, err
		}
		defer world.Close()
		_, err = world.WriteString(key + "\n")
		return time.Now(), err
	}
	Register(e, "order", func(c *Context, o order) (time.Time, error) {
		if _, err := Step(c, "charge", func() (time.Time, error) { return call(c.Key("charge")) }); err != nil {
			return time.Time{}, err
		}
		if err := Sleep(c, "cool-off", crashTestSleep); err != nil {
			return time.Time{}, err
		}
		return Step(c, "ship", func() (time.Time, error) { return call(c.Key("ship")) })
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

// savedWake returns the time the journal says the Sleep ends, if it has begun.
func savedWake(t *testing.T, dir string) (wake time.Time, begun bool) {
	t.Helper()
	j := mustOpenJournal(t, filepath.Join(dir, "journal"))
	defer j.close()
	for _, rec := range j.records {
		if rec.Kind == kindTimer {
			if begun {
				t.Fatal("the journal has two timer records")
			}
			if err := json.Unmarshal(rec.Data, &wake); err != nil {
				t.Fatal(err)
			}
			begun = true
		}
	}
	return wake, begun
}

func TestSleepSurvivesACrashAtEveryJournalWrite(t *testing.T) {
	clean := t.TempDir()
	if code := runScenario(t, "sleep", clean, ""); code != 0 {
		t.Fatalf("clean run exited with %d", code)
	}
	cleanJournal := mustOpenJournal(t, filepath.Join(clean, "journal"))
	var kinds []string
	for _, rec := range cleanJournal.records {
		kinds = append(kinds, rec.Kind)
	}
	cleanJournal.close()
	wantKinds := []string{kindStarted, kindStep, kindTimer, kindStep, kindDone}
	if strings.Join(kinds, " ") != strings.Join(wantKinds, " ") {
		t.Fatalf("clean run wrote %v, want %v", kinds, wantKinds)
	}

	for position := 1; position <= len(kinds); position++ {
		for _, stage := range []string{"before", "torn", "after"} {
			t.Run(fmt.Sprintf("%s_write_%d_%s", stage, position, kinds[position-1]), func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				if code := runScenario(t, "sleep", dir, fmt.Sprintf("%s:%d", stage, position)); code != crashExitCode {
					t.Fatalf("crash run exited with %d, want %d", code, crashExitCode)
				}
				wakeBefore, begunBefore := savedWake(t, dir)
				if code := runScenario(t, "sleep", dir, ""); code != 0 {
					t.Fatalf("recovery run exited with %d", code)
				}

				e := mustOpen(t, filepath.Join(dir, "journal"))
				defer e.Close()
				shipped, done, err := Result[time.Time](e, "order-1")
				if err != nil || !done {
					t.Fatalf("Result() = %v, %v, %v, want a finished order", shipped, done, err)
				}
				if n := len(e.journal.records); n != len(kinds) {
					t.Fatalf("journal has %d records, want %d", n, len(kinds))
				}

				// A wait that had begun before the crash keeps its end time: the
				// restart does not start it again.
				wake, begun := savedWake(t, dir)
				if !begun {
					t.Fatal("the journal has no timer record")
				}
				if begunBefore && !wake.Equal(wakeBefore) {
					t.Errorf("the Sleep ended at %v before the crash and %v after it", wakeBefore, wake)
				}
				// The first shipment never happens before the wait is over.
				if shipped.Before(wake) {
					t.Errorf("shipped at %v, before the Sleep ended at %v", shipped, wake)
				}

				calls := worldCalls(t, dir)
				wantShips := 1
				if position == 4 && stage != "after" {
					wantShips = 2 // the shipment was in flight when the process died
				}
				if calls["order-1/ship"] != wantShips {
					t.Errorf("shipped %d times, want %d", calls["order-1/ship"], wantShips)
				}
			})
		}
	}
}

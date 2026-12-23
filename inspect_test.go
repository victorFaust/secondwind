package secondwind

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestInspectShowsProgressWithoutChangingTheJournal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	if statuses, err := Inspect(path); err != nil || statuses != nil {
		t.Fatalf("Inspect() of a missing journal = %v, %v, want nothing", statuses, err)
	}

	e := mustOpen(t, path)
	defer e.Close()
	crash := true
	Register(e, "sum", func(c *Context, input int) (int, error) {
		if _, err := Step(c, "first", func() (int, error) { return 1, nil }); err != nil {
			return 0, err
		}
		return Step(c, "second", func() (int, error) {
			if crash {
				panic("power cut")
			}
			return 2, nil
		})
	})
	if err := e.Start("w1", "sum", 0); err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { recover() }()
		e.Run("w1")
	}()
	// A half-written line, as a crash in the middle of a write would leave.
	if _, err := e.journal.file.WriteString(`0123abcd {"wf":"w1","ki`); err != nil {
		t.Fatal(err)
	}

	got, err := Inspect(path)
	want := []Status{{ID: "w1", Name: "sum", Steps: []string{"first"}}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Inspect() = %+v, %v, want %+v", got, err, want)
	}
}

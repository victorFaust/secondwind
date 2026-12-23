package secondwind

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestTornLastLineIsDroppedOnOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	j := mustOpenJournal(t, path)
	mustAppend(t, j, record{Workflow: "a", Kind: kindStarted, Name: "wf"})
	if _, err := j.file.WriteString(`0123abcd {"wf":"a","ki`); err != nil {
		t.Fatal(err)
	}
	j.close()

	j = mustOpenJournal(t, path)
	if len(j.records) != 1 {
		t.Fatalf("got %d records, want 1", len(j.records))
	}
	mustAppend(t, j, record{Workflow: "a", Kind: kindDone})
	j.close()

	j = mustOpenJournal(t, path)
	defer j.close()
	if len(j.records) != 2 || j.records[1].Kind != kindDone {
		t.Fatalf("got %+v, want the started and done records", j.records)
	}
}

func TestDamageBeforeTheLastLineIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	j := mustOpenJournal(t, path)
	mustAppend(t, j, record{Workflow: "a", Kind: kindStarted, Name: "wf"})
	mustAppend(t, j, record{Workflow: "a", Kind: kindDone})
	j.close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[12] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := openJournal(path); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func mustOpenJournal(t *testing.T, path string) *journal {
	t.Helper()
	j, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func mustAppend(t *testing.T, j *journal, rec record) {
	t.Helper()
	if err := j.append(rec); err != nil {
		t.Fatal(err)
	}
}

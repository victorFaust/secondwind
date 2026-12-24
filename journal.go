package secondwind

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"strconv"
	"sync"
)

// ErrCorrupt means the journal is damaged somewhere other than its last line.
var ErrCorrupt = errors.New("secondwind: journal is corrupt")

const (
	kindStarted = "started"
	kindStep    = "step"
	kindDone    = "done"
	kindFailed  = "failed"
	kindUndoing = "undoing" // the workflow failed and its steps are being undone
	kindUndone  = "undone"  // one step was undone
	kindTimer   = "timer"   // a Sleep began; the data is the time it ends
)

// record is one line of the journal.
type record struct {
	Workflow string          `json:"wf"`
	Kind     string          `json:"kind"`
	Name     string          `json:"name,omitempty"`
	Data     json.RawMessage `json:"data,omitempty"`
	Error    string          `json:"error,omitempty"`
}

// journal is an append-only file with one record per line. Each line starts with a
// checksum of the rest, so a line that was only partly written can be told apart.
type journal struct {
	mu      sync.Mutex
	file    *os.File
	records []record

	// crash is set by tests. It is called before a line is written and after it is
	// safely on disk, with the position the record has in the journal, from 1.
	crash func(stage string, position int, file *os.File, line []byte)
}

// openJournal reads every record. A damaged last line is what a crash in the middle
// of a write leaves behind, so it is dropped. Damage anywhere else is an error.
func openJournal(path string) (*journal, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	data, err := io.ReadAll(file)
	if err != nil {
		file.Close()
		return nil, err
	}

	records, good, err := parseRecords(data)
	if err != nil {
		file.Close()
		return nil, err
	}
	j := &journal{file: file, records: records}

	if good < len(data) {
		if err := file.Truncate(int64(good)); err != nil {
			file.Close()
			return nil, err
		}
	}
	if _, err := file.Seek(int64(good), io.SeekStart); err != nil {
		file.Close()
		return nil, err
	}
	return j, nil
}

// parseRecords returns the records in data and how many bytes they take up. A
// damaged last line is left out. Damage anywhere else is an error.
func parseRecords(data []byte) (records []record, good int, err error) {
	for good < len(data) {
		end := bytes.IndexByte(data[good:], '\n')
		rec, ok := record{}, false
		if end >= 0 {
			rec, ok = decodeLine(data[good : good+end])
		}
		if !ok {
			if end >= 0 && good+end+1 < len(data) {
				return nil, 0, fmt.Errorf("%w: record %d", ErrCorrupt, len(records)+1)
			}
			break
		}
		records = append(records, rec)
		good += end + 1
	}
	return records, good, nil
}

// append returns only after the record is on disk.
func (j *journal) append(rec record) error {
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	line := fmt.Appendf(nil, "%08x %s\n", crc32.ChecksumIEEE(body), body)

	j.mu.Lock()
	defer j.mu.Unlock()
	position := len(j.records) + 1
	if j.crash != nil {
		j.crash("before", position, j.file, line)
	}
	if _, err := j.file.Write(line); err != nil {
		return err
	}
	if err := j.file.Sync(); err != nil {
		return err
	}
	j.records = append(j.records, rec)
	if j.crash != nil {
		j.crash("after", position, j.file, line)
	}
	return nil
}

func (j *journal) close() error { return j.file.Close() }

func decodeLine(line []byte) (record, bool) {
	var rec record
	if len(line) < 10 || line[8] != ' ' {
		return rec, false
	}
	sum, err := strconv.ParseUint(string(line[:8]), 16, 32)
	if err != nil || uint32(sum) != crc32.ChecksumIEEE(line[9:]) {
		return rec, false
	}
	return rec, json.Unmarshal(line[9:], &rec) == nil
}

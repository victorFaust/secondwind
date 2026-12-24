package secondwind

import (
	"encoding/json"
	"errors"
	"os"
	"time"
)

// Status describes one workflow as the journal records it.
type Status struct {
	ID     string
	Name   string
	Steps  []string // finished steps, in the order they finished
	Undone []string // steps that were undone, in the order they were undone
	Done   bool
	Failed string // the error, if the workflow failed

	// WakeAt is when the Sleep the workflow is in ends. It is zero once the
	// workflow has saved anything after that Sleep, and when it is not in one.
	WakeAt time.Time
}

// Inspect reads the journal at path without changing it and lists its workflows,
// oldest first. It is safe to call while another process is running them. A
// journal that does not exist yet has no workflows.
func Inspect(path string) ([]Status, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	records, _, err := parseRecords(data)
	if err != nil {
		return nil, err
	}

	var statuses []Status
	index := map[string]int{}
	for _, rec := range records {
		i, known := index[rec.Workflow]
		if known {
			statuses[i].WakeAt = time.Time{}
		}
		switch {
		case rec.Kind == kindStarted:
			index[rec.Workflow] = len(statuses)
			statuses = append(statuses, Status{ID: rec.Workflow, Name: rec.Name})
		case !known:
		case rec.Kind == kindTimer:
			json.Unmarshal(rec.Data, &statuses[i].WakeAt)
		case rec.Kind == kindStep:
			statuses[i].Steps = append(statuses[i].Steps, rec.Name)
		case rec.Kind == kindUndone:
			statuses[i].Undone = append(statuses[i].Undone, rec.Name)
		case rec.Kind == kindDone:
			statuses[i].Done = true
		case rec.Kind == kindFailed:
			statuses[i].Failed = rec.Error
		}
	}
	return statuses, nil
}

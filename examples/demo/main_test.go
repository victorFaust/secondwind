package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

// The test binary doubles as the worker, the same way the demo binary does.
func TestMain(m *testing.M) {
	if dir := os.Getenv(workerDirEnv); dir != "" {
		os.Exit(runWorker(dir, os.Args[1:]))
	}
	os.Exit(m.Run())
}

func TestKilledWorkerIsReplacedAndTheOrderFinishes(t *testing.T) {
	t.Setenv(stepTimeEnv, "150ms")
	s := newServer(t.TempDir(), 100*time.Millisecond)
	if err := s.startWorker(); err != nil {
		t.Fatal(err)
	}
	defer s.stop()
	web := httptest.NewServer(s.handler())
	defer web.Close()

	post(t, web.URL+"/orders", "", http.StatusNoContent)
	waitFor(t, web.URL, "two steps saved", func(p pageState) bool {
		return len(p.Orders) == 1 && p.Orders[0].Steps[1].State == "done"
	})
	post(t, web.URL+"/kill", "", http.StatusNoContent)
	// An order placed while no worker is running must not be lost.
	post(t, web.URL+"/orders", "", http.StatusNoContent)

	final := waitFor(t, web.URL, "both orders finished", func(p pageState) bool {
		return len(p.Orders) == 2 && p.Orders[0].Done && p.Orders[1].Done
	})
	if final.Kills != 1 {
		t.Fatalf("kills = %d, want 1", final.Kills)
	}
	repeats := 0
	for _, order := range final.Orders {
		for _, step := range order.Steps {
			if step.State != "done" || step.Runs < 1 {
				t.Errorf("%s %q: state %s after %d runs", order.ID, step.Title, step.State, step.Runs)
			}
			repeats += step.Runs - 1
		}
	}
	// Only the step that was running when the worker died may have run twice.
	if repeats > 1 {
		t.Fatalf("%d repeated step runs, want at most 1: %+v", repeats, final.Orders)
	}
	if first := final.Orders[0].Steps; first[0].Runs != 1 || first[1].Runs != 1 {
		t.Fatalf("steps saved before the kill ran again: %+v", first)
	}
}

func TestRequestsFromOtherSitesAreRefused(t *testing.T) {
	s := newServer(t.TempDir(), time.Hour)
	web := httptest.NewServer(s.handler())
	defer web.Close()

	post(t, web.URL+"/kill", "http://evil.example", http.StatusForbidden)
	post(t, web.URL+"/orders", "http://evil.example", http.StatusForbidden)
	post(t, web.URL+"/orders", web.URL, http.StatusNoContent)
}

func post(t *testing.T, url, origin string, want int) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != want {
		t.Fatalf("POST %s from %q = %d, want %d", url, origin, res.StatusCode, want)
	}
}

func waitFor(t *testing.T, base, what string, ok func(pageState) bool) pageState {
	t.Helper()
	var state pageState
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		res, err := http.Get(base + "/state")
		if err != nil {
			t.Fatal(err)
		}
		state = pageState{}
		err = json.NewDecoder(res.Body).Decode(&state)
		res.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if ok(state) {
			return state
		}
	}
	t.Fatalf("timed out waiting for %s; last state: %+v", what, state)
	return state
}

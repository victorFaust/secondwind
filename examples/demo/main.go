// Command demo is a web page that runs orders through secondwind and lets you
// kill the program that is running them. Start it and open the address it prints:
//
//	go run ./examples/demo
//
// The page is served by one process and the orders run in another, the worker.
// "Kill the worker" stops that process dead, the way a crash would. A new worker
// starts two seconds later and carries on from the journal.
package main

import (
	"bufio"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/victorFaust/secondwind"
)

//go:embed index.html
var page []byte

// workerDirEnv tells a process that it is the worker, and where its files are.
const workerDirEnv = "SECONDWIND_DEMO_WORKER_DIR"

// stepTimeEnv overrides how long each step takes. The tests use it.
const stepTimeEnv = "SECONDWIND_DEMO_STEP_TIME"

var steps = []struct{ Name, Title string }{
	{"charge", "Charge the card"},
	{"reserve", "Reserve the stock"},
	{"label", "Print the label"},
	{"courier", "Book the courier"},
	{"email", "Email the customer"},
}

func main() {
	if dir := os.Getenv(workerDirEnv); dir != "" {
		os.Exit(runWorker(dir, os.Args[1:]))
	}

	addr := flag.String("addr", "127.0.0.1:8080", "address to serve the page on")
	flag.Parse()
	dir, err := os.MkdirTemp("", "secondwind-demo-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	s := newServer(dir, 2*time.Second)
	if err := s.startWorker(); err != nil {
		log.Fatal(err)
	}
	defer s.stop()
	fmt.Printf("Open http://%s in a browser. Press Ctrl+C to stop.\n", *addr)
	log.Fatal(http.ListenAndServe(*addr, s.handler()))
}

// runWorker is the process that gets killed. It starts the orders named in ids,
// finishes whatever the journal says is unfinished, then runs each order whose ID
// arrives on standard input. It exits when standard input closes.
func runWorker(dir string, ids []string) int {
	stepTime := 1500 * time.Millisecond
	if d, err := time.ParseDuration(os.Getenv(stepTimeEnv)); err == nil {
		stepTime = d
	}
	engine, err := secondwind.Open(filepath.Join(dir, "journal"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	// Each time a step really runs, it adds a line to this file. It stands in for
	// the outside world, and shows which steps ran more than once.
	call := func(key string) (string, error) {
		world, err := os.OpenFile(filepath.Join(dir, "world"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return "", err
		}
		_, err = world.WriteString(key + "\n")
		world.Close()
		time.Sleep(stepTime)
		return "ok", err
	}
	secondwind.Register(engine, "order", func(c *secondwind.Context, item string) (string, error) {
		for _, step := range steps {
			if _, err := secondwind.Step(c, step.Name, func() (string, error) { return call(c.Key(step.Name)) }); err != nil {
				return "", err
			}
		}
		return "delivered " + item, nil
	})

	incoming := make(chan string, 1024)
	go func() {
		lines := bufio.NewScanner(os.Stdin)
		for lines.Scan() {
			incoming <- lines.Text()
		}
		os.Exit(0) // the server has gone
	}()

	for _, id := range ids {
		if err := engine.Start(id, "order", "book"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	if _, err := engine.Recover(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	for id := range incoming {
		if err := engine.Start(id, "order", "book"); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if err := engine.Run(id); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	return 0
}

// server serves the page and owns the worker process.
type server struct {
	dir          string
	restartDelay time.Duration

	mu      sync.Mutex
	worker  *exec.Cmd
	exited  chan struct{} // closed once the current worker's process has ended
	input   interface{ Write([]byte) (int, error) }
	orders  []string // every order asked for, oldest first
	kills   int
	stopped bool
}

func newServer(dir string, restartDelay time.Duration) *server {
	return &server{dir: dir, restartDelay: restartDelay}
}

func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	mux.HandleFunc("GET /state", func(w http.ResponseWriter, r *http.Request) {
		state, err := s.state()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		json.NewEncoder(w).Encode(state)
	})
	mux.HandleFunc("POST /orders", s.sameSite(func(w http.ResponseWriter, r *http.Request) {
		s.addOrder()
		w.WriteHeader(http.StatusNoContent)
	}))
	mux.HandleFunc("POST /kill", s.sameSite(func(w http.ResponseWriter, r *http.Request) {
		s.killWorker()
		w.WriteHeader(http.StatusNoContent)
	}))
	return mux
}

// sameSite refuses requests that another website made from the visitor's browser.
func (s *server) sameSite(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if origin := r.Header.Get("Origin"); origin != "" && origin != "http://"+r.Host {
			http.Error(w, "cross-site request refused", http.StatusForbidden)
			return
		}
		next(w, r)
	}
}

// startWorker starts the worker and hands it every order asked for so far. Orders
// it already knows are skipped, because starting an order twice does nothing.
func (s *server) startWorker() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped || s.worker != nil {
		return nil
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd := exec.Command(exe, s.orders...)
	cmd.Env = append(os.Environ(), workerDirEnv+"="+s.dir)
	cmd.Stderr = os.Stderr
	input, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	exited := make(chan struct{})
	s.worker, s.input, s.exited = cmd, input, exited

	// Only this goroutine waits for the process. Everything else waits for exited.
	go func() {
		cmd.Wait()
		close(exited)
		s.mu.Lock()
		if s.worker == cmd {
			s.worker, s.input = nil, nil
		}
		stopped := s.stopped
		s.mu.Unlock()
		if !stopped {
			time.Sleep(s.restartDelay)
			if err := s.startWorker(); err != nil {
				log.Print(err)
			}
		}
	}()
	return nil
}

func (s *server) addOrder() {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := fmt.Sprintf("order-%d", len(s.orders)+1)
	s.orders = append(s.orders, id)
	if s.input != nil {
		// If the worker dies before it saves this, the next worker gets the ID
		// when it starts.
		fmt.Fprintln(s.input, id)
	}
}

func (s *server) killWorker() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.worker != nil && s.worker.Process.Kill() == nil {
		s.kills++
		s.worker, s.input = nil, nil
	}
}

// stop ends the worker for good.
func (s *server) stop() {
	s.mu.Lock()
	s.stopped = true
	worker, exited := s.worker, s.exited
	s.mu.Unlock()
	if worker != nil {
		worker.Process.Kill()
		<-exited
	}
}

type stepState struct {
	Title string `json:"title"`
	State string `json:"state"` // waiting, running, interrupted or done
	Runs  int    `json:"runs"`  // times the step really ran
}

type orderState struct {
	ID    string      `json:"id"`
	Done  bool        `json:"done"`
	Steps []stepState `json:"steps"`
}

type pageState struct {
	WorkerUp bool         `json:"workerUp"`
	Kills    int          `json:"kills"`
	Orders   []orderState `json:"orders"`
}

// state works out what to show from the two files the worker writes. Nothing is
// taken from the worker's memory, because the worker may be dead.
func (s *server) state() (pageState, error) {
	s.mu.Lock()
	state := pageState{WorkerUp: s.worker != nil, Kills: s.kills, Orders: []orderState{}}
	orders := append([]string(nil), s.orders...)
	s.mu.Unlock()

	statuses, err := secondwind.Inspect(filepath.Join(s.dir, "journal"))
	if err != nil {
		return state, err
	}
	saved := map[string]secondwind.Status{}
	for _, status := range statuses {
		saved[status.ID] = status
	}
	runs := map[string]int{}
	world, err := os.ReadFile(filepath.Join(s.dir, "world"))
	if err != nil && !os.IsNotExist(err) {
		return state, err
	}
	for _, key := range strings.Fields(string(world)) {
		runs[key]++
	}

	for _, id := range orders {
		finished := map[string]bool{}
		for _, name := range saved[id].Steps {
			finished[name] = true
		}
		order := orderState{ID: id, Done: saved[id].Done}
		for _, step := range steps {
			st := stepState{Title: step.Title, State: "waiting", Runs: runs[id+"/"+step.Name]}
			switch {
			case finished[step.Name]:
				st.State = "done"
			case st.Runs > 0 && state.WorkerUp:
				st.State = "running"
			case st.Runs > 0:
				st.State = "interrupted"
			}
			order.Steps = append(order.Steps, st)
		}
		state.Orders = append(state.Orders, order)
	}
	return state, nil
}

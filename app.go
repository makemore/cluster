package main

import (
	"cmp"
	"context"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed ui.html
var uiHTML []byte

const defaultUI = "127.0.0.1:7420"

// State is everything the dashboard and tray show, built by the worker's goroutine after each full pass.
type State struct {
	Cluster  string         `json:"cluster"`
	Machine  string         `json:"machine"`
	Working  bool           `json:"working"` // this machine runs tasks, rather than only watching
	Slots    int            `json:"slots"`
	Mine     []string       `json:"mine"`
	Health   string         `json:"health"` // starting | ok | warn | down
	Problems []string       `json:"problems"`
	Updated  time.Time      `json:"updated"`
	Commit   string         `json:"commit"`
	Counts   map[string]int `json:"counts"`  // tasks per state dir
	Last24h  map[string]int `json:"last24h"` // done / failed in the last day
	Queue    []TaskView     `json:"queue"`
	Running  []TaskView     `json:"running"`
	Finished []TaskView     `json:"finished"` // newest first
	Workers  []WorkerView   `json:"workers"`
	Activity []Event        `json:"activity"`
}

type TaskView struct {
	ID       string    `json:"id"`
	State    string    `json:"state"`
	Harness  string    `json:"harness,omitempty"`
	Prompt   string    `json:"prompt,omitempty"`
	Requires []string  `json:"requires,omitempty"`
	Needs    []string  `json:"needs,omitempty"`
	Worker   string    `json:"worker,omitempty"`
	Attempt  int       `json:"attempt,omitempty"`
	Until    time.Time `json:"until"`
	When     time.Time `json:"when"` // last change of state
}

type WorkerView struct {
	Name    string    `json:"name"`
	Seen    time.Time `json:"seen"`
	Slots   string    `json:"slots"`
	Running []string  `json:"running"`
	Labels  []string  `json:"labels"`
	Status  string    `json:"status"` // live | silent | offline
}

type Event struct {
	At     time.Time `json:"at"`
	Author string    `json:"author"`
	Msg    string    `json:"msg"`
}

const (
	silentAfter  = 3 * heartbeatEvery
	offlineAfter = 24 * time.Hour
)

func buildState(w *Worker, now time.Time) (State, error) {
	r := w.repo
	s := State{Machine: w.cfg.Name, Working: !w.watchOnly, Slots: w.cfg.Slots, Updated: now,
		Counts: map[string]int{}, Last24h: map[string]int{}}
	s.Cluster, _ = r.git("remote", "get-url", "origin")
	if u, err := url.Parse(s.Cluster); err == nil && u.User != nil {
		u.User = nil // never show a token embedded in the remote URL
		s.Cluster = u.String()
	}
	for id := range w.running {
		s.Mine = append(s.Mine, id)
	}
	slices.Sort(s.Mine)
	var err error
	if s.Commit, err = r.git("rev-parse", "HEAD"); err != nil {
		return s, nil // empty cluster: nothing pushed yet
	}
	changed, err := r.lastChanged(2000, stateDirs...)
	if err != nil {
		return s, err
	}
	for _, d := range stateDirs {
		ids := r.list(d)
		s.Counts[d] = len(ids)
		for _, id := range ids {
			v := TaskView{ID: id, State: d, When: changed[d+"/"+id+".md"]}
			switch d {
			case "queue", "running":
				if data, err := r.read(d + "/" + id + ".md"); err == nil {
					if t, err := parseTask(id, data); err == nil {
						v.Harness, v.Requires, v.Needs, v.Prompt = t.Harness, t.Requires, t.Needs, preview(t.Prompt)
					}
				}
				if d == "running" {
					if l, err := r.lease(id); err == nil {
						v.Worker, v.Attempt, v.Until = l.Worker, l.Attempt, l.Until
					}
					s.Running = append(s.Running, v)
				} else {
					s.Queue = append(s.Queue, v)
				}
			default:
				if now.Sub(v.When) < 24*time.Hour {
					s.Last24h[d]++
				}
				s.Finished = append(s.Finished, v)
			}
		}
	}
	slices.SortStableFunc(s.Finished, func(a, b TaskView) int { return b.When.Compare(a.When) })
	s.Finished = s.Finished[:min(len(s.Finished), 30)]

	beats, err := r.workers()
	if err != nil {
		return s, err
	}
	for _, f := range beats {
		v := WorkerView{Name: f["worker"], Slots: f["slots"], Running: parseList(f["running"]), Labels: parseList(f["labels"])}
		v.Seen, _ = time.Parse(time.RFC3339, f["at"])
		v.Status = "live"
		if age := now.Sub(v.Seen); age > offlineAfter {
			v.Status = "offline"
		} else if age > silentAfter {
			v.Status = "silent"
		}
		s.Workers = append(s.Workers, v)
	}

	out, err := r.git("log", "-n", "40", "--format=%ct%x09%an%x09%s", "HEAD")
	if err != nil {
		return s, err
	}
	for _, l := range lines(out) {
		if parts := strings.SplitN(l, "\t", 3); len(parts) == 3 {
			var ts int64
			fmt.Sscan(parts[0], &ts)
			s.Activity = append(s.Activity, Event{At: time.Unix(ts, 0), Author: parts[1], Msg: parts[2]})
		}
	}
	s.Health, s.Problems = health(s)
	return s, nil
}

// health is "warn" when something needs a person's attention; problems say what, in plain words.
func health(s State) (string, []string) {
	var problems []string
	live := 0
	for _, w := range s.Workers {
		switch w.Status {
		case "live":
			live++
		case "silent":
			problems = append(problems, fmt.Sprintf("%s has been silent for %s", w.Name, s.Updated.Sub(w.Seen).Round(time.Minute)))
		}
	}
	if n := s.Last24h["failed"]; n > 0 {
		problems = append(problems, fmt.Sprintf("%d task%s failed in the last 24h", n, plural(n)))
	}
	if len(s.Queue) > 0 && live == 0 {
		problems = append(problems, fmt.Sprintf("%d task%s queued but no worker is live", len(s.Queue), plural(len(s.Queue))))
	}
	if len(problems) > 0 {
		return "warn", problems
	}
	return "ok", nil
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

func preview(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > 160 {
		return string(r[:160]) + "…"
	}
	return s
}

// App ties a worker to the dashboard and tray.
type App struct {
	w       *Worker
	addr    string
	url     string
	allowed []string // Host headers the dashboard answers to
	changed chan struct{}
	mu      sync.Mutex
	st      State
}

func (a *App) state() State {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.st
}

// observe runs on the worker's goroutine, which owns the clone, so reading it here never races a sync.
func (a *App) observe(passErr error) {
	st, err := buildState(a.w, time.Now())
	a.mu.Lock()
	if err = cmp.Or(passErr, err); err != nil {
		st = a.st // keep showing the last good picture, marked as stale
		st.Health, st.Problems = "down", []string{"can't reach the cluster: " + firstLine(err.Error())}
	}
	a.st = st
	a.mu.Unlock()
	select {
	case a.changed <- struct{}{}:
	default:
	}
}

func firstLine(s string) string {
	l, _, _ := strings.Cut(s, "\n")
	return l
}

func (a *App) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'")
		w.Write(uiHTML)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(a.state())
	})
	mux.HandleFunc("GET /api/task", func(w http.ResponseWriter, r *http.Request) {
		st := a.state()
		id := r.URL.Query().Get("id")
		var where string
		for _, list := range [][]TaskView{st.Queue, st.Running, st.Finished} {
			for _, t := range list {
				if t.ID == id {
					where = t.State
				}
			}
		}
		if where == "" {
			http.NotFound(w, r)
			return
		}
		// Read from git objects at the snapshot's commit: safe while the worker resets the working tree.
		res := map[string]string{"id": id, "state": where}
		if data, err := git(a.w.repo.Dir, "show", st.Commit+":"+where+"/"+id+".md"); err == nil {
			if t, err := parseTask(id, []byte(data)); err == nil {
				res["prompt"] = t.Prompt
			}
		}
		res["log"], _ = git(a.w.repo.Dir, "show", st.Commit+":"+where+"/"+id+".log")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(res)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Only answer to the names we listen on, so a web page can't reach us through DNS rebinding.
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if !slices.Contains(a.allowed, strings.Trim(host, "[]")) {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func cmdApp(args []string) error {
	fs := flag.NewFlagSet("app", flag.ContinueOnError)
	path := fs.String("config", defaultConfigPath(), "config file")
	logPath := fs.String("log", "", "append logs to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *logPath != "" {
		f, err := os.OpenFile(*logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		log.SetOutput(f)
	}
	a, err := newApp(*path)
	if err != nil {
		log.Print(err)
		return err
	}
	// The listener doubles as a single-instance lock: two apps on one config would be one worker twice.
	ln, err := net.Listen("tcp", a.addr)
	if err != nil {
		err = fmt.Errorf("dashboard address %s is taken; is cluster app already running? (%w)", a.addr, err)
		log.Print(err)
		return err
	}
	srv := &http.Server{Handler: a.handler(), ReadHeaderTimeout: 10 * time.Second}
	go srv.Serve(ln)
	log.Printf("dashboard at %s (%s)", a.url, map[bool]string{true: "watching", false: "working"}[a.w.watchOnly])

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	if !trayAvailable() {
		return a.w.Run(ctx)
	}
	go func() {
		done <- a.w.Run(ctx) // releases this machine's tasks before returning
		quitTray()
	}()
	runTray(a, stop) // the tray owns the main thread until quitTray
	return <-done
}

// newApp loads and checks everything the app needs, without starting anything.
func newApp(configPath string) (*App, error) {
	cfg, err := loadConfig(configPath)
	if err != nil {
		return nil, err
	}
	if cfg.Dir == "" {
		return nil, fmt.Errorf("%s: set \"dir\" to the clone the app uses (one used only by cluster)", configPath)
	}
	r, err := openRepo(cfg.Dir)
	if err != nil {
		return nil, err
	}
	w, err := newWorker(r, cfg)
	if err != nil {
		return nil, err
	}
	addr := cmp.Or(cfg.UI, defaultUI)
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("ui %q: %w", addr, err)
	}
	a := &App{w: w, addr: addr, url: "http://" + addr, changed: make(chan struct{}, 1),
		allowed: []string{"localhost", "127.0.0.1", "::1"}, st: State{Health: "starting", Machine: w.cfg.Name}}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		a.url = "http://localhost:" + port
	} else {
		a.allowed = append(a.allowed, host)
	}
	w.onPass = a.observe
	return a, nil
}

func trayAvailable() bool {
	// Headless Linux (a server, a container) has no session bus to put an icon on.
	return runtime.GOOS != "linux" || os.Getenv("DBUS_SESSION_BUS_ADDRESS") != ""
}

func openBrowser(u string) error {
	switch runtime.GOOS {
	case "darwin":
		return exec.Command("open", u).Start()
	case "windows":
		return exec.Command("rundll32", "url.dll,FileProtocolHandler", u).Start()
	default:
		return exec.Command("xdg-open", u).Start()
	}
}

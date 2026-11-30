package main

import (
	"debug/pe"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// busyCluster has a done task, a failed one, and one queued that no worker can take.
func busyCluster(t *testing.T) (*fixture, *Worker, string) {
	f := newFixture(t)
	ok := f.add("say hi")
	f.add("please fail")
	f.add("gpu job", func(t *Task) { t.Requires = []string{"gpu"} })
	w := f.worker("box", Config{Slots: 2})
	w.Tick()
	waitFinish(t, w)
	waitFinish(t, w)
	w.Tick()
	w.beatNow(t)
	return f, w, ok
}

func TestBuildStateAndHealth(t *testing.T) {
	_, w, _ := busyCluster(t)
	st, err := buildState(w, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if st.Counts["done"] != 1 || st.Counts["failed"] != 1 || len(st.Queue) != 1 || st.Last24h["failed"] != 1 {
		t.Fatalf("counts %v last24h %v queue %d", st.Counts, st.Last24h, len(st.Queue))
	}
	if st.Health != "warn" || !strings.Contains(strings.Join(st.Problems, ";"), "1 task failed") {
		t.Fatalf("health %s %v", st.Health, st.Problems)
	}
	if len(st.Workers) != 1 || st.Workers[0].Status != "live" || st.Workers[0].Name != "box" {
		t.Fatalf("workers %+v", st.Workers)
	}
	if len(st.Finished) != 2 || st.Finished[0].When.Before(st.Finished[1].When) {
		t.Fatalf("finished not newest first: %+v", st.Finished)
	}
	if len(st.Activity) == 0 || !strings.HasPrefix(st.Activity[0].Msg, "done") {
		t.Fatalf("activity %+v", st.Activity)
	}
	if st.Queue[0].Prompt != "gpu job" || st.Queue[0].Requires[0] != "gpu" {
		t.Fatalf("queue view %+v", st.Queue[0])
	}

	later, _ := buildState(w, time.Now().Add(10*time.Minute))
	p := strings.Join(later.Problems, ";")
	if later.Workers[0].Status != "silent" || !strings.Contains(p, "box has been silent") || !strings.Contains(p, "no worker is live") {
		t.Fatalf("10 minutes on: %v", later.Problems)
	}
	if muchLater, _ := buildState(w, time.Now().Add(48*time.Hour)); muchLater.Workers[0].Status != "offline" {
		t.Fatalf("2 days on: %s", muchLater.Workers[0].Status)
	}
}

func TestHealthyWhenNothingIsWrong(t *testing.T) {
	if h, p := health(State{Workers: []WorkerView{{Status: "live"}}, Last24h: map[string]int{"done": 3}}); h != "ok" || p != nil {
		t.Fatalf("%s %v", h, p)
	}
}

func TestObserveMarksDownButKeepsLastPicture(t *testing.T) {
	_, w, _ := busyCluster(t)
	a := &App{w: w, changed: make(chan struct{}, 1)}
	a.observe(nil)
	a.observe(errors.New("git fetch -q origin: exit status 128: could not resolve host\nmore"))
	st := a.state()
	if st.Health != "down" || st.Counts["done"] != 1 || !strings.Contains(st.Problems[0], "could not resolve host") || strings.Contains(st.Problems[0], "more") {
		t.Fatalf("%s %v %v", st.Health, st.Problems, st.Counts)
	}
	select {
	case <-a.changed:
	default:
		t.Fatal("tray not told about the change")
	}
}

func TestDashboard(t *testing.T) {
	_, w, ok := busyCluster(t)
	a := &App{w: w, changed: make(chan struct{}, 1), allowed: []string{"localhost", "127.0.0.1", "::1"}}
	a.observe(nil)
	srv := httptest.NewServer(a.handler())
	defer srv.Close()
	get := func(path, host string) (*http.Response, string) {
		req, _ := http.NewRequest("GET", srv.URL+path, nil)
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var b strings.Builder
		buf := make([]byte, 4096)
		for {
			n, err := resp.Body.Read(buf)
			b.Write(buf[:n])
			if err != nil {
				break
			}
		}
		return resp, b.String()
	}
	if resp, body := get("/", "localhost:7420"); resp.StatusCode != 200 || !strings.Contains(body, "<title>cluster</title>") {
		t.Fatalf("index: %d", resp.StatusCode)
	}
	if resp, _ := get("/api/state", "attacker.example:7420"); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("DNS-rebound request got %d", resp.StatusCode)
	}
	_, body := get("/api/state", "127.0.0.1:7420")
	var st State
	if err := json.Unmarshal([]byte(body), &st); err != nil || st.Counts["done"] != 1 {
		t.Fatalf("state: %v %s", err, body)
	}
	_, body = get("/api/task?id="+ok, "localhost")
	var task map[string]string
	if err := json.Unmarshal([]byte(body), &task); err != nil || task["prompt"] != "say hi" || !strings.Contains(task["log"], "ran: say hi") {
		t.Fatalf("task: %v %s", err, body)
	}
	if resp, _ := get("/api/task?id=../../etc/passwd", "localhost"); resp.StatusCode != 404 {
		t.Fatalf("unknown task got %d", resp.StatusCode)
	}
}

func TestWatchOnlyNeverClaimsOrBeats(t *testing.T) {
	f := newFixture(t)
	id := f.add("say hi")
	w, err := newWorker(f.clone("viewer"), Config{Name: "viewer"})
	if err != nil || !w.watchOnly {
		t.Fatalf("watch-only worker: %v", err)
	}
	passes := 0
	w.onPass = func(error) { passes++ }
	w.Tick()
	if len(w.running) != 0 || f.state(id) != "queue" || passes != 1 {
		t.Fatalf("running %v state %s passes %d", w.running, f.state(id), passes)
	}
	if ws, _ := f.human.workers(); len(ws) != 0 {
		t.Fatalf("viewer showed up as a worker: %v", ws)
	}
}

func TestNewAppNeedsDir(t *testing.T) {
	cfg := filepath.Join(t.TempDir(), "c.json")
	os.WriteFile(cfg, []byte(`{"name":"x"}`), 0o644)
	if _, err := newApp(cfg); err == nil || !strings.Contains(err.Error(), `"dir"`) {
		t.Fatalf("err = %v", err)
	}
	os.WriteFile(cfg, []byte(`{"name":"x","trusted_signer":"typo"}`), 0o644)
	if _, err := newApp(cfg); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("typo'd key accepted: %v", err)
	}
}

func TestGuiSubsystem(t *testing.T) {
	if _, err := guiSubsystem([]byte("#!/bin/sh\necho not windows\n")); err == nil {
		t.Fatal("patched a non-Windows file")
	}
	if testing.Short() {
		t.Skip("builds a Windows binary")
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go toolchain not on PATH")
	}
	exe := filepath.Join(t.TempDir(), "cluster.exe")
	build := exec.Command("go", "build", "-o", exe, ".")
	build.Env = append(os.Environ(), "GOOS=windows", "GOARCH=amd64", "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	data, _ := os.ReadFile(exe)
	subsystem := func(b []byte) uint16 {
		os.WriteFile(exe, b, 0o644)
		f, err := pe.Open(exe)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		return f.OptionalHeader.(*pe.OptionalHeader64).Subsystem
	}
	if s := subsystem(data); s != pe.IMAGE_SUBSYSTEM_WINDOWS_CUI {
		t.Fatalf("built as subsystem %d", s)
	}
	gui, err := guiSubsystem(data)
	if err != nil {
		t.Fatal(err)
	}
	if s := subsystem(gui); s != pe.IMAGE_SUBSYSTEM_WINDOWS_GUI {
		t.Fatalf("patched to subsystem %d", s)
	}
}

func TestServiceFiles(t *testing.T) {
	p := plist("/Apps/My <cluster>/cluster", "/cfg/w.json", "/logs/c.log", "/opt/homebrew/bin:/usr/bin")
	for _, want := range []string{"<string>/Apps/My &lt;cluster&gt;/cluster</string>", "<string>app</string>", "/opt/homebrew/bin:/usr/bin", "<key>SuccessfulExit</key><false/>"} {
		if !strings.Contains(p, want) {
			t.Errorf("plist lacks %q", want)
		}
	}
	u := unit("/home/me/my bin/cluster", "/home/me/100%.json", "/usr/bin")
	if !strings.Contains(u, `ExecStart="/home/me/my bin/cluster" app -config "/home/me/100%%.json"`) || !strings.Contains(u, `Environment="PATH=/usr/bin"`) {
		t.Errorf("unit:\n%s", u)
	}
}

func TestTrayIcons(t *testing.T) {
	for h, c := range healthColor {
		if png := dot(c); runtime.GOOS != "windows" && string(png[1:4]) != "PNG" {
			t.Fatalf("%s icon is not a PNG", h)
		}
	}
	i := ico([]byte("\x89PNGdata"), 64)
	if binary.LittleEndian.Uint16(i[4:]) != 1 || binary.LittleEndian.Uint32(i[18:]) != 22 || string(i[23:26]) != "PNG" {
		t.Fatalf("bad ico header % x", i[:26])
	}
}

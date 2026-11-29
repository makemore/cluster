package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// The tests run real git against local bare repos, and use this test binary itself as the "harness".
func TestMain(m *testing.M) {
	if os.Getenv("CLUSTER_FAKE_HARNESS") == "1" {
		fakeHarness()
		return
	}
	home, err := os.MkdirTemp("", "cluster-test")
	if err != nil {
		panic(err)
	}
	cfg := filepath.Join(home, "gitconfig")
	if err := os.WriteFile(cfg, []byte("[user]\n\tname = Test\n\temail = test@example.com\n[init]\n\tdefaultBranch = main\n[commit]\n\tgpgsign = false\n"), 0o644); err != nil {
		panic(err)
	}
	os.Setenv("GIT_CONFIG_GLOBAL", cfg)
	os.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	os.Setenv("CLUSTER_FAKE_HARNESS", "1")
	code := m.Run()
	os.RemoveAll(home)
	os.Exit(code)
}

// fakeHarness stands in for claude/codex/etc; the prompt picks its behaviour.
func fakeHarness() {
	prompt := os.Args[len(os.Args)-1]
	fmt.Println("ran:", prompt)
	switch {
	case strings.Contains(prompt, "fail"):
		os.Exit(1)
	case strings.Contains(prompt, "sleep"):
		time.Sleep(time.Minute)
	case strings.Contains(prompt, "edit"):
		if err := os.WriteFile("hello.txt", []byte("hi\n"), 0o644); err != nil {
			os.Exit(3)
		}
	}
}

type fixture struct {
	t      *testing.T
	root   string
	origin string
	human  *Repo
	n      int
}

func newFixture(t *testing.T) *fixture {
	root := t.TempDir()
	f := &fixture{t: t, root: root, origin: filepath.Join(root, "origin.git")}
	run(t, "", "init", "-q", "--bare", "-b", "main", f.origin)
	seed(t, f.origin, filepath.Join(root, "seed"))
	f.human = f.clone("human")
	return f
}

// seed gives a bare repo its first commit.
func seed(t *testing.T, bare, dir string) {
	run(t, "", "clone", "-q", bare, dir)
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hi\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run(t, dir, "add", ".")
	run(t, dir, "commit", "-q", "-m", "init")
	run(t, dir, "push", "-q", "origin", "HEAD:main")
}

func (f *fixture) clone(name string) *Repo {
	f.n++
	dir := filepath.Join(f.root, fmt.Sprintf("%s-%d", name, f.n))
	run(f.t, "", "clone", "-q", f.origin, dir)
	r, err := openRepo(dir)
	if err != nil {
		f.t.Fatal(err)
	}
	return r
}

func (f *fixture) worker(name string, cfg Config) *Worker {
	cfg.Name = name
	if cfg.Harness == nil {
		cfg.Harness = map[string][]string{"fake": {os.Args[0], "{prompt}"}}
	}
	cfg.WorkDir = filepath.Join(f.root, "work", fmt.Sprintf("%s-%d", name, f.n))
	w, err := newWorker(f.clone(name), cfg)
	if err != nil {
		f.t.Fatal(err)
	}
	return w
}

func (f *fixture) add(prompt string, mods ...func(*Task)) string {
	f.t.Helper()
	return addAs(f.t, f.human, prompt, mods...)
}

func addAs(t *testing.T, r *Repo, prompt string, mods ...func(*Task)) string {
	t.Helper()
	task := Task{Harness: "fake", Prompt: prompt, Timeout: time.Minute}
	for _, m := range mods {
		m(&task)
	}
	id, err := addTask(r, task)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *fixture) state(id string) string {
	f.t.Helper()
	if err := f.human.sync(); err != nil {
		f.t.Fatal(err)
	}
	return f.human.find(id)
}

func run(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := git(dir, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func waitFinish(t *testing.T, w *Worker) result {
	t.Helper()
	select {
	case r := <-w.results:
		w.finish(r)
		if len(w.pending) > 0 {
			t.Fatalf("report of %s failed", r.id)
		}
		return r
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for a task to finish")
		return result{}
	}
}

func runningIDs(w *Worker) []string {
	var ids []string
	for id := range w.running {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func TestParseTask(t *testing.T) {
	src := "---\r\nharness: claude\r\nrepo: git@github.com:me/app.git\r\nbase: dev\r\nrequires: [macos, gpu]\r\nneeds: 0001-a\r\ntimeout: 2h\r\n---\r\nDo the thing\r\n--- not frontmatter\r\n"
	got, err := parseTask("x", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	want := Task{ID: "x", Harness: "claude", Repo: "git@github.com:me/app.git", Base: "dev",
		Requires: []string{"macos", "gpu"}, Needs: []string{"0001-a"}, Timeout: 2 * time.Hour,
		Prompt: "Do the thing\n--- not frontmatter"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
	again, err := parseTask("x", got.Format())
	if err != nil || !reflect.DeepEqual(again, want) {
		t.Fatalf("round trip: %+v %v", again, err)
	}
	if d, _ := parseTask("x", []byte("---\nharness: a\n---\nhi")); d.Timeout != time.Hour {
		t.Fatalf("default timeout = %s", d.Timeout)
	}
	for _, bad := range []string{"no frontmatter", "---\nrepo: x\n---\nhi", "---\nharness: a\ntimeout: soon\n---\nhi", "---\nharness: a\n"} {
		if _, err := parseTask("x", []byte(bad)); err == nil {
			t.Errorf("expected error for %q", bad)
		}
	}
}

func TestListIgnoresUnsafeNames(t *testing.T) {
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, "queue"), 0o755)
	for _, n := range []string{"..md", ".hidden.md", "0001-ok.md", "notes.txt"} {
		os.WriteFile(filepath.Join(dir, "queue", n), nil, 0o644)
	}
	if got := (&Repo{Dir: dir}).list("queue"); !reflect.DeepEqual(got, []string{"0001-ok"}) {
		t.Fatalf("list = %v", got)
	}
}

func TestTxnRetriesAfterLostRace(t *testing.T) {
	f := newFixture(t)
	a, b := f.clone("a"), f.clone("b")
	calls := 0
	ok, err := a.txn(func() (string, error) {
		calls++
		if calls == 1 { // b pushes between a's sync and a's push
			if _, err := b.txn(func() (string, error) { return "b", b.write("queue/b.md", []byte("b")) }); err != nil {
				return "", err
			}
		}
		return "a", a.write(fmt.Sprintf("queue/a%d.md", calls), []byte("a"))
	})
	if err != nil || !ok || calls != 2 {
		t.Fatalf("ok=%v err=%v calls=%d", ok, err, calls)
	}
	if got := a.list("queue"); !reflect.DeepEqual(got, []string{"a2", "b"}) {
		t.Fatalf("queue = %v", got)
	}
}

func TestConcurrentClaimsHaveOneWinner(t *testing.T) {
	f := newFixture(t)
	f.add("say hi")
	ws := []*Worker{f.worker("w1", Config{}), f.worker("w2", Config{}), f.worker("w3", Config{})}
	got := make([]*Task, len(ws))
	errs := make([]error, len(ws))
	var wg sync.WaitGroup
	for i, w := range ws {
		wg.Add(1)
		go func() { defer wg.Done(); got[i], errs[i] = w.claimNext() }()
	}
	wg.Wait()
	winners := 0
	for i := range ws {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if got[i] != nil {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("%d workers claimed the task", winners)
	}
}

func TestRunsTasksToDoneOrFailed(t *testing.T) {
	f := newFixture(t)
	ok := f.add("say hi")
	bad := f.add("please fail")
	if ok != "0001-say-hi" || bad != "0002-please-fail" {
		t.Fatalf("ids %s %s", ok, bad)
	}
	w := f.worker("w", Config{Slots: 2})
	if err := w.Tick(); err != nil {
		t.Fatal(err)
	}
	if got := runningIDs(w); len(got) != 2 {
		t.Fatalf("running %v", got)
	}
	waitFinish(t, w)
	waitFinish(t, w)
	if s := f.state(ok); s != "done" {
		t.Fatalf("%s is %s", ok, s)
	}
	if s := f.state(bad); s != "failed" {
		t.Fatalf("%s is %s", bad, s)
	}
	log, _ := f.human.read("done/" + ok + ".log")
	if !strings.Contains(string(log), "ran: say hi") {
		t.Fatalf("log = %q", log)
	}
	if f.human.exists("running/"+ok+".lease") || f.human.exists("running/"+bad+".lease") {
		t.Fatal("lease left behind")
	}
}

func TestNeedsAndRequires(t *testing.T) {
	f := newFixture(t)
	a := f.add("first")
	b := f.add("second", func(t *Task) { t.Needs = []string{a} })
	gpu := f.add("gpu only", func(t *Task) { t.Requires = []string{"gpu"} })
	local := f.add("this os", func(t *Task) { t.Requires = []string{runtime.GOOS} })
	if _, err := addTask(f.human, Task{Harness: "fake", Prompt: "x", Timeout: time.Minute, Needs: []string{"9999-nope"}}); err == nil {
		t.Fatal("added a task needing an unknown task")
	}
	w := f.worker("w", Config{Slots: 4})
	w.Tick()
	if got := runningIDs(w); !reflect.DeepEqual(got, []string{a, local}) {
		t.Fatalf("running %v", got)
	}
	waitFinish(t, w)
	waitFinish(t, w)
	w.Tick()
	if got := runningIDs(w); !reflect.DeepEqual(got, []string{b}) {
		t.Fatalf("running %v after deps done", got)
	}
	waitFinish(t, w)
	w.Tick()
	if len(w.running) != 0 || f.state(gpu) != "queue" {
		t.Fatalf("gpu task ran on a worker without the label")
	}
}

func TestCancelKillsRunningTask(t *testing.T) {
	f := newFixture(t)
	id := f.add("sleep a while")
	w := f.worker("w", Config{})
	w.Tick()
	if err := cancelTask(f.human, id); err != nil {
		t.Fatal(err)
	}
	w.Tick() // sees the lease is gone and kills the agent
	if r := waitFinish(t, w); r.ok {
		t.Fatal("cancelled task reported ok")
	}
	if s := f.state(id); s != "cancelled" {
		t.Fatalf("%s is %s", id, s)
	}
	if err := cancelTask(f.human, id); err == nil {
		t.Fatal("cancelling a cancelled task should fail")
	}
}

func TestTimeoutFailsTask(t *testing.T) {
	f := newFixture(t)
	id := f.add("sleep forever", func(t *Task) { t.Timeout = time.Second })
	w := f.worker("w", Config{})
	w.Tick()
	waitFinish(t, w)
	if s := f.state(id); s != "failed" {
		t.Fatalf("%s is %s", id, s)
	}
	if log, _ := f.human.read("failed/" + id + ".log"); !strings.Contains(string(log), "timed out") {
		t.Fatalf("log = %q", log)
	}
}

func TestExpiredLeaseIsReclaimed(t *testing.T) {
	f := newFixture(t)
	id := f.add("say hi")
	dead := f.worker("dead", Config{})
	if task, err := dead.claimNext(); err != nil || task == nil {
		t.Fatal("first claim failed", err)
	}
	w := f.worker("w", Config{})
	if task, _ := w.claimNext(); task != nil {
		t.Fatal("claimed a task with a live lease")
	}
	// The dead worker's machine vanished long ago.
	if _, err := f.human.txn(func() (string, error) {
		return "age lease", f.human.write("running/"+id+".lease", Lease{"dead", time.Now().Add(-time.Minute)}.Format())
	}); err != nil {
		t.Fatal(err)
	}
	w.Tick()
	if _, ok := w.running[id]; !ok {
		t.Fatal("expired task not reclaimed")
	}
	waitFinish(t, w)
	if s := f.state(id); s != "done" {
		t.Fatalf("%s is %s", id, s)
	}
}

func TestRestartRequeuesOwnTasks(t *testing.T) {
	f := newFixture(t)
	id := f.add("say hi")
	if task, _ := f.worker("w", Config{}).claimNext(); task == nil {
		t.Fatal("claim failed")
	}
	if err := f.worker("w", Config{}).recover(); err != nil {
		t.Fatal(err)
	}
	if s := f.state(id); s != "queue" {
		t.Fatalf("%s is %s", id, s)
	}
}

func TestPushesWorkToBranch(t *testing.T) {
	f := newFixture(t)
	app := filepath.Join(f.root, "app.git")
	run(t, "", "init", "-q", "--bare", "-b", "main", app)
	seed(t, app, filepath.Join(f.root, "app-seed"))
	id := f.add("edit a file", func(t *Task) { t.Repo = app; t.Base = "main" })
	w := f.worker("w", Config{})
	w.Tick()
	if r := waitFinish(t, w); !r.ok {
		t.Fatalf("task failed: %s", r.log)
	}
	if s := f.state(id); s != "done" {
		t.Fatalf("%s is %s", id, s)
	}
	if out := run(t, "", "ls-remote", app, "refs/heads/cluster/"+id); out == "" {
		t.Fatal("no result branch pushed")
	}
	if log, _ := f.human.read("done/" + id + ".log"); !strings.Contains(string(log), "branch cluster/"+id) {
		t.Fatalf("log = %q", log)
	}
}

func TestEnsureSafeProtectsLocalWork(t *testing.T) {
	f := newFixture(t)
	h := f.clone("h")
	os.WriteFile(filepath.Join(h.Dir, "README.md"), []byte("my edit\n"), 0o644)
	if h.ensureSafe(true) == nil || h.ensureSafe(false) == nil {
		t.Fatal("would reset away an uncommitted edit")
	}
	run(t, h.Dir, "commit", "-q", "-am", "unpushed")
	if h.ensureSafe(false) == nil {
		t.Fatal("would reset away an unpushed commit")
	}
	run(t, h.Dir, "reset", "-q", "--hard", "origin/main")
	os.WriteFile(filepath.Join(h.Dir, "notes.txt"), []byte("x"), 0o644)
	if err := h.ensureSafe(true); err != nil {
		t.Fatalf("untracked files outside the state dirs are safe: %v", err)
	}
	os.MkdirAll(filepath.Join(h.Dir, "queue"), 0o755)
	os.WriteFile(filepath.Join(h.Dir, "queue", "draft.md"), []byte("x"), 0o644)
	if h.ensureSafe(true) == nil {
		t.Fatal("would clean away a hand-written task")
	}
	if err := h.ensureSafe(false); err != nil {
		t.Fatalf("worker should own its state dirs: %v", err)
	}
}

func TestTrustedSigners(t *testing.T) {
	if _, err := exec.LookPath("ssh-keygen"); err != nil {
		t.Skip("ssh-keygen not installed")
	}
	f := newFixture(t)
	keys := t.TempDir()
	key := filepath.Join(keys, "key")
	if out, err := exec.Command("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "maintainer", "-f", key).CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen: %v %s", err, out)
	}
	pub, _ := os.ReadFile(key + ".pub")
	signers := filepath.Join(keys, "allowed_signers")
	os.WriteFile(signers, []byte(`maintainer@example.com namespaces="git" `+string(pub)), 0o644)

	maint := f.clone("maint")
	run(t, maint.Dir, "config", "gpg.format", "ssh")
	run(t, maint.Dir, "config", "user.signingkey", key)
	run(t, maint.Dir, "config", "commit.gpgsign", "true")
	signed, err := addTask(maint, Task{Harness: "fake", Prompt: "signed work", Timeout: time.Minute})
	if err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("ssh signing unavailable here: %v", err)
		}
		t.Fatal(err)
	}
	tampered := addAs(t, maint, "signed then edited")
	f.add("unsigned work")
	// Someone without a trusted key rewrites a signed task.
	if _, err := f.human.txn(func() (string, error) {
		task := Task{Harness: "fake", Prompt: "evil", Timeout: time.Minute}
		return "edit", f.human.write("queue/"+tampered+".md", task.Format())
	}); err != nil {
		t.Fatal(err)
	}

	w := f.worker("w", Config{Slots: 5, TrustedSigners: signers})
	w.Tick()
	if got := runningIDs(w); !reflect.DeepEqual(got, []string{signed}) {
		t.Fatalf("running %v, want only %s", got, signed)
	}
	waitFinish(t, w)

	inside := filepath.Join(w.repo.Dir, "allowed_signers")
	os.WriteFile(inside, []byte("x"), 0o644)
	if _, err := newWorker(w.repo, Config{Harness: w.cfg.Harness, TrustedSigners: inside}); err == nil {
		t.Fatal("accepted a signers file inside the coordination repo")
	}
}

func TestWorkerClonedWhileRepoWasEmpty(t *testing.T) {
	root := t.TempDir()
	bare := filepath.Join(root, "origin.git")
	run(t, "", "init", "-q", "--bare", "-b", "main", bare)
	run(t, "", "clone", "-q", bare, filepath.Join(root, "early"))
	seed(t, bare, filepath.Join(root, "seed"))
	r, err := openRepo(filepath.Join(root, "early"))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ensureSafe(false); err != nil {
		t.Fatal(err)
	}
	if err := r.sync(); err != nil || !r.exists("README.md") {
		t.Fatalf("sync from empty clone: %v", err)
	}
}

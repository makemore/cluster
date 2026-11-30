package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
)

// Config is a worker machine's local settings. It never lives in the coordination repo.
type Config struct {
	Name           string              `json:"name"`
	Labels         []string            `json:"labels"`
	Slots          int                 `json:"slots"`
	Poll           string              `json:"poll"`
	Harness        map[string][]string `json:"harness"`
	TrustedSigners string              `json:"trusted_signers"`
	WorkDir        string              `json:"work_dir"`
	Dir            string              `json:"dir"` // the clone to use (default: the current directory)
	UI             string              `json:"ui"`  // dashboard address for `cluster app`
}

type result struct {
	id  string
	ok  bool
	log string
}

type candidate struct {
	dir string
	t   Task
}

type Worker struct {
	cfg      Config
	repo     *Repo
	poll     time.Duration
	running  map[string]context.CancelFunc
	results  chan result
	pending  []result        // finished but not yet reported (push failed)
	trust    map[string]bool // task blobs already verified as signed
	noted    map[string]bool // tasks we've already logged a skip reason for
	poke     chan struct{}   // doorbell rings
	seen     string          // origin head at the end of the last full pass
	lastRun  time.Time       // last full pass
	lastBeat time.Time
	// watchOnly: no harnesses, so follow the cluster without running tasks (the app on a viewer's machine).
	watchOnly bool
	onPass    func(err error) // called after every full pass, or with the error that stopped one
}

const (
	fullPassEvery  = time.Minute // also look when nothing was pushed, so expired leases get noticed
	heartbeatEvery = time.Minute
)

func newWorker(repo *Repo, cfg Config) (*Worker, error) {
	var err error
	if cfg.Name == "" {
		if cfg.Name, err = os.Hostname(); err != nil {
			return nil, err
		}
	}
	if cfg.Slots <= 0 {
		cfg.Slots = 1
	}
	if cfg.Poll == "" {
		cfg.Poll = "3s"
	}
	if _, err := git(repo.Dir, "check-ref-format", "refs/workers/"+cfg.Name); err != nil || !validID.MatchString(cfg.Name) {
		return nil, fmt.Errorf("worker name %q must be letters, digits, '.', '_' or '-'", cfg.Name)
	}
	poll, err := time.ParseDuration(cfg.Poll)
	if err != nil {
		return nil, fmt.Errorf("bad poll %q: %w", cfg.Poll, err)
	}
	for name, argv := range cfg.Harness {
		if len(argv) == 0 {
			return nil, fmt.Errorf("harness %q has an empty command", name)
		}
	}
	if cfg.WorkDir == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return nil, err
		}
		cfg.WorkDir = filepath.Join(cache, "cluster", "work")
	}
	cfg.Labels = append(slices.Clone(cfg.Labels), runtime.GOOS, runtime.GOARCH)
	if cfg.TrustedSigners != "" {
		if cfg.TrustedSigners, err = filepath.Abs(cfg.TrustedSigners); err != nil {
			return nil, err
		}
		if _, err := os.Stat(cfg.TrustedSigners); err != nil {
			return nil, fmt.Errorf("trusted_signers: %w", err)
		}
		// A signers file inside the repo could be edited by anyone with push access, defeating the point.
		if rel, err := filepath.Rel(repo.Dir, cfg.TrustedSigners); err == nil && !strings.HasPrefix(rel, "..") {
			return nil, errors.New("trusted_signers must live outside the coordination repo")
		}
	}
	if err := repo.ensureSafe(false); err != nil {
		return nil, err
	}
	return &Worker{
		cfg:       cfg,
		repo:      repo,
		poll:      poll,
		running:   map[string]context.CancelFunc{},
		results:   make(chan result, cfg.Slots),
		trust:     map[string]bool{},
		noted:     map[string]bool{},
		poke:      make(chan struct{}, 1),
		watchOnly: len(cfg.Harness) == 0,
	}, nil
}

func (w *Worker) Run(ctx context.Context) error {
	if w.cfg.TrustedSigners == "" && !w.watchOnly {
		log.Printf("warning: no trusted_signers set, so this worker runs every task anyone with push access adds")
	}
	if !w.watchOnly {
		if err := w.recover(); err != nil {
			return err
		}
	}
	if w.repo.notify != "" {
		go listen(ctx, w.repo.notify, w.poke)
	}
	for {
		if err := w.Tick(); err != nil {
			log.Print(err)
			if w.onPass != nil {
				w.onPass(err)
			}
		}
		select {
		case <-ctx.Done():
			return w.shutdown()
		case r := <-w.results:
			w.finish(r)
		case <-w.poke:
			time.Sleep(500 * time.Millisecond) // let a burst of rings settle into one pass
		case <-time.After(w.poll):
		}
	}
}

// Tick is one pass: report finished work, stop tasks that were cancelled or taken over, claim more.
// Most ticks are one ls-remote; the full pass (fetch, reset, scan) runs only when origin moved.
func (w *Worker) Tick() error {
	w.flush()
	if !w.watchOnly {
		w.heartbeat()
	}
	if head, err := w.repo.remoteHead(); err == nil && head == w.seen && time.Since(w.lastRun) < fullPassEvery {
		return nil
	}
	w.lastRun = time.Now()
	if err := w.repo.sync(); err != nil {
		return err
	}
	for id, cancel := range w.running {
		if l, err := w.repo.lease(id); err != nil || l.Worker != w.cfg.Name {
			cancel()
		}
	}
	for !w.watchOnly && len(w.running) < w.cfg.Slots {
		t, err := w.claimNext()
		if err != nil {
			return err
		}
		if t == nil {
			break
		}
		log.Printf("claimed %s", t.ID)
		w.start(*t, w.needLogs(*t))
	}
	w.seen, _ = w.repo.git("rev-parse", "HEAD")
	if w.onPass != nil {
		w.onPass(nil)
	}
	return nil
}

func (w *Worker) heartbeat() {
	if time.Since(w.lastBeat) < heartbeatEvery {
		return
	}
	w.lastBeat = time.Now()
	ids := make([]string, 0, len(w.running))
	for id := range w.running {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	status := fmt.Sprintf("worker: %s\nlabels: %s\nslots: %d\nrunning: %s\nat: %s\n", w.cfg.Name,
		strings.Join(w.cfg.Labels, ", "), w.cfg.Slots, strings.Join(ids, ", "), w.lastBeat.UTC().Format(time.RFC3339))
	if err := w.repo.beat(w.cfg.Name, status); err != nil {
		log.Printf("heartbeat: %v", err)
	}
}

// needLogs reads what the tasks this one depends on printed, to hand to the agent.
func (w *Worker) needLogs(t Task) map[string][]byte {
	logs := map[string][]byte{}
	for _, n := range t.Needs {
		if b, err := w.repo.read("done/" + n + ".log"); err == nil {
			logs[n] = b
		}
	}
	return logs
}

func (w *Worker) claimNext() (*Task, error) {
	var got *Task
	_, err := w.repo.txn(func() (string, error) {
		got = nil
		var msgs []string
		now := time.Now()
		for _, c := range w.candidates(now) {
			src := c.dir + "/" + c.t.ID + ".md"
			attempt := 1
			if c.dir == "running" { // its last worker vanished
				attempt = 2
				if l, err := w.repo.lease(c.t.ID); err == nil {
					attempt = l.Attempt + 1
				}
				if attempt > maxAttempts {
					if err := w.giveUp(c.t.ID); err != nil {
						return "", err
					}
					msgs = append(msgs, "give up "+c.t.ID)
					continue
				}
			}
			if !w.trusted(src) {
				w.note(c.t.ID, "not signed by a trusted signer, skipping")
				continue
			}
			if c.dir == "queue" {
				if err := w.repo.move(src, "running/"+c.t.ID+".md"); err != nil {
					return "", err
				}
			}
			lease := Lease{Worker: w.cfg.Name, Until: now.Add(c.t.Timeout + leaseGrace), Attempt: attempt}
			if err := w.repo.write("running/"+c.t.ID+".lease", lease.Format()); err != nil {
				return "", err
			}
			got = &c.t
			msgs = append(msgs, fmt.Sprintf("claim %s (%s, attempt %d)", c.t.ID, w.cfg.Name, attempt))
			break
		}
		return strings.Join(msgs, "; "), nil
	})
	if err != nil {
		got = nil
	}
	return got, err
}

// candidates are queued tasks plus running ones whose lease ran out, filtered to what this machine can do.
func (w *Worker) candidates(now time.Time) []candidate {
	var out []candidate
	consider := func(dir, id string) {
		data, err := w.repo.read(dir + "/" + id + ".md")
		if err != nil {
			return
		}
		t, err := parseTask(id, data)
		if err != nil {
			w.note(id, err.Error())
			return
		}
		if _, ok := w.cfg.Harness[t.Harness]; !ok {
			return
		}
		for _, l := range t.Requires {
			if !slices.Contains(w.cfg.Labels, l) {
				return
			}
		}
		for _, n := range t.Needs {
			if !w.repo.exists("done/" + n + ".md") {
				return
			}
		}
		out = append(out, candidate{dir, t})
	}
	for _, id := range w.repo.list("queue") {
		consider("queue", id)
	}
	for _, id := range w.repo.list("running") {
		if _, mine := w.running[id]; mine {
			continue
		}
		if l, err := w.repo.lease(id); err == nil && now.Before(l.Until) {
			continue
		}
		consider("running", id)
	}
	return out
}

// trusted reports whether this exact task content was in queue/ at a commit signed by a trusted signer.
// Matching on content (the blob) means workers can move a task between dirs without breaking trust,
// but nobody can edit a task after it was signed.
func (w *Worker) trusted(p string) bool {
	if w.cfg.TrustedSigners == "" {
		return true
	}
	blob, err := w.repo.git("rev-parse", "HEAD:"+p)
	if err != nil {
		return false
	}
	if w.trust[blob] {
		return true
	}
	qp := "queue/" + path.Base(p)
	commits, err := w.repo.git("log", "--format=%H", "HEAD", "--", qp)
	if err != nil {
		return false
	}
	for _, c := range lines(commits) {
		if b, err := w.repo.git("rev-parse", c+":"+qp); err != nil || b != blob {
			continue
		}
		if _, err := w.repo.git("-c", "gpg.ssh.allowedSignersFile="+w.cfg.TrustedSigners, "verify-commit", c); err == nil {
			w.trust[blob] = true // only cache successes, so a later signature can still approve a task
			return true
		}
	}
	return false
}

func (w *Worker) note(id, msg string) {
	if !w.noted[id] {
		w.noted[id] = true
		log.Printf("%s: %s", id, msg)
	}
}

func (w *Worker) giveUp(id string) error {
	if err := w.repo.move("running/"+id+".md", "failed/"+id+".md"); err != nil {
		return err
	}
	msg := fmt.Sprintf("cluster: gave up after %d attempts; each time the worker running it stopped responding\n", maxAttempts)
	if err := w.repo.write("failed/"+id+".log", []byte(msg)); err != nil {
		return err
	}
	return w.repo.remove("running/" + id + ".lease")
}

func (w *Worker) start(t Task, needs map[string][]byte) {
	ctx, cancel := context.WithTimeout(context.Background(), t.Timeout)
	w.running[t.ID] = cancel
	go func() {
		defer cancel()
		w.results <- w.execute(ctx, t, needs)
	}()
}

func (w *Worker) execute(ctx context.Context, t Task, needs map[string][]byte) result {
	dir := filepath.Join(w.cfg.WorkDir, t.ID)
	logPath := filepath.Join(dir, "log.txt")
	err := w.runTask(ctx, t, needs, dir, logPath)
	r := result{id: t.ID, ok: err == nil, log: tail(logPath, 200, 64<<10)}
	if err != nil {
		r.log += "\ncluster: " + err.Error() + "\n"
	}
	return r
}

func (w *Worker) runTask(ctx context.Context, t Task, needs map[string][]byte, dir, logPath string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	ws := filepath.Join(dir, "workspace")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	var start string
	if t.Repo != "" {
		args := []string{"clone", "-q"}
		if t.Base != "" {
			args = append(args, "--branch", t.Base)
		}
		if _, err := git("", append(args, "--", t.Repo, ws)...); err != nil {
			return err
		}
		var err error
		if start, err = git(ws, "rev-parse", "HEAD"); err != nil {
			return err
		}
	} else if err := os.MkdirAll(ws, 0o755); err != nil {
		return err
	}
	promptFile := filepath.Join(dir, "prompt.md")
	if err := os.WriteFile(promptFile, []byte(t.Prompt+"\n"), 0o644); err != nil {
		return err
	}
	needsDir := filepath.Join(dir, "needs")
	if err := os.MkdirAll(needsDir, 0o755); err != nil {
		return err
	}
	for id, b := range needs {
		if err := os.WriteFile(filepath.Join(needsDir, id+".log"), b, 0o644); err != nil {
			return err
		}
	}
	logf, err := os.Create(logPath)
	if err != nil {
		return err
	}
	defer logf.Close()

	argv := expand(w.cfg.Harness[t.Harness], strings.NewReplacer(
		"{prompt}", t.Prompt, "{prompt_file}", promptFile, "{task_id}", t.ID, "{workspace}", ws))
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = ws
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.Env = append(os.Environ(), "CLUSTER_TASK_ID="+t.ID, "CLUSTER_PROMPT_FILE="+promptFile,
		"CLUSTER_NEEDS_DIR="+needsDir, "CLUSTER_WORKER="+w.cfg.Name)
	setProcGroup(cmd)
	cmd.Cancel = func() error { return killTree(cmd) }
	cmd.WaitDelay = 10 * time.Second
	if err := cmd.Run(); err != nil {
		switch ctx.Err() {
		case context.DeadlineExceeded:
			return fmt.Errorf("timed out after %s", t.Timeout)
		case context.Canceled:
			return errors.New("cancelled")
		}
		return fmt.Errorf("harness %s: %w", t.Harness, err)
	}
	if t.Repo == "" {
		return nil
	}
	return pushWork(ws, start, t.ID, logf)
}

// pushWork commits anything the agent left uncommitted and pushes to cluster/<id> if there is new work.
func pushWork(ws, start, id string, logf *os.File) error {
	if st, err := git(ws, "status", "--porcelain"); err != nil {
		return err
	} else if st != "" {
		if _, err := git(ws, "add", "-A"); err != nil {
			return err
		}
		if _, err := git(ws, "commit", "-q", "-m", "cluster: "+id); err != nil {
			return err
		}
	}
	head, err := git(ws, "rev-parse", "HEAD")
	if err != nil || head == start {
		return err
	}
	// Force: the branch belongs to this task, and a rerun replaces the earlier attempt.
	if _, err := git(ws, "push", "-q", "origin", "+HEAD:refs/heads/cluster/"+id); err != nil {
		return err
	}
	fmt.Fprintf(logf, "\ncluster: pushed %s to branch cluster/%s\n", head[:12], id)
	return nil
}

func expand(tmpl []string, r *strings.Replacer) []string {
	out := make([]string, len(tmpl))
	for i, a := range tmpl {
		out[i] = r.Replace(a)
	}
	return out
}

// tail keeps the end of a log: the coordination repo is cloned by every worker, so it must stay small.
func tail(path string, maxLines, maxBytes int) string {
	data, _ := os.ReadFile(path)
	if len(data) > maxBytes {
		data = data[len(data)-maxBytes:]
	}
	ls := strings.SplitAfter(string(data), "\n")
	if len(ls) > maxLines {
		ls = ls[len(ls)-maxLines:]
	}
	return strings.Join(ls, "")
}

func (w *Worker) finish(r result) {
	delete(w.running, r.id)
	w.pending = append(w.pending, r)
	w.flush()
}

// flush reports finished tasks; failures stay pending and retry next tick so results survive a network blip.
func (w *Worker) flush() {
	keep := w.pending[:0]
	for _, r := range w.pending {
		if err := w.report(r); err != nil {
			log.Printf("%s: report failed, will retry: %v", r.id, err)
			keep = append(keep, r)
		}
	}
	w.pending = keep
}

func (w *Worker) report(r result) error {
	dest := "done"
	if !r.ok {
		dest = "failed"
	}
	reported, err := w.repo.txn(func() (string, error) {
		if l, err := w.repo.lease(r.id); err != nil || l.Worker != w.cfg.Name {
			return "", nil // cancelled, or taken over after our lease expired: not ours to report
		}
		if err := w.repo.move("running/"+r.id+".md", dest+"/"+r.id+".md"); err != nil {
			return "", err
		}
		if err := w.repo.write(dest+"/"+r.id+".log", []byte(r.log)); err != nil {
			return "", err
		}
		if err := w.repo.remove("running/" + r.id + ".lease"); err != nil {
			return "", err
		}
		return fmt.Sprintf("%s %s (%s)", dest, r.id, w.cfg.Name), nil
	})
	if reported {
		log.Printf("%s: %s", r.id, dest)
	}
	return err
}

// ownLeases applies fn to every task this worker name holds but isn't running in this process.
func (w *Worker) ownLeases(verb string, fn func(id string, l Lease) error) error {
	_, err := w.repo.txn(func() (string, error) {
		var ids []string
		for _, id := range w.repo.list("running") {
			if _, busy := w.running[id]; busy {
				continue
			}
			l, err := w.repo.lease(id)
			if err != nil || l.Worker != w.cfg.Name {
				continue
			}
			if err := fn(id, l); err != nil {
				return "", err
			}
			ids = append(ids, id)
		}
		if len(ids) == 0 {
			return "", nil
		}
		return fmt.Sprintf("%s %s (%s)", verb, strings.Join(ids, " "), w.cfg.Name), nil
	})
	return err
}

// recover runs at startup: tasks still leased to this name were cut off by a crash. Expiring the lease
// (rather than requeueing) keeps the attempt count, so a task that crashes its machine is given up on.
func (w *Worker) recover() error {
	return w.ownLeases("expire after restart", func(id string, l Lease) error {
		l.Until = time.Now().Add(-time.Second)
		return w.repo.write("running/"+id+".lease", l.Format())
	})
}

// release runs on graceful shutdown: the tasks did nothing wrong, so they go back in the queue.
func (w *Worker) release() error {
	return w.ownLeases("release", func(id string, _ Lease) error {
		if err := w.repo.move("running/"+id+".md", "queue/"+id+".md"); err != nil {
			return err
		}
		return w.repo.remove("running/" + id + ".lease")
	})
}

func (w *Worker) shutdown() error {
	for _, cancel := range w.running {
		cancel()
	}
	for len(w.running) > 0 {
		r := <-w.results
		delete(w.running, r.id)
	}
	w.flush()
	if w.watchOnly {
		return nil
	}
	if err := w.repo.unbeat(w.cfg.Name); err != nil {
		log.Printf("heartbeat: %v", err)
	}
	return w.release()
}

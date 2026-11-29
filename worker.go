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
	cfg     Config
	repo    *Repo
	poll    time.Duration
	running map[string]context.CancelFunc
	results chan result
	pending []result        // finished but not yet reported (push failed)
	trust   map[string]bool // task blobs already verified as signed
	noted   map[string]bool // tasks we've already logged a skip reason for
}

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
		cfg.Poll = "20s"
	}
	poll, err := time.ParseDuration(cfg.Poll)
	if err != nil {
		return nil, fmt.Errorf("bad poll %q: %w", cfg.Poll, err)
	}
	if len(cfg.Harness) == 0 {
		return nil, errors.New("config has no harness entries; nothing could run")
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
		cfg:     cfg,
		repo:    repo,
		poll:    poll,
		running: map[string]context.CancelFunc{},
		results: make(chan result, cfg.Slots),
		trust:   map[string]bool{},
		noted:   map[string]bool{},
	}, nil
}

func (w *Worker) Run(ctx context.Context) error {
	if w.cfg.TrustedSigners == "" {
		log.Printf("warning: no trusted_signers set, so this worker runs every task anyone with push access adds")
	}
	if err := w.recover(); err != nil {
		return err
	}
	for {
		if err := w.Tick(); err != nil {
			log.Print(err)
		}
		select {
		case <-ctx.Done():
			return w.shutdown()
		case r := <-w.results:
			w.finish(r)
		case <-time.After(w.poll):
		}
	}
}

// Tick is one pass: report finished work, stop tasks that were cancelled or taken over, claim more.
func (w *Worker) Tick() error {
	w.flush()
	if err := w.repo.sync(); err != nil {
		return err
	}
	for id, cancel := range w.running {
		if l, err := w.repo.lease(id); err != nil || l.Worker != w.cfg.Name {
			cancel()
		}
	}
	for len(w.running) < w.cfg.Slots {
		t, err := w.claimNext()
		if err != nil || t == nil {
			return err
		}
		log.Printf("claimed %s", t.ID)
		w.start(*t)
	}
	return nil
}

func (w *Worker) claimNext() (*Task, error) {
	var got *Task
	_, err := w.repo.txn(func() (string, error) {
		got = nil
		now := time.Now()
		for _, c := range w.candidates(now) {
			src := c.dir + "/" + c.t.ID + ".md"
			if !w.trusted(src) {
				w.note(c.t.ID, "not signed by a trusted signer, skipping")
				continue
			}
			if c.dir == "queue" {
				if err := w.repo.move(src, "running/"+c.t.ID+".md"); err != nil {
					return "", err
				}
			}
			lease := Lease{Worker: w.cfg.Name, Until: now.Add(c.t.Timeout + leaseGrace)}
			if err := w.repo.write("running/"+c.t.ID+".lease", lease.Format()); err != nil {
				return "", err
			}
			got = &c.t
			return fmt.Sprintf("claim %s (%s)", c.t.ID, w.cfg.Name), nil
		}
		return "", nil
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

func (w *Worker) start(t Task) {
	ctx, cancel := context.WithTimeout(context.Background(), t.Timeout)
	w.running[t.ID] = cancel
	go func() {
		defer cancel()
		w.results <- w.execute(ctx, t)
	}()
}

func (w *Worker) execute(ctx context.Context, t Task) result {
	dir := filepath.Join(w.cfg.WorkDir, t.ID)
	logPath := filepath.Join(dir, "log.txt")
	err := w.runTask(ctx, t, dir, logPath)
	r := result{id: t.ID, ok: err == nil, log: tail(logPath, 200, 64<<10)}
	if err != nil {
		r.log += "\ncluster: " + err.Error() + "\n"
	}
	return r
}

func (w *Worker) runTask(ctx context.Context, t Task, dir, logPath string) error {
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
	cmd.Env = append(os.Environ(), "CLUSTER_TASK_ID="+t.ID, "CLUSTER_PROMPT_FILE="+promptFile, "CLUSTER_WORKER="+w.cfg.Name)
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

// recover hands back tasks this worker name still holds from an earlier run (crash or shutdown).
func (w *Worker) recover() error {
	_, err := w.repo.txn(func() (string, error) {
		var ids []string
		for _, id := range w.repo.list("running") {
			if _, busy := w.running[id]; busy {
				continue
			}
			if l, err := w.repo.lease(id); err != nil || l.Worker != w.cfg.Name {
				continue
			}
			if err := w.repo.move("running/"+id+".md", "queue/"+id+".md"); err != nil {
				return "", err
			}
			if err := w.repo.remove("running/" + id + ".lease"); err != nil {
				return "", err
			}
			ids = append(ids, id)
		}
		if len(ids) == 0 {
			return "", nil
		}
		return fmt.Sprintf("requeue %s (%s restarted)", strings.Join(ids, " "), w.cfg.Name), nil
	})
	return err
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
	return w.recover()
}

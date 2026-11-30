package main

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A task's directory is its state. cluster owns these dirs; everything else in the repo is left alone.
var stateDirs = []string{"queue", "running", "done", "failed", "cancelled"}

// Task IDs come from filenames anyone with push access picks, and become local paths and branch names.
var validID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// Repo is a local clone of the coordination repo.
type Repo struct {
	Dir    string
	Branch string
	notify string // doorbell URL from `git config cluster.notify`; local, so pushers can't redirect it
}

func git(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0") // fail, don't hang, on missing credentials
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	s := strings.TrimRight(string(out), "\r\n")
	if err != nil {
		return s, fmt.Errorf("git %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return s, nil
}

func (r *Repo) git(args ...string) (string, error) { return git(r.Dir, args...) }

func openRepo(dir string) (*Repo, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	branch, err := git(abs, "symbolic-ref", "--short", "HEAD")
	if err != nil {
		return nil, fmt.Errorf("%s is not a git clone on a branch: %w", abs, err)
	}
	notify, _ := git(abs, "config", "--get", "cluster.notify") // unset is fine
	return &Repo{Dir: abs, Branch: branch, notify: notify}, nil
}

func (r *Repo) remote() string { return "origin/" + r.Branch }

// remoteHead is the cheap change check: one round trip, no objects transferred.
func (r *Repo) remoteHead() (string, error) {
	out, err := r.git("ls-remote", "origin", "refs/heads/"+r.Branch)
	sha, _, _ := strings.Cut(out, "\t")
	return sha, err
}

// beat force-pushes a worker's status to refs/workers/<name>: off the main branch, so no history or races.
func (r *Repo) beat(name, status string) error {
	tree, err := r.git("mktree") // empty stdin: the empty tree
	if err != nil {
		return err
	}
	sha, err := r.git("commit-tree", tree, "-m", status)
	if err != nil {
		return err
	}
	_, err = r.git("push", "-q", "-f", "origin", sha+":refs/workers/"+name)
	return err
}

func (r *Repo) unbeat(name string) error {
	_, err := r.git("push", "-q", "origin", ":refs/workers/"+name)
	return err
}

// workers returns the status each live worker last pushed.
func (r *Repo) workers() ([]map[string]string, error) {
	if _, err := r.git("fetch", "-q", "--prune", "origin", "+refs/workers/*:refs/workers/*"); err != nil {
		return nil, err
	}
	out, err := r.git("for-each-ref", "refs/workers", "--format=%(contents)%00")
	if err != nil {
		return nil, err
	}
	var ws []map[string]string
	for _, c := range strings.Split(out, "\x00") {
		if f := parseFields(c); f["worker"] != "" {
			ws = append(ws, f)
		}
	}
	return ws, nil
}

func (r *Repo) hasRemote() bool {
	_, err := r.git("rev-parse", "--verify", "-q", r.remote())
	return err == nil
}

// sync makes the clone match origin exactly. Run ensureSafe once first so this never eats someone's work.
func (r *Repo) sync() error {
	if _, err := r.git("fetch", "-q", "origin"); err != nil {
		return err
	}
	if r.hasRemote() {
		if _, err := r.git("reset", "-q", "--hard", r.remote()); err != nil {
			return err
		}
	}
	_, err := r.git(append([]string{"clean", "-fdq", "--"}, stateDirs...)...)
	return err
}

// ensureSafe refuses to run where sync would destroy work: uncommitted or unpushed changes.
// Workers (strict=false) may discard their own leftovers in the state dirs, e.g. after a crash.
func (r *Repo) ensureSafe(strict bool) error {
	if _, err := r.git("fetch", "-q", "origin"); err != nil {
		return err
	}
	st, err := r.git("status", "--porcelain", "--untracked-files=all")
	if err != nil {
		return err
	}
	var paths []string
	for _, line := range lines(st) {
		p := line[3:]
		if strings.HasPrefix(line, "??") && !inStateDir(p) {
			continue // reset and clean never touch these
		}
		paths = append(paths, p)
	}
	if _, err := r.git("rev-parse", "--verify", "-q", "HEAD"); err == nil && r.hasRemote() { // no HEAD: cloned while empty
		ahead, err := r.git("log", "--format=", "--name-only", r.remote()+"..HEAD")
		if err != nil {
			return err
		}
		paths = append(paths, lines(ahead)...)
	}
	for _, p := range paths {
		if strict || !inStateDir(p) {
			return fmt.Errorf("%s has local changes (%s); commit and push or stash them first, cluster resets this clone to origin", r.Dir, p)
		}
	}
	return nil
}

// txn is the only way state changes: sync to origin, apply, commit, push. A rejected push means another
// writer got there first (git's compare-and-swap), so resync and let apply decide again on the new state.
// apply returns the commit message, or "" when there is nothing to do.
func (r *Repo) txn(apply func() (string, error)) (bool, error) {
	var pushErr error
	for range 8 {
		if err := r.sync(); err != nil {
			return false, err
		}
		msg, err := apply()
		if err == nil && msg != "" {
			_, err = r.git("commit", "-q", "-m", msg)
		}
		if err != nil || msg == "" {
			if err != nil {
				_ = r.sync() // drop half-applied changes
			}
			return false, err
		}
		if _, pushErr = r.git("push", "-q", "origin", "HEAD:"+r.Branch); pushErr == nil {
			ring(r.notify)
			return true, nil
		}
		time.Sleep(rand.N(500 * time.Millisecond))
	}
	_ = r.sync()
	return false, fmt.Errorf("gave up after repeated push failures: %w", pushErr)
}

func (r *Repo) abs(p string) string { return filepath.Join(r.Dir, filepath.FromSlash(p)) }

func (r *Repo) exists(p string) bool {
	_, err := os.Stat(r.abs(p))
	return err == nil
}

func (r *Repo) read(p string) ([]byte, error) { return os.ReadFile(r.abs(p)) }

func (r *Repo) write(p string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(r.abs(p)), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(r.abs(p), data, 0o644); err != nil {
		return err
	}
	_, err := r.git("add", "--", p)
	return err
}

func (r *Repo) move(from, to string) error {
	if err := os.MkdirAll(filepath.Dir(r.abs(to)), 0o755); err != nil {
		return err
	}
	_, err := r.git("mv", "--", from, to)
	return err
}

func (r *Repo) remove(p string) error {
	_, err := r.git("rm", "-q", "--", p)
	return err
}

// list returns the task IDs in a state dir, in filename order (IDs start with a zero-padded number).
func (r *Repo) list(dir string) []string {
	entries, _ := os.ReadDir(r.abs(dir))
	var ids []string
	for _, e := range entries {
		if id, ok := strings.CutSuffix(e.Name(), ".md"); ok && !e.IsDir() && validID.MatchString(id) {
			ids = append(ids, id)
		}
	}
	return ids
}

// find returns the state dir holding a task, or "".
func (r *Repo) find(id string) string {
	for _, d := range stateDirs {
		if r.exists(d + "/" + id + ".md") {
			return d
		}
	}
	return ""
}

func (r *Repo) lease(id string) (Lease, error) {
	data, err := r.read("running/" + id + ".lease")
	if err != nil {
		return Lease{}, err
	}
	return parseLease(data)
}

// lastChanged maps each file under dirs to when a commit last touched it, looking at most limit commits back (0: all).
func (r *Repo) lastChanged(limit int, dirs ...string) (map[string]time.Time, error) {
	args := []string{"log", "--format=%x00%ct", "--name-only"}
	if limit > 0 {
		args = append(args, "-n", strconv.Itoa(limit))
	}
	out, err := r.git(append(append(args, "HEAD", "--"), dirs...)...)
	if err != nil {
		return nil, err
	}
	changed := map[string]time.Time{}
	var at time.Time
	for _, l := range lines(out) {
		if ts, ok := strings.CutPrefix(l, "\x00"); ok {
			n, _ := strconv.ParseInt(ts, 10, 64)
			at = time.Unix(n, 0)
		} else if _, seen := changed[l]; !seen { // log runs newest first
			changed[l] = at
		}
	}
	return changed, nil
}

func lines(s string) []string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if l = strings.TrimRight(l, "\r"); l != "" {
			out = append(out, l)
		}
	}
	return out
}

func inStateDir(p string) bool {
	top, _, _ := strings.Cut(strings.Trim(p, `"`), "/")
	return slices.Contains(stateDirs, top)
}

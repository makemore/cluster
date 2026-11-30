// Command cluster runs agent tasks on a pool of machines, coordinated through a plain git repo.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"
)

const usage = `cluster: run agent tasks on a pool of machines, coordinated through a git repo.

Run inside a clone of your coordination repo:

  cluster add [flags] <prompt | ->   queue a task (- reads the prompt from stdin)
      -harness name     harness to run (default claude)
      -repo url         repo the agent works in; results are pushed to branch cluster/<id>
      -base branch      branch to start from (default: the repo's default branch)
      -requires a,b     worker labels needed (e.g. gpu, windows)
      -needs id,id      tasks that must be done first
      -timeout 1h       kill the agent after this long
  cluster ls                          list tasks by state
  cluster cancel <id>                 cancel a queued or running task
  cluster workers                     list workers and what they're running
  cluster archive [-older 168h]       remove old finished tasks from the tree (history keeps them)
  cluster work [-config path]         run a worker (use a clone dedicated to it)
  cluster relay [-addr :8080]         run a doorbell server (see README: Faster than polling)

  cluster app [-config path]          worker + dashboard + tray icon (config needs "dir")
  cluster install [-config path]      start cluster app at login, in the background
  cluster uninstall                   undo install
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "add":
		err = cmdAdd(os.Args[2:])
	case "ls":
		err = cmdLs()
	case "cancel":
		err = cmdCancel(os.Args[2:])
	case "workers":
		err = cmdWorkers()
	case "archive":
		err = cmdArchive(os.Args[2:])
	case "relay":
		err = cmdRelay(os.Args[2:])
	case "work":
		err = cmdWork(os.Args[2:])
	case "app":
		err = cmdApp(os.Args[2:])
	case "install":
		err = cmdInstall(os.Args[2:])
	case "uninstall":
		err = cmdUninstall()
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "cluster:", err)
		os.Exit(1)
	}
}

func humanRepo() (*Repo, error) {
	r, err := openRepo(".")
	if err != nil {
		return nil, err
	}
	return r, r.ensureSafe(true)
}

func cmdAdd(args []string) error {
	fs := flag.NewFlagSet("add", flag.ContinueOnError)
	harness := fs.String("harness", "claude", "")
	repoURL := fs.String("repo", "", "")
	base := fs.String("base", "", "")
	requires := fs.String("requires", "", "")
	needs := fs.String("needs", "", "")
	timeout := fs.Duration("timeout", time.Hour, "")
	if err := fs.Parse(args); err != nil {
		return err
	}
	prompt := strings.Join(fs.Args(), " ")
	if prompt == "-" {
		b, err := io.ReadAll(os.Stdin)
		if err != nil {
			return err
		}
		prompt = string(b)
	}
	if strings.TrimSpace(prompt) == "" {
		return fmt.Errorf("a prompt is required")
	}
	r, err := humanRepo()
	if err != nil {
		return err
	}
	id, err := addTask(r, Task{Harness: *harness, Repo: *repoURL, Base: *base,
		Requires: parseList(*requires), Needs: parseList(*needs), Timeout: *timeout, Prompt: strings.TrimSpace(prompt)})
	if err != nil {
		return err
	}
	fmt.Println(id)
	return nil
}

func addTask(r *Repo, t Task) (string, error) {
	if t.Timeout <= 0 {
		return "", fmt.Errorf("timeout must be positive")
	}
	_, err := r.txn(func() (string, error) {
		for _, n := range t.Needs {
			if r.find(n) == "" {
				return "", fmt.Errorf("needs %s: no such task", n)
			}
		}
		t.ID = nextID(r, t.Prompt)
		return "add " + t.ID, r.write("queue/"+t.ID+".md", t.Format())
	})
	return t.ID, err
}

func nextID(r *Repo, prompt string) string {
	highest := 0
	for _, d := range stateDirs {
		for _, id := range r.list(d) {
			n, _ := strconv.Atoi(strings.SplitN(id, "-", 2)[0])
			highest = max(highest, n)
		}
	}
	return fmt.Sprintf("%04d-%s", highest+1, slug(prompt))
}

func slug(s string) string {
	words := strings.FieldsFunc(strings.ToLower(s), func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9')
	})
	if len(words) > 5 {
		words = words[:5]
	}
	s = strings.Join(words, "-")
	if len(s) > 40 {
		s = strings.TrimRight(s[:40], "-")
	}
	if s == "" {
		s = "task"
	}
	return s
}

func cmdLs() error {
	r, err := humanRepo()
	if err != nil {
		return err
	}
	if err := r.sync(); err != nil {
		return err
	}
	for _, d := range stateDirs {
		for _, id := range r.list(d) {
			line := fmt.Sprintf("%-9s %s", d, id)
			if d == "running" {
				if l, err := r.lease(id); err == nil {
					line += fmt.Sprintf("  (%s, attempt %d, lease until %s)", l.Worker, l.Attempt, l.Until.Local().Format("Jan 2 15:04"))
				}
			}
			fmt.Println(line)
		}
	}
	return nil
}

func cmdCancel(args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: cluster cancel <id>")
	}
	r, err := humanRepo()
	if err != nil {
		return err
	}
	return cancelTask(r, args[0])
}

func cancelTask(r *Repo, id string) error {
	if !validID.MatchString(id) {
		return fmt.Errorf("bad task id %q", id)
	}
	ok, err := r.txn(func() (string, error) {
		d := r.find(id)
		if d != "queue" && d != "running" {
			return "", nil
		}
		if err := r.move(d+"/"+id+".md", "cancelled/"+id+".md"); err != nil {
			return "", err
		}
		if lease := "running/" + id + ".lease"; r.exists(lease) {
			if err := r.remove(lease); err != nil {
				return "", err
			}
		}
		return "cancel " + id, nil
	})
	if err == nil && !ok {
		return fmt.Errorf("%s is not queued or running", id)
	}
	return err
}

func cmdWork(args []string) error {
	fs := flag.NewFlagSet("work", flag.ContinueOnError)
	path := fs.String("config", defaultConfigPath(), "worker config file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := loadConfig(*path)
	if err != nil {
		return err
	}
	if len(cfg.Harness) == 0 {
		return fmt.Errorf("%s has no harness entries; nothing could run", *path)
	}
	r, err := openRepo(cmp.Or(cfg.Dir, "."))
	if err != nil {
		return err
	}
	w, err := newWorker(r, cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Fprintf(os.Stderr, "cluster: worker %s, labels %v, %d slot(s), polling every %s\n", w.cfg.Name, w.cfg.Labels, w.cfg.Slots, w.poll)
	return w.Run(ctx)
}

func defaultConfigPath() string {
	dir, err := os.UserConfigDir()
	if err != nil {
		return "worker.json"
	}
	return filepath.Join(dir, "cluster", "worker.json")
}

func loadConfig(path string) (Config, error) {
	var cfg Config
	f, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields() // a typo'd key like "trusted_signer" must not silently disable trust
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("%s: %w", path, err)
	}
	return cfg, nil
}

func cmdWorkers() error {
	r, err := openRepo(".")
	if err != nil {
		return err
	}
	ws, err := r.workers()
	if err != nil {
		return err
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "WORKER\tSEEN\tSLOTS\tRUNNING\tLABELS")
	for _, w := range ws {
		seen := "?"
		if at, err := time.Parse(time.RFC3339, w["at"]); err == nil {
			seen = time.Since(at).Round(time.Second).String() + " ago"
			if time.Since(at) > 3*heartbeatEvery {
				seen += " (silent)"
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", w["worker"], seen, w["slots"], w["running"], w["labels"])
	}
	return tw.Flush()
}

func cmdArchive(args []string) error {
	fs := flag.NewFlagSet("archive", flag.ContinueOnError)
	older := fs.Duration("older", 7*24*time.Hour, "archive tasks finished longer ago than this")
	if err := fs.Parse(args); err != nil {
		return err
	}
	r, err := humanRepo()
	if err != nil {
		return err
	}
	n, err := archiveTasks(r, *older, time.Now())
	if err == nil {
		fmt.Printf("archived %d tasks\n", n)
	}
	return err
}

// archiveTasks removes finished tasks older than age from the tree, keeping any a pending task needs.
func archiveTasks(r *Repo, age time.Duration, now time.Time) (int, error) {
	finished := []string{"done", "failed", "cancelled"}
	n := 0
	_, err := r.txn(func() (string, error) {
		n = 0
		changed, err := r.lastChanged(0, finished...)
		if err != nil {
			return "", err
		}
		needed := map[string]bool{}
		for _, d := range []string{"queue", "running"} {
			for _, id := range r.list(d) {
				if data, err := r.read(d + "/" + id + ".md"); err == nil {
					if t, err := parseTask(id, data); err == nil {
						for _, need := range t.Needs {
							needed[need] = true
						}
					}
				}
			}
		}
		for _, d := range finished {
			for _, id := range r.list(d) {
				at, ok := changed[d+"/"+id+".md"]
				if !ok || needed[id] || now.Sub(at) < age {
					continue
				}
				for _, p := range []string{d + "/" + id + ".md", d + "/" + id + ".log"} {
					if r.exists(p) {
						if err := r.remove(p); err != nil {
							return "", err
						}
					}
				}
				n++
			}
		}
		if n == 0 {
			return "", nil
		}
		return fmt.Sprintf("archive %d finished tasks", n), nil
	})
	return n, err
}

func cmdRelay(args []string) error {
	fs := flag.NewFlagSet("relay", flag.ContinueOnError)
	addr := fs.String("addr", ":8080", "listen address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "cluster: relay listening on %s\n", *addr)
	srv := &http.Server{Addr: *addr, Handler: &relay{}, ReadHeaderTimeout: 10 * time.Second}
	return srv.ListenAndServe()
}

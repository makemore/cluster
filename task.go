package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Task is one file in the coordination repo: frontmatter for routing, body for the prompt.
type Task struct {
	ID       string
	Harness  string
	Repo     string
	Base     string
	Requires []string
	Needs    []string
	Timeout  time.Duration
	Prompt   string
}

// Lease records who is running a task and until when; past Until, anyone may take it over.
// Attempt counts claims, so a task that keeps killing its workers is eventually given up on.
type Lease struct {
	Worker  string
	Until   time.Time
	Attempt int
}

// leaseGrace is how long past a task's timeout a dead worker's lease is honoured.
const leaseGrace = 5 * time.Minute

// maxAttempts is how many workers may vanish mid-task before the task is failed.
const maxAttempts = 3

func parseFields(s string) map[string]string {
	m := map[string]string{}
	for _, line := range strings.Split(s, "\n") {
		if k, v, ok := strings.Cut(line, ":"); ok {
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return m
}

// parseList accepts "[a, b]" or "a, b" or "a".
func parseList(v string) []string {
	v = strings.TrimSuffix(strings.TrimPrefix(v, "["), "]")
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func parseTask(id string, data []byte) (Task, error) {
	s := strings.ReplaceAll(string(data), "\r\n", "\n")
	rest, ok := strings.CutPrefix(s, "---\n")
	if !ok {
		return Task{}, fmt.Errorf("%s: must start with --- frontmatter", id)
	}
	head, body, ok := strings.Cut(rest, "\n---\n")
	if !ok {
		if head, ok = strings.CutSuffix(rest, "\n---"); !ok {
			return Task{}, fmt.Errorf("%s: frontmatter is not closed with ---", id)
		}
	}
	f := parseFields(head)
	t := Task{
		ID:       id,
		Harness:  f["harness"],
		Repo:     f["repo"],
		Base:     f["base"],
		Requires: parseList(f["requires"]),
		Needs:    parseList(f["needs"]),
		Timeout:  time.Hour,
		Prompt:   strings.TrimSpace(body),
	}
	if t.Harness == "" {
		return Task{}, fmt.Errorf("%s: harness is required", id)
	}
	if v := f["timeout"]; v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return Task{}, fmt.Errorf("%s: bad timeout %q", id, v)
		}
		t.Timeout = d
	}
	return t, nil
}

func (t Task) Format() []byte {
	var b strings.Builder
	b.WriteString("---\n")
	fmt.Fprintf(&b, "harness: %s\n", t.Harness)
	if t.Repo != "" {
		fmt.Fprintf(&b, "repo: %s\n", t.Repo)
	}
	if t.Base != "" {
		fmt.Fprintf(&b, "base: %s\n", t.Base)
	}
	if len(t.Requires) > 0 {
		fmt.Fprintf(&b, "requires: [%s]\n", strings.Join(t.Requires, ", "))
	}
	if len(t.Needs) > 0 {
		fmt.Fprintf(&b, "needs: [%s]\n", strings.Join(t.Needs, ", "))
	}
	fmt.Fprintf(&b, "timeout: %s\n", t.Timeout)
	fmt.Fprintf(&b, "---\n%s\n", t.Prompt)
	return []byte(b.String())
}

func parseLease(data []byte) (Lease, error) {
	f := parseFields(strings.ReplaceAll(string(data), "\r\n", "\n"))
	until, err := time.Parse(time.RFC3339, f["until"])
	if err != nil || f["worker"] == "" {
		return Lease{}, fmt.Errorf("bad lease")
	}
	attempt, err := strconv.Atoi(f["attempt"])
	if err != nil || attempt < 1 {
		attempt = 1
	}
	return Lease{Worker: f["worker"], Until: until, Attempt: attempt}, nil
}

func (l Lease) Format() []byte {
	return []byte(fmt.Sprintf("worker: %s\nuntil: %s\nattempt: %d\n", l.Worker, l.Until.UTC().Format(time.RFC3339), max(l.Attempt, 1)))
}

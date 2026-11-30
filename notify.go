package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// The doorbell. A ring carries no information: it only means "origin changed, check now". Git stays the
// single source of truth, so a lost ring costs a poll interval and a fake one costs an ls-remote.
// The protocol is ntfy's (POST /<topic> to ring, GET /<topic>/json to listen), so ntfy.sh, a self-hosted
// ntfy, or `cluster relay` all work.

func ring(url string) {
	if url == "" {
		return
	}
	c := http.Client{Timeout: 3 * time.Second}
	if resp, err := c.Post(url, "text/plain", strings.NewReader("poke")); err == nil {
		resp.Body.Close()
	}
}

// listen sends on poke whenever the topic rings, reconnecting until ctx ends.
func listen(ctx context.Context, url string, poke chan<- struct{}) {
	for ctx.Err() == nil {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(url, "/")+"/json", nil)
		if err != nil {
			return
		}
		if resp, err := http.DefaultClient.Do(req); err == nil {
			sc := bufio.NewScanner(resp.Body)
			for sc.Scan() {
				if strings.Contains(sc.Text(), `"event":"message"`) {
					select {
					case poke <- struct{}{}:
					default: // a ring is already waiting; they coalesce
					}
				}
			}
			resp.Body.Close()
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

// relay is a minimal ntfy-compatible doorbell server. Topics are unguessable names, not accounts.
type relay struct {
	mu   sync.Mutex
	subs map[string]map[chan struct{}]bool
}

func (rl *relay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := strings.Trim(r.URL.Path, "/")
	topic := strings.TrimSuffix(p, "/json")
	if !validID.MatchString(topic) {
		http.Error(w, "POST /<topic> to ring, GET /<topic>/json to listen", http.StatusNotFound)
		return
	}
	switch {
	case r.Method == http.MethodGet && p != topic:
		rl.stream(w, r, topic)
	case (r.Method == http.MethodPost || r.Method == http.MethodPut) && p == topic:
		io.Copy(io.Discard, io.LimitReader(r.Body, 4096))
		rl.mu.Lock()
		for ch := range rl.subs[topic] {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
		rl.mu.Unlock()
	default:
		http.Error(w, "POST /<topic> to ring, GET /<topic>/json to listen", http.StatusMethodNotAllowed)
	}
}

func (rl *relay) stream(w http.ResponseWriter, r *http.Request, topic string) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	ch := make(chan struct{}, 1)
	rl.mu.Lock()
	if rl.subs == nil {
		rl.subs = map[string]map[chan struct{}]bool{}
	}
	if rl.subs[topic] == nil {
		rl.subs[topic] = map[chan struct{}]bool{}
	}
	rl.subs[topic][ch] = true
	rl.mu.Unlock()
	defer func() {
		rl.mu.Lock()
		delete(rl.subs[topic], ch)
		if len(rl.subs[topic]) == 0 {
			delete(rl.subs, topic)
		}
		rl.mu.Unlock()
	}()
	w.Header().Set("Content-Type", "application/x-ndjson")
	send := func(event string) bool {
		_, err := fmt.Fprintf(w, `{"event":"%s","topic":"%s"}`+"\n", event, topic)
		fl.Flush()
		return err == nil
	}
	if !send("open") {
		return
	}
	keepalive := time.NewTicker(30 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ch:
			if !send("message") {
				return
			}
		case <-keepalive.C:
			if !send("keepalive") {
				return
			}
		}
	}
}

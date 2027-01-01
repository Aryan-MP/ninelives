// Package fakeworld is a small outside service with three ways of taking a write,
// and faults that can be switched on. It counts what really happened, so the runner
// doesn't mark its own homework.
package fakeworld

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Effect is one thing that really happened.
type Effect struct {
	ID      int       `json:"id"`
	Path    string    `json:"path"`
	Body    string    `json:"body"`
	Visible time.Time `json:"-"`
}

// Fault changes how POSTs whose body contains Match are treated, Times times.
type Fault struct {
	Match string
	Mode  Mode
	Delay time.Duration
	Times int
}

type Mode string

const (
	LostReply    Mode = "lost-reply"    // it happens, the reply never arrives
	ErrorBefore  Mode = "500-before"    // 500, nothing happened
	ErrorAfter   Mode = "500-after"     // 500, but it happened
	Late         Mode = "late"          // the connection breaks now, it happens after Delay
	Lag          Mode = "lag"           // it happens, the reply is lost, searches show it after Delay
	Twice        Mode = "twice"         // the network delivers the request twice
	Busy         Mode = "429"           // 429, nothing happened
	ExistsOnNext Mode = "409-on-resend" // it happens, the reply is lost, a resend gets 409 "already exists"
	Slow         Mode = "slow"          // it happens after Delay, then the reply is sent
)

type keyed struct {
	body   string
	effect *Effect // nil while in progress
}

type World struct {
	mu      sync.Mutex
	effects []*Effect
	keys    map[string]*keyed
	faults  []*Fault
	exists  []string      // matches that now answer 409
	Latency time.Duration // added before every write
}

func New() *World { return &World{keys: map[string]*keyed{}} }

func (w *World) Break(f Fault) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if f.Times == 0 {
		f.Times = 1
	}
	w.faults = append(w.faults, &f)
}

// Count says how often something with this text in it really happened.
func (w *World) Count(text string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, e := range w.effects {
		if strings.Contains(e.Body, text) {
			n++
		}
	}
	return n
}

func (w *World) fault(body string) Fault {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, m := range w.exists {
		if strings.Contains(body, m) {
			return Fault{Mode: "exists"}
		}
	}
	for _, f := range w.faults {
		if f.Times > 0 && strings.Contains(body, f.Match) {
			f.Times--
			if f.Mode == ExistsOnNext {
				w.exists = append(w.exists, f.Match)
			}
			return *f
		}
	}
	return Fault{}
}

// commit makes the effect real, or finds the one an earlier request with this key made.
func (w *World) commit(path, body, key string, lag time.Duration) *Effect {
	w.mu.Lock()
	defer w.mu.Unlock()
	if key != "" && w.keys[key] != nil && w.keys[key].effect != nil {
		return w.keys[key].effect
	}
	e := &Effect{ID: len(w.effects) + 1, Path: path, Body: body, Visible: time.Now().Add(lag)}
	w.effects = append(w.effects, e)
	if key != "" {
		w.keys[key] = &keyed{body: body, effect: e}
	}
	return e
}

func (w *World) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, p := range []string{"/pulls", "/comments", "/emails"} {
		mux.HandleFunc("POST "+p, w.write)
	}
	mux.HandleFunc("GET /comments", w.search)
	mux.HandleFunc("GET /ledger", func(rw http.ResponseWriter, _ *http.Request) {
		w.mu.Lock()
		defer w.mu.Unlock()
		reply(rw, 200, w.effects)
	})
	return mux
}

func (w *World) write(rw http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return // the request never arrived whole
	}
	time.Sleep(w.Latency)
	path, body, key := r.URL.Path, string(raw), ""
	if path == "/pulls" {
		key = r.Header.Get("Idempotency-Key")
	}
	f := w.fault(body)

	if f.Mode == "exists" {
		reply(rw, 409, map[string]string{"error": "already exists"})
		return
	}
	if f.Mode == ErrorBefore {
		reply(rw, 500, map[string]string{"error": "broken"})
		return
	}
	if f.Mode == Busy {
		reply(rw, 429, map[string]string{"error": "slow down"})
		return
	}
	if key != "" {
		w.mu.Lock()
		old := w.keys[key]
		if old == nil {
			w.keys[key] = &keyed{body: body}
		}
		w.mu.Unlock()
		switch {
		case old == nil:
		case old.body != body:
			reply(rw, 422, map[string]string{"error": "this key was used for a different request"})
			return
		case old.effect == nil:
			reply(rw, 409, map[string]string{"error": "in_progress"})
			return
		default:
			reply(rw, 200, old.effect)
			return
		}
	}

	switch f.Mode {
	case Late:
		go func() { time.Sleep(f.Delay); w.commit(path, body, key, 0) }()
		hangUp(rw)
	case LostReply, ExistsOnNext:
		w.commit(path, body, key, 0)
		hangUp(rw)
	case Lag:
		w.commit(path, body, key, f.Delay)
		hangUp(rw)
	case ErrorAfter:
		w.commit(path, body, key, 0)
		reply(rw, 500, map[string]string{"error": "broken"})
	case Twice:
		w.commit(path, body, key, 0)
		reply(rw, 201, w.commit(path, body, key, 0))
	default:
		if f.Mode == Slow {
			time.Sleep(f.Delay)
		}
		reply(rw, 201, w.commit(path, body, key, 0))
	}
}

func (w *World) search(rw http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("q")
	hits := []*Effect{}
	w.mu.Lock()
	for _, e := range w.effects {
		var b struct{ Body string }
		_ = json.Unmarshal([]byte(e.Body), &b)
		if e.Path == "/comments" && strings.Contains(b.Body, q) && time.Now().After(e.Visible) {
			hits = append(hits, e)
		}
	}
	w.mu.Unlock()
	reply(rw, 200, hits)
}

func reply(rw http.ResponseWriter, code int, v any) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(code)
	if err := json.NewEncoder(rw).Encode(v); err != nil {
		fmt.Println("fakeworld: reply:", err)
	}
}

// hangUp closes the connection without an answer.
func hangUp(http.ResponseWriter) { panic(http.ErrAbortHandler) }

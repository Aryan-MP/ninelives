// Package api is the HTTP front of the runner. It has no login, so it only answers
// on this machine.
package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"strconv"

	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/workspace"
)

// Submission is the body of POST /jobs.
type Submission struct {
	Queue string     `json:"queue,omitempty"`
	Task  string     `json:"task"`
	Spec  store.Spec `json:"spec"`
	Lives int        `json:"lives,omitempty"`
}

// Settlement is a person's answer about a job in state unknown.
type Settlement struct {
	Happened *bool  `json:"happened"`
	Note     string `json:"note,omitempty"`
}

type server struct {
	store *store.Store
	log   *slog.Logger
}

func Handler(s *store.Store, log *slog.Logger) http.Handler {
	a := &server{s, log}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", a.submit)
	mux.HandleFunc("GET /jobs/{id}", a.job(func(r *http.Request, id int64) (any, error) { return s.Get(r.Context(), id) }))
	mux.HandleFunc("GET /jobs/{id}/steps", a.job(func(r *http.Request, id int64) (any, error) {
		if _, err := s.Get(r.Context(), id); err != nil {
			return nil, err
		}
		return s.Steps(r.Context(), id)
	}))
	mux.HandleFunc("GET /jobs/{id}/files", a.job(func(r *http.Request, id int64) (any, error) {
		if _, err := s.Get(r.Context(), id); err != nil {
			return nil, err
		}
		blob, err := s.Checkpoint(r.Context(), id)
		if err != nil {
			return nil, err
		}
		return workspace.Files(blob)
	}))
	mux.HandleFunc("POST /jobs/{id}/settle", a.job(func(r *http.Request, id int64) (any, error) {
		var in Settlement
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Happened == nil {
			return nil, errBad
		}
		if err := s.Settle(r.Context(), id, *in.Happened, in.Note); err != nil {
			return nil, err
		}
		return s.Get(r.Context(), id)
	}))
	return local(mux)
}

var errBad = errors.New("bad request")

// local keeps web pages out. A page in the user's browser can reach a local port: by
// pointing its own name at 127.0.0.1 (the Host check), or by posting a form (the
// content type check).
func local(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if host != "127.0.0.1" && host != "localhost" && host != "::1" && host != "[::1]" {
			send(w, http.StatusForbidden, map[string]string{"error": "only local requests"})
			return
		}
		if r.Method == http.MethodPost {
			if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
				send(w, http.StatusUnsupportedMediaType, map[string]string{"error": "send application/json"})
				return
			}
		}
		r.Body = http.MaxBytesReader(w, r.Body, 8<<20)
		next.ServeHTTP(w, r)
	})
}

func (a *server) submit(w http.ResponseWriter, r *http.Request) {
	var in Submission
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Task == "" {
		a.fail(w, errBad)
		return
	}
	id, err := a.store.Submit(r.Context(), in.Queue, in.Task, in.Spec, in.Lives, r.Header.Get("Idempotency-Key"))
	if err != nil {
		a.fail(w, err)
		return
	}
	send(w, http.StatusCreated, map[string]int64{"id": id})
}

func (a *server) job(fn func(*http.Request, int64) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
		if err != nil {
			a.fail(w, errBad)
			return
		}
		out, err := fn(r, id)
		if err != nil {
			a.fail(w, err)
			return
		}
		send(w, http.StatusOK, out)
	}
}

func (a *server) fail(w http.ResponseWriter, err error) {
	code, text := http.StatusInternalServerError, "internal error"
	switch {
	case errors.Is(err, errBad):
		code, text = http.StatusBadRequest, err.Error()
	case errors.Is(err, store.ErrNotFound):
		code, text = http.StatusNotFound, err.Error()
	case errors.Is(err, store.ErrConflict):
		code, text = http.StatusConflict, err.Error()
	default:
		a.log.Error("request failed", "error", err)
	}
	send(w, code, map[string]string{"error": text})
}

func send(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v) // the client is gone if this fails
}

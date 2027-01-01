package worker_test

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Aryan-MP/ninelives/internal/fakeworld"
	"github.com/Aryan-MP/ninelives/internal/model"
	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/testdb"
	"github.com/Aryan-MP/ninelives/internal/tools"
	"github.com/Aryan-MP/ninelives/internal/worker"
)

// Crashes are tested with real processes in cmd/killtest. These tests cover what
// needs no crash.

type rig struct {
	*worker.Worker
	world *fakeworld.World
	srv   *httptest.Server
}

func setup(t *testing.T) *rig {
	t.Helper()
	dsn, drop, err := testdb.New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	w := fakeworld.New()
	srv := httptest.NewServer(w.Handler())
	t.Cleanup(func() {
		srv.Close()
		s.Close()
		if err := drop(); err != nil {
			t.Error(err)
		}
	})
	return &rig{world: w, srv: srv, Worker: &worker.Worker{
		Config: worker.Config{Name: "w", Lease: time.Second, Poll: 10 * time.Millisecond, Settle: 200 * time.Millisecond, Tries: 3, Dir: t.TempDir()},
		Store:  s, Model: model.Scripted{}, World: tools.NewClient(srv.URL, 300*time.Millisecond), Log: slog.New(slog.DiscardHandler),
	}}
}

func (r *rig) submit(t *testing.T, script ...store.Call) int64 {
	t.Helper()
	id, err := r.Store.Submit(t.Context(), "", "task", store.Spec{Script: script}, 0, "")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// until runs the worker until the job has the state, then stops it.
func (r *rig) until(t *testing.T, id int64, state string) (*store.Job, []store.Step) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	var job *store.Job
	var err error
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if job, err = r.Store.Get(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		if job.State == state {
			break
		}
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if job.State != state {
		t.Fatalf("job is %s (%s), want %s", job.State, job.Reason, state)
	}
	steps, err := r.Store.Steps(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	return job, steps
}

var email = store.Call{Tool: "send_email", Args: store.Args{"to": "a", "body": "hello"}}

func TestAPersonSettlesAnUnknown(t *testing.T) {
	for _, tc := range []struct {
		happened bool
		mode     fakeworld.Mode
	}{{true, fakeworld.LostReply}, {false, fakeworld.ErrorBefore}} {
		r := setup(t)
		r.world.Break(fakeworld.Fault{Match: "hello", Mode: tc.mode})
		id := r.submit(t, email)
		if job, _ := r.until(t, id, store.Unknown); !strings.Contains(job.Reason, "send_email") {
			t.Errorf("reason %q doesn't name the action", job.Reason)
		}
		if err := r.Store.Settle(t.Context(), id, tc.happened, "looked in the outbox"); err != nil {
			t.Fatal(err)
		}
		r.until(t, id, store.Done)
		if n := r.world.Count("hello"); n != 1 {
			t.Errorf("happened=%v: %d emails, want 1", tc.happened, n)
		}
		if err := r.Store.Settle(t.Context(), id, true, ""); err != store.ErrConflict {
			t.Errorf("settling a finished job gave %v", err)
		}
	}
}

func TestToolErrorsGoBackToTheModel(t *testing.T) {
	r := setup(t)
	_, steps := r.until(t, r.submit(t, store.Call{Tool: "nonsense"}, store.Call{Tool: "read_file", Args: store.Args{"path": "../../etc/passwd"}}), store.Done)
	for _, s := range steps {
		if !s.IsError {
			t.Errorf("step %d (%s) is not an error: %q", s.Seq, s.Tool, s.Result)
		}
	}
}

func TestServiceDownIsNotUnknown(t *testing.T) {
	r := setup(t)
	r.srv.Close()
	_, steps := r.until(t, r.submit(t, email), store.Done)
	if !steps[0].IsError || steps[0].Sends != 0 || !strings.Contains(steps[0].Result, "did not happen") {
		t.Errorf("step is %+v", steps[0])
	}
}

func TestAnOldKeyIsNotTrusted(t *testing.T) {
	r := setup(t)
	r.KeyTTL = time.Nanosecond
	r.world.Break(fakeworld.Fault{Match: "hello", Mode: fakeworld.LostReply})
	pr := store.Call{Tool: "create_pr", Args: store.Args{"title": "t", "body": "hello"}}
	job, _ := r.until(t, r.submit(t, pr), store.Unknown)
	if !strings.Contains(job.Reason, "forgotten the key") || r.world.Count("hello") != 1 {
		t.Errorf("%q, %d pull requests", job.Reason, r.world.Count("hello"))
	}
}

func TestStoppingGivesTheJobBackWithoutCostingALife(t *testing.T) {
	r := setup(t)
	r.world.Latency = 150 * time.Millisecond
	id := r.submit(t, email, email, email)
	ctx, stop := context.WithCancel(t.Context())
	r.Hook = func(point string, seq int) {
		if point == "before-send" && seq == 1 {
			stop()
		}
	}
	if err := r.Run(ctx); err != nil {
		t.Fatal(err)
	}
	job, err := r.Store.Get(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	steps, err := r.Store.Steps(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if job.State != store.Queued || job.Lives-job.Epoch != 9 || len(steps) != 2 || steps[1].State != "done" {
		t.Errorf("job %+v with %d steps", job, len(steps))
	}
	r.Hook = nil
	r.until(t, id, store.Done)
	if n := r.world.Count("hello"); n != 3 {
		t.Errorf("%d emails, want 3", n)
	}
}

func TestASlowStepKeepsItsLease(t *testing.T) {
	r := setup(t)
	r.Lease = 300 * time.Millisecond
	r.World = tools.NewClient(r.srv.URL, 5*time.Second)
	r.world.Latency = 1200 * time.Millisecond // four leases long
	other := *r.Worker
	other.Name = "other"
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- other.Run(ctx) }()
	job, _ := r.until(t, r.submit(t, email), store.Done)
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if job.Epoch != 1 {
		t.Errorf("the job had %d owners, want 1", job.Epoch)
	}
}

package store_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/testdb"
)

// A missing database fails the test. Skipping would make the build green without
// testing anything.
func open(t *testing.T) *store.Store {
	t.Helper()
	dsn, drop, err := testdb.New(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		s.Close()
		if err := drop(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func submit(t *testing.T, s *store.Store, lives int) int64 {
	t.Helper()
	return must[int64](t)(s.Submit(t.Context(), "", "task", store.Spec{}, lives, ""))
}

func claim(t *testing.T, s *store.Store, lease time.Duration) *store.Job {
	t.Helper()
	return must[*store.Job](t)(s.Claim(t.Context(), "default", "w", lease))
}

func TestOneJobIsNeverGivenToTwoWorkers(t *testing.T) {
	s := open(t)
	const jobs = 40
	for range jobs {
		submit(t, s, 0)
	}
	var mu sync.Mutex
	seen := map[int64]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				j, err := s.Claim(context.Background(), "default", "w", time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if j == nil {
					return
				}
				mu.Lock()
				seen[j.ID]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	// SKIP LOCKED may show a worker an empty queue while others hold the last rows,
	// but all workers can't leave before every job is taken.
	if len(seen) != jobs {
		t.Errorf("%d of %d jobs were claimed", len(seen), jobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("job %d was claimed %d times", id, n)
		}
	}
}

func TestAnOldOwnerCanWriteNothing(t *testing.T) {
	s := open(t)
	submit(t, s, 0)
	old := claim(t, s, 50*time.Millisecond)
	must[store.Step](t)(s.Intent(t.Context(), old, 0, store.Call{Tool: "create_pr"}, store.Keyed, "k"))
	time.Sleep(80 * time.Millisecond)
	now := claim(t, s, time.Minute)
	if now == nil || now.Epoch != old.Epoch+1 {
		t.Fatalf("the job was not taken over: %+v", now)
	}
	ctx := t.Context()
	_, errIntent := s.Intent(ctx, old, 1, store.Call{Tool: "x"}, store.Read, "k2")
	_, errMark := s.MarkSend(ctx, old, 0, 1)
	_, _, errResume := s.Resume(ctx, old)
	for name, err := range map[string]error{
		"Renew": s.Renew(ctx, old, time.Minute), "Intent": errIntent, "MarkSend": errMark, "Resume": errResume,
		"MarkUnsent": s.MarkUnsent(ctx, old, 0), "Result": s.Result(ctx, old, 0, "r", false, []byte("x")),
		"Finish": s.Finish(ctx, old, store.Done, "", ""),
	} {
		if !errors.Is(err, store.ErrLost) {
			t.Errorf("%s by an old owner gave %v, want ErrLost", name, err)
		}
	}
	if err := s.Release(ctx, old); err != nil {
		t.Error(err)
	}
	if j := must[*store.Job](t)(s.Get(ctx, now.ID)); j.State != store.Running || j.Epoch != now.Epoch {
		t.Errorf("an old owner's Release changed the job: %+v", j)
	}
}

func TestARepeatedWriteChangesNothing(t *testing.T) {
	// A commit whose reply was lost is sent again, so every write must bear that.
	s := open(t)
	ctx := t.Context()
	submit(t, s, 0)
	j := claim(t, s, time.Minute)
	c := store.Call{Tool: "create_pr", Args: store.Args{"title": "a"}}
	for range 2 {
		must[store.Step](t)(s.Intent(ctx, j, 0, c, store.Keyed, "k"))
	}
	if _, err := s.Intent(ctx, j, 0, c, store.Keyed, "other"); err == nil {
		t.Error("a second, different intent for the same step was accepted")
	}
	for range 2 {
		if st := must[store.Step](t)(s.MarkSend(ctx, j, 0, 1)); st.Sends != 1 {
			t.Errorf("sends = %d, want 1", st.Sends)
		}
	}
	for _, r := range []string{"first", "second"} {
		if err := s.Result(ctx, j, 0, r, false, nil); err != nil {
			t.Error(err)
		}
	}
	if st := must[[]store.Step](t)(s.Steps(ctx, j.ID)); len(st) != 1 || st[0].Result != "first" {
		t.Errorf("journal is %+v", st)
	}
	for range 2 {
		if err := s.Finish(ctx, j, store.Done, "", ""); err != nil {
			t.Error(err)
		}
	}
}

func TestMarkUnsentKeepsDoubtAboutEarlierSends(t *testing.T) {
	s := open(t)
	submit(t, s, 0)
	j := claim(t, s, time.Minute)
	must[store.Step](t)(s.Intent(t.Context(), j, 0, store.Call{Tool: "send_email"}, store.Blind, "k"))
	must[store.Step](t)(s.MarkSend(t.Context(), j, 0, 2))
	if err := s.MarkUnsent(t.Context(), j, 0); err != nil {
		t.Fatal(err)
	}
	if st := must[[]store.Step](t)(s.Steps(t.Context(), j.ID)); st[0].Sends != 2 {
		t.Errorf("sends = %d, want 2: the first send may still have arrived", st[0].Sends)
	}
}

func TestOutOfLives(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sends int
		want  string
	}{{"nothing open", 0, store.Failed}, {"an action that may have happened", 1, store.Unknown}} {
		t.Run(tc.name, func(t *testing.T) {
			s := open(t)
			id := submit(t, s, 2)
			for i := range 2 {
				j := claim(t, s, 20*time.Millisecond)
				if i == 0 {
					must[store.Step](t)(s.Intent(t.Context(), j, 0, store.Call{Tool: "send_email"}, store.Blind, "k"))
					if tc.sends > 0 {
						must[store.Step](t)(s.MarkSend(t.Context(), j, 0, tc.sends))
					}
				}
				time.Sleep(40 * time.Millisecond)
			}
			if j := claim(t, s, time.Second); j != nil {
				t.Fatalf("a job without lives was given out: %+v", j)
			}
			if j := must[*store.Job](t)(s.Get(t.Context(), id)); j.State != tc.want {
				t.Errorf("state %s (%s), want %s", j.State, j.Reason, tc.want)
			}
		})
	}
}

func TestSubmittingTwiceMakesOneJob(t *testing.T) {
	s := open(t)
	a := must[int64](t)(s.Submit(t.Context(), "", "task", store.Spec{}, 0, "same"))
	b := must[int64](t)(s.Submit(t.Context(), "", "task", store.Spec{}, 0, "same"))
	if a != b {
		t.Errorf("jobs %d and %d", a, b)
	}
	if c := submit(t, s, 0); c == a {
		t.Error("a job without a key was merged with another")
	}
}

// Package worker runs jobs, and continues jobs whose owner died.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Aryan-MP/ninelives/internal/model"
	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/tools"
	"github.com/Aryan-MP/ninelives/internal/workspace"
)

// Recovery is what a new owner does with the journal it finds.
type Recovery string

const (
	// Journal resends the recorded request by the rules of its kind. This is Nine Lives.
	Journal Recovery = "journal"
	// The others are simple runners to compare with in the kill test.
	Restart  Recovery = "restart"   // forget everything, start again
	AskAgain Recovery = "ask-again" // keep finished steps, ask the model again for the open one
	FixedKey Recovery = "fixed-key" // like AskAgain, but the key is built from job and step
)

type Config struct {
	Name     string
	Queue    string
	Lease    time.Duration // how long a silent worker keeps its job
	Poll     time.Duration // how often to look for work
	Settle   time.Duration // how long a sent request may still be on its way, see resolve. No default: 0 is unsafe
	KeyTTL   time.Duration // how long the service remembers a key
	Tries    int           // attempts per outside action before giving up
	Dir      string        // where workspaces go
	Recovery Recovery
}

func (c *Config) defaults() {
	set := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	set(&c.Lease, 15*time.Second)
	set(&c.Poll, 200*time.Millisecond)
	set(&c.KeyTTL, 24*time.Hour)
	if c.Tries == 0 {
		c.Tries = 8
	}
	if c.Queue == "" {
		c.Queue = "default"
	}
	if c.Recovery == "" {
		c.Recovery = Journal
	}
}

type Worker struct {
	Config
	Store *store.Store
	Model model.Model
	World *tools.Client
	Log   *slog.Logger
	// Hook is called at named points in a step. The kill test uses it to die or
	// freeze exactly there; it is nil otherwise.
	Hook func(point string, seq int)
}

func (w *Worker) at(point string, seq int) {
	if w.Hook != nil {
		w.Hook(point, seq)
	}
}

var errStopped = errors.New("worker is stopping")

// unknownError says that nobody can tell whether an outside action happened.
type unknownError struct{ why string }

func (e unknownError) Error() string { return e.why }

// Run works until stop is done. It finishes the step it is in, then gives the job back.
func (w *Worker) Run(stop context.Context) error {
	w.defaults()
	for {
		asked := time.Now()
		job, err := w.Store.Claim(stop, w.Queue, w.Name, w.Lease)
		if err != nil && stop.Err() == nil {
			w.Log.Warn("can't claim, will try again", "error", err)
		}
		if job == nil {
			select {
			case <-stop.Done():
				return nil
			case <-time.After(w.Poll):
				continue
			}
		}
		w.own(stop, job, asked)
	}
}

// own runs one job while keeping its lease.
func (w *Worker) own(stop context.Context, job *store.Job, asked time.Time) {
	log := w.Log.With("job", job.ID, "epoch", job.Epoch)
	log.Info("claimed")
	ctx, cancel := context.WithCancelCause(context.Background())
	l := &lease{}
	l.extend(asked, w.Lease)
	var beat sync.WaitGroup
	beat.Go(func() { w.heartbeat(ctx, cancel, job, l) })
	err := w.run(ctx, stop, job, l)
	// The heartbeat must be gone before Release, or it could report a loss that isn't one.
	cancel(nil)
	beat.Wait()

	switch {
	case err == nil:
		log.Info("ended")
	case errors.Is(err, errStopped):
		ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if err := w.Store.Release(ctx, job); err != nil {
			log.Warn("could not give the job back; its lease will run out", "error", err)
		}
	case errors.Is(err, store.ErrLost):
		log.Warn("lost the job to another worker, leaving it alone")
	default:
		// Say nothing to the database: the lease runs out and the job is tried
		// again, which costs one life. That also spaces out the tries.
		log.Error("could not continue, leaving the job to the next owner", "error", err)
	}
}

func (w *Worker) run(ctx, stop context.Context, job *store.Job, l *lease) error {
	w.at("after-claim", 0)
	switch w.Recovery {
	case Restart:
		if err := w.Store.Forget(ctx, job, true); err != nil {
			return err
		}
	case AskAgain, FixedKey:
		if err := w.Store.Forget(ctx, job, false); err != nil {
			return err
		}
	}
	history, tree, err := w.Store.Resume(ctx, job)
	if err != nil {
		return err
	}
	// Folders of earlier owners on this machine: they were killed, or have lost the job.
	workspace.Sweep(w.Dir, fmt.Sprintf("job-%d-", job.ID))
	ws, err := workspace.New(w.Dir, fmt.Sprintf("job-%d-%d", job.ID, job.Epoch))
	if err != nil {
		return err
	}
	defer func() {
		if err := ws.Remove(); err != nil {
			w.Log.Warn("workspace left behind", "error", err)
		}
	}()
	if tree != nil {
		err = ws.Unpack(tree)
	} else {
		for name, text := range job.Spec.Files {
			err = errors.Join(err, ws.Write(name, text))
		}
	}
	if err != nil {
		return fmt.Errorf("prepare workspace: %w", err)
	}

	for {
		if stop.Err() != nil {
			return errStopped
		}
		if err := context.Cause(ctx); err != nil {
			return err
		}
		var step store.Step
		if n := len(history); n > 0 && history[n-1].State == "intent" {
			step, history = history[n-1], history[:n-1]
			w.Log.Info("found an open step", "job", job.ID, "step", step.Seq, "tool", step.Tool, "sends", step.Sends)
		} else {
			turn, err := w.Model.Next(ctx, job, history)
			if err != nil {
				return fmt.Errorf("model: %w", err)
			}
			seq := len(history)
			w.at("after-model", seq)
			if turn.Call == nil {
				w.at("before-finish", seq)
				return w.Store.Finish(ctx, job, store.Done, turn.Final, "")
			}
			kind, _ := tools.Check(*turn.Call)
			key := store.NewKey()
			if w.Recovery == FixedKey {
				key = fmt.Sprintf("job-%d-step-%d", job.ID, seq)
			}
			if step, err = w.Store.Intent(ctx, job, seq, *turn.Call, kind, key); err != nil {
				return err
			}
			w.at("after-intent", seq)
		}

		done, err := w.act(ctx, job, step, ws, l)
		var unknown unknownError
		if errors.As(err, &unknown) {
			// The job stops here. Letting the model go on would let it "fix" an
			// action that may have worked.
			return w.Store.Finish(ctx, job, store.Unknown, "", fmt.Sprintf("step %d (%s): %s", step.Seq, step.Tool, unknown.why))
		}
		if err != nil {
			return err
		}
		w.at("after-result", step.Seq)
		history = append(history, done)
	}
}

// act carries out one step and stores its result.
func (w *Worker) act(ctx context.Context, job *store.Job, step store.Step, ws *workspace.Workspace, l *lease) (store.Step, error) {
	var result string
	var isError bool
	var tree []byte
	var err error
	if step.Kind.Outside() {
		if w.Recovery == Journal {
			result, isError, err = w.outside(ctx, job, step, l)
		} else {
			result, isError = w.sendOnce(ctx, step)
		}
		if err != nil {
			return step, err
		}
	} else {
		var toolErr error
		result, toolErr = tools.Local(ws, store.Call{Tool: step.Tool, Args: step.Args})
		if toolErr != nil {
			result, isError = toolErr.Error(), true
		}
		if step.Kind == store.Workspace {
			if tree, err = ws.Pack(); err != nil {
				return step, err
			}
		}
	}
	w.at("after-effect", step.Seq)
	if err := w.Store.Result(ctx, job, step.Seq, result, isError, tree); err != nil {
		return step, err
	}
	step.State, step.Result, step.IsError = "done", result, isError
	return step, nil
}

// sendOnce is how a runner without recovery rules acts: send, and tell the model
// about any failure.
func (w *Worker) sendOnce(ctx context.Context, step store.Step) (string, bool) {
	w.at("after-mark", step.Seq)
	w.at("before-send", step.Seq)
	v, text := w.World.Send(ctx, step.Tool, step.Args, step.Key)
	return text, v != tools.Happened
}

// outside makes an outside action happen once, as far as its kind allows. The same
// code handles a crash and a lost reply: in both, a request was sent and nobody
// knows what came of it.
func (w *Worker) outside(ctx context.Context, job *store.Job, step store.Step, l *lease) (result string, isError bool, err error) {
	why := "sent by an owner that died before it wrote down the answer"
	wait := 50 * time.Millisecond
	for try := 0; try < w.Tries; try++ {
		if try > 0 {
			if err := sleep(ctx, wait); err != nil {
				return "", false, err
			}
			wait = min(wait*2, 2*time.Second)
		}
		if step.Sends > 0 { // it may already have happened
			found, text, err := w.resolve(ctx, job, step)
			if err != nil {
				var u unknownError
				if errors.As(err, &u) {
					u.why += "; last answer: " + why
					return "", false, u
				}
				return "", false, err
			}
			if found {
				return text, false, nil
			}
		}
		if step, err = w.Store.MarkSend(ctx, job, step.Seq, step.Sends+1); err != nil {
			return "", false, err
		}
		w.at("after-mark", step.Seq)
		if !l.held() {
			return "", false, store.ErrLost
		}
		// A worker that freezes exactly here sends after it lost the job. Nothing
		// on our side can prevent that; only the service can, with a key.
		w.at("before-send", step.Seq)
		verdict, text := w.World.Send(ctx, step.Tool, step.Args, step.Key)
		if err := context.Cause(ctx); err != nil && verdict != tools.Happened {
			return "", false, err
		}
		why = text
		switch verdict {
		case tools.Happened:
			return text, false, nil
		case tools.NotSent:
			if step.Sends == 1 {
				if err := w.Store.MarkUnsent(ctx, job, step.Seq); err != nil {
					return "", false, err
				}
				step.Sends = 0
			}
		case tools.Refused:
			if step.Sends == 1 {
				return text, true, nil // the only attempt was refused: it certainly didn't happen
			}
			// A refused repeat says nothing about the first attempt. "Already
			// exists" can even mean that it worked.
			return "", false, unknownError{"an earlier attempt got no answer, and the repeat was refused: " + text}
		}
	}
	if step.Sends == 0 {
		return "gave up after " + fmt.Sprint(w.Tries) + " tries, it did not happen: " + why, true, nil
	}
	return "", false, unknownError{fmt.Sprintf("no clear answer after %d tries: %s", w.Tries, why)}
}

// resolve decides what to do about a request that may have arrived. It returns
// found when it has; otherwise sending again is as safe as it gets for this kind.
func (w *Worker) resolve(ctx context.Context, job *store.Job, step store.Step) (found bool, result string, err error) {
	switch step.Kind {
	case store.Keyed:
		first, _, err := w.Store.SinceSend(ctx, job, step.Seq)
		if err != nil {
			return false, "", err
		}
		if first > w.KeyTTL {
			return false, "", unknownError{"first sent " + first.Round(time.Minute).String() + " ago, the service may have forgotten the key"}
		}
		return false, "", nil
	case store.Lookup:
		// "Not found" is worth nothing while the request can still be on its way, or
		// the search can lag behind. Settle is a guess about both: too short a guess
		// means a second comment.
		for {
			_, last, err := w.Store.SinceSend(ctx, job, step.Seq)
			if err != nil {
				return false, "", err
			}
			found, text, err := w.World.Find(ctx, step.Tool, step.Key)
			if found {
				return true, text, nil
			}
			if err == nil && last >= w.Settle {
				return false, "", nil
			}
			if err != nil && last >= w.Settle+30*time.Second {
				return false, "", unknownError{"could not search for the earlier attempt: " + err.Error()}
			}
			if err := sleep(ctx, 100*time.Millisecond); err != nil {
				return false, "", err
			}
		}
	}
	return false, "", unknownError{"it may have happened, and this service offers no way to find out"}
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-time.After(d):
		return nil
	}
}

// heartbeat renews the lease, and stops the work once it can't.
func (w *Worker) heartbeat(ctx context.Context, cancel context.CancelCauseFunc, job *store.Job, l *lease) {
	for {
		if sleep(ctx, w.Lease/3) != nil {
			return
		}
		asked := time.Now()
		try, done := context.WithTimeout(ctx, w.Lease/3)
		err := w.Store.Renew(try, job, w.Lease)
		done()
		switch {
		case err == nil:
			l.extend(asked, w.Lease)
		case ctx.Err() != nil:
			return
		case errors.Is(err, store.ErrLost) || !l.held():
			cancel(store.ErrLost)
			return
		}
	}
}

// lease is the worker's own view of its lease. It counts from before the request
// was sent, so it ends no later than the database's view.
type lease struct {
	mu    sync.Mutex
	until time.Time
}

func (l *lease) extend(asked time.Time, d time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.until = asked.Add(d)
}

// held checks both clocks. Go compares with the monotonic clock, which stands still
// while a laptop sleeps; Round(0) drops it and leaves the clock on the wall.
func (l *lease) held() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	return now.Before(l.until) && now.Round(0).Before(l.until.Round(0))
}

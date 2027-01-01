// Package model is the part that decides the next action. Stage 1 has only a
// scripted one: free, and the same every time.
package model

import (
	"context"
	"crypto/rand"
	"fmt"
	"maps"

	"github.com/Aryan-MP/ninelives/internal/store"
)

// Turn is one answer: one call, or the final text. Never several calls, because a
// journal with one intent per step can't describe a half-finished batch.
type Turn struct {
	Call  *store.Call
	Final string
}

type Model interface {
	Next(ctx context.Context, job *store.Job, history []store.Step) (Turn, error)
}

// Scripted plays the job's script. With Spec.Vary it words outside requests
// differently every time it is asked, as a real model does.
type Scripted struct{}

func (Scripted) Next(_ context.Context, job *store.Job, history []store.Step) (Turn, error) {
	n := len(history)
	if n >= len(job.Spec.Script) {
		return Turn{Final: fmt.Sprintf("finished after %d steps", n)}, nil
	}
	call := job.Spec.Script[n]
	if job.Spec.Vary && call.Args["body"] != "" {
		call.Args = maps.Clone(call.Args)
		call.Args["body"] += " (worded " + rand.Text()[:6] + ")"
	}
	return Turn{Call: &call}, nil
}

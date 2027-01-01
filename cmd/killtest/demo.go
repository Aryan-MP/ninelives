package main

import (
	"context"
	"fmt"

	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/worker"
	"github.com/Aryan-MP/ninelives/internal/workspace"
)

func soakFile(ctx context.Context, l *lab, id int64, rounds int) error {
	blob, err := l.store.Checkpoint(ctx, id)
	if err != nil {
		return err
	}
	files, err := workspace.Files(blob)
	if err != nil {
		return err
	}
	want := ""
	for r := range rounds {
		want += fmt.Sprintln(r)
	}
	if files["notes.txt"] != want {
		return fmt.Errorf("notes.txt is %q", files["notes.txt"])
	}
	return nil
}

// demo kills a worker at the worst moment: the pull request exists, and nobody has
// written that down yet.
func demo(ctx context.Context, l *lab) error {
	for _, r := range []struct {
		title  string
		runner worker.Recovery
	}{
		{"A runner that starts the job again", worker.Restart},
		{"Nine Lives", worker.Journal},
	} {
		tag := "demo-" + string(r.runner)
		id, err := l.store.Submit(ctx, tag, "open a pull request", store.Spec{Vary: true, Script: []store.Call{
			call("append_file", "path", "notes.txt", "text", "one line\n"),
			call("create_pr", "title", "Add a line", "body", tag),
			call("read_file", "path", "notes.txt"),
		}}, 0, "")
		if err != nil {
			return err
		}
		fmt.Printf("\n%s\n", r.title)
		first, err := l.start(tag, "worker-1", r.runner, settle, "after-effect:1:kill")
		if err != nil {
			return err
		}
		if err := first.killed(); err != nil {
			return err
		}
		fmt.Printf("  worker-1 opened the pull request, then died (%v)\n", first.err)
		second, err := l.start(tag, "worker-2", r.runner, settle, "")
		if err != nil {
			return err
		}
		job, err := l.wait(ctx, id, 20e9)
		if err != nil {
			return err
		}
		if err := second.stop(); err != nil {
			return err
		}
		steps, err := l.store.Steps(ctx, id)
		if err != nil {
			return err
		}
		for _, s := range steps {
			fmt.Printf("  step %d  %-12s %-10s written by owner %d, sent %d times\n", s.Seq, s.Tool, s.Kind, s.Epoch, s.Sends)
		}
		fmt.Printf("  job: %s, by %s.  Pull requests that really exist: %d\n", job.State, job.Worker, l.world.Count(tag))
	}
	return nil
}

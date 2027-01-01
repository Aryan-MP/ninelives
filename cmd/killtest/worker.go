package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Aryan-MP/ninelives/internal/model"
	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/tools"
	"github.com/Aryan-MP/ninelives/internal/worker"
)

// runWorker is the ordinary worker plus a hook that kills or freezes it. It runs in
// its own process, so the kill is a real one: no deferred code, no goodbye.
func runWorker(args []string) error {
	var c worker.Config
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	fs.StringVar(&c.Name, "name", "w", "")
	fs.StringVar(&c.Queue, "queue", "", "")
	fs.DurationVar(&c.Lease, "lease", time.Second, "")
	fs.DurationVar(&c.Settle, "settle", 0, "")
	fs.StringVar(&c.Dir, "dir", "", "")
	rec := fs.String("recovery", "journal", "")
	world := fs.String("world", "", "")
	timeout := fs.Duration("timeout", 400*time.Millisecond, "")
	crash := fs.String("crash", "", "point:step:action, action is kill, stop or kill-in-flight")
	_ = fs.Parse(args)
	c.Recovery, c.Poll = worker.Recovery(*rec), 20*time.Millisecond

	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer cancel()
	s, err := store.Open(stop, os.Getenv("KILLTEST_DB"))
	if err != nil {
		return err
	}
	defer s.Close()
	w := &worker.Worker{Config: c, Store: s, Model: model.Scripted{}, World: tools.NewClient(*world, *timeout),
		Log: slog.New(slog.NewTextHandler(os.Stderr, nil))}
	if *crash != "" {
		if w.Hook, err = hook(*crash); err != nil {
			return err
		}
	}
	return w.Run(stop)
}

func hook(spec string) (func(string, int), error) {
	p := strings.Split(spec, ":")
	if len(p) != 3 {
		return nil, fmt.Errorf("bad crash %q", spec)
	}
	seq, err := strconv.Atoi(p[1])
	if err != nil {
		return nil, err
	}
	used := false
	return func(point string, at int) {
		if used || point != p[0] || at != seq {
			return
		}
		used = true
		switch p[2] {
		case "kill":
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		case "stop":
			last := time.Now().Round(0)
			_ = syscall.Kill(os.Getpid(), syscall.SIGSTOP)
			// The signal needs a moment to land. Go on the instant we wake up: a pause
			// here would give the heartbeat time to notice, and hide the gap.
			for time.Now().Round(0).Sub(last) < 300*time.Millisecond {
				last = time.Now().Round(0)
				time.Sleep(time.Millisecond)
			}
		case "kill-in-flight":
			go func() {
				time.Sleep(60 * time.Millisecond)
				_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			}()
		}
	}, nil
}

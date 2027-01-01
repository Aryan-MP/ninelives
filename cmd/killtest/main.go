// Command killtest kills, freezes and confuses real worker processes at chosen
// moments, and counts on the other side what really happened.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Aryan-MP/ninelives/internal/fakeworld"
	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/testdb"
	"github.com/Aryan-MP/ninelives/internal/worker"
)

const usage = `killtest: does a job survive, and does anything happen twice?

  killtest run     [-rounds 1] [-parallel 16] [-only journal] [-out FILE]
  killtest soak    [-jobs 60] [-workers 6] [-restart "docker restart NAME"] [-out FILE]
  killtest demo    one job, one murder, and the journal afterwards
  killtest report  FILE... tables for the README

Needs NINELIVES_DB. It makes its own database and removes it afterwards.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch args := os.Args[2:]; os.Args[1] {
	case "worker":
		err = runWorker(args)
	case "run":
		err = withLab(func(ctx context.Context, l *lab) error { return run(ctx, l, args) })
	case "soak":
		err = withLab(func(ctx context.Context, l *lab) error { return soak(ctx, l, args) })
	case "demo":
		err = withLab(demo)
	case "report":
		err = report(os.Stdout, args)
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "killtest:", err)
		os.Exit(1)
	}
}

func withLab(fn func(context.Context, *lab) error) (err error) {
	ctx := context.Background()
	dsn, drop, err := testdb.New(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, drop()) }()
	// Two connections per worker, or many workers would use up the server's.
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	dsn += sep + "pool_max_conns=2"
	s, err := store.Open(ctx, dsn)
	if err != nil {
		return err
	}
	defer s.Close()
	dir, err := os.MkdirTemp("", "killtest-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	w := fakeworld.New()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: w.Handler()}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()
	return fn(ctx, &lab{store: s, dsn: dsn, world: w, url: "http://" + ln.Addr().String(), dir: dir})
}

func run(ctx context.Context, l *lab, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	rounds := fs.Int("rounds", 1, "")
	parallel := fs.Int("parallel", 16, "")
	only := fs.String("only", "", "one runner: journal, restart, ask-again or fixed-key")
	out := fs.String("out", "", "file for the raw results")
	_ = fs.Parse(args)

	var todo []Scenario
	for range *rounds {
		for _, s := range scenarios() {
			if *only == "" || s.Runner == worker.Recovery(*only) {
				todo = append(todo, s)
			}
		}
	}
	if len(todo) == 0 {
		return fmt.Errorf("no runner named %q", *only)
	}
	// Mixed, so that no runner gets the quiet moments.
	rand.Shuffle(len(todo), func(i, j int) { todo[i], todo[j] = todo[j], todo[i] })

	results := make([]Result, len(todo))
	errs := make([]error, len(todo))
	slots := make(chan struct{}, *parallel)
	var wg sync.WaitGroup
	began := time.Now()
	for i, s := range todo {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			if results[i], errs[i] = l.run(ctx, s); errs[i] != nil {
				errs[i] = fmt.Errorf("INVALID %s / %s / %s / %s: %w", s.Runner, s.Group, s.Name, s.Kind, errs[i])
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	if err := save(*out, results); err != nil {
		return err
	}
	surprises := 0
	for _, r := range results {
		if r.Want != "" && !slices.Contains(strings.Split(r.Want, "|"), r.Outcome) {
			surprises++
			fmt.Printf("SURPRISE %s / %s / %s: claimed %q, got %q (%d effects, %s %s)\n",
				r.Group, r.Name, r.Kind, r.Want, r.Outcome, r.Effects, r.State, r.Reason)
		}
	}
	fmt.Printf("%d scenarios in %s, %d surprises\n", len(results), time.Since(began).Round(time.Second), surprises)
	if surprises > 0 {
		return errSurprise
	}
	return nil
}

func save[T any](path string, rows []T) (err error) {
	if path == "" {
		return nil
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	if err := enc.Encode(map[string]string{"when": time.Now().UTC().Format(time.DateOnly), "on": runtime.GOOS + "/" + runtime.GOARCH,
		"go": runtime.Version(), "lease": lease.String(), "settle": settle.String()}); err != nil {
		return err
	}
	for _, r := range rows {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return w.Flush()
}

// SoakResult is one run with random kills, or with database restarts.
type SoakResult struct {
	Group    string `json:"group"` // soak
	Name     string `json:"name"`
	Jobs     int    `json:"jobs"`
	Done     int    `json:"done"`
	Kills    int    `json:"kills"`     // workers killed
	Midway   int    `json:"took_over"` // times a job got a new owner
	Restarts int    `json:"restarts"`  // of the database
	Want     int    `json:"want"`      // outside actions the jobs ask for
	Once     int    `json:"once"`      // of those, happened exactly once
	Repeated int    `json:"repeated"`
	Missing  int    `json:"missing"`
	BadFiles int    `json:"bad_files"`
	Seconds  int    `json:"seconds"`
}

// soak runs many jobs while workers die at random moments, because the points in
// scenarios() are only the ones we thought of.
func soak(ctx context.Context, l *lab, args []string) error {
	fs := flag.NewFlagSet("soak", flag.ExitOnError)
	jobs := fs.Int("jobs", 60, "")
	workers := fs.Int("workers", 6, "")
	restart := fs.String("restart", "", "command that restarts the database; then no workers are killed")
	out := fs.String("out", "", "")
	_ = fs.Parse(args)
	l.world.Latency = 15 * time.Millisecond

	const rounds = 5
	ids := make([]int64, *jobs)
	var tags []string
	for i := range ids {
		var script []store.Call
		for r := range rounds {
			a, b := fmt.Sprintf("j%d-r%d-pr.", i, r), fmt.Sprintf("j%d-r%d-comment.", i, r)
			tags = append(tags, a, b)
			script = append(script, call("append_file", "path", "notes.txt", "text", fmt.Sprintln(r)),
				outsideCall(store.Keyed, a), outsideCall(store.Lookup, b))
		}
		var err error
		if ids[i], err = l.store.Submit(ctx, "soak", "soak", store.Spec{Script: script, Vary: true}, 1000, ""); err != nil {
			return err
		}
	}
	began := time.Now()
	res := SoakResult{Group: "soak", Name: "random kills", Jobs: *jobs, Want: len(tags)}
	crew := make([]*proc, *workers)
	var err error
	for i := range crew {
		if crew[i], err = l.start("soak", fmt.Sprint("w", i), worker.Journal, settle, ""); err != nil {
			return err
		}
	}
	defer func() {
		for _, p := range crew {
			p.kill()
		}
	}()
	if *restart != "" {
		res.Name = "database restarts"
	}
	for open := true; open; {
		if time.Since(began) > 4*time.Minute {
			return errors.New("soak did not finish in 4 minutes")
		}
		if *restart != "" {
			time.Sleep(700 * time.Millisecond)
			if res.Restarts < 3 {
				if text, err := exec.Command("sh", "-c", *restart).CombinedOutput(); err != nil {
					return fmt.Errorf("restart: %w: %s", err, text)
				}
				res.Restarts++
			}
			for _, p := range crew {
				select {
				case <-p.done:
					return fmt.Errorf("a worker died with the database: %v\n%s", p.err, p.log.String())
				default:
				}
			}
		} else {
			time.Sleep(time.Duration(20+rand.IntN(160)) * time.Millisecond)
			i := rand.IntN(len(crew))
			crew[i].signal(os.Kill)
			if err := crew[i].killed(); err != nil {
				return err
			}
			res.Kills++
			if crew[i], err = l.start("soak", fmt.Sprint("w", i), worker.Journal, settle, ""); err != nil {
				return err
			}
		}
		open = false
		for _, id := range ids {
			job, err := l.store.Get(ctx, id)
			if err != nil && *restart == "" {
				return err
			}
			if err != nil || !ended(job.State) {
				open = true
				break
			}
		}
	}
	res.Seconds = int(time.Since(began).Seconds())
	for _, id := range ids {
		job, err := l.store.Get(ctx, id)
		if err != nil {
			return err
		}
		if job.State == store.Done {
			res.Done++
		} else {
			fmt.Printf("job %d: %s %s\n", id, job.State, job.Reason)
		}
		res.Midway += job.Epoch - 1
		if err := soakFile(ctx, l, id, rounds); err != nil {
			res.BadFiles++
			fmt.Printf("job %d: %v\n", id, err)
		}
	}
	for _, tag := range tags {
		switch n := l.world.Count(tag); {
		case n == 1:
			res.Once++
		case n == 0:
			res.Missing++
		default:
			res.Repeated++
		}
	}
	if err := save(*out, []SoakResult{res}); err != nil {
		return err
	}
	fmt.Printf("%+v\n", res)
	if res.Once != res.Want || res.Done != res.Jobs || res.BadFiles > 0 {
		return errSurprise
	}
	if res.Midway == 0 && *restart == "" {
		return errors.New("no job ever changed hands, so this tested nothing")
	}
	return nil
}

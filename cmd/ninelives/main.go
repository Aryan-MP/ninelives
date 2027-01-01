// Command ninelives runs agent jobs that survive the death of their worker.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Aryan-MP/ninelives/internal/api"
	"github.com/Aryan-MP/ninelives/internal/fakeworld"
	"github.com/Aryan-MP/ninelives/internal/model"
	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/tools"
	"github.com/Aryan-MP/ninelives/internal/worker"
)

const usage = `ninelives: agent jobs that survive the death of their worker

  ninelives api                     take jobs over HTTP
  ninelives worker                  run jobs; start as many as you like
  ninelives world                   a fake outside service to try things on
  ninelives submit FILE             send a job (see examples/)
  ninelives show ID                 a job and its journal
  ninelives settle ID yes|no [note] say whether an unknown action happened

The database comes from NINELIVES_DB. "ninelives COMMAND -h" shows the options.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	stop, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	// A second Ctrl-C ends the program at once.
	context.AfterFunc(stop, cancel)
	cmds := map[string]func(context.Context, []string) error{
		"api": runAPI, "worker": runWorker, "world": runWorld, "submit": submit, "show": show, "settle": settle,
	}
	cmd, ok := cmds[os.Args[1]]
	if !ok {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := cmd(stop, os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "ninelives:", err)
		os.Exit(1)
	}
}

func open(ctx context.Context) (*store.Store, error) {
	url := os.Getenv("NINELIVES_DB")
	if url == "" {
		return nil, errors.New("set NINELIVES_DB, for example postgres://ninelives:ninelives@127.0.0.1:55432/ninelives")
	}
	return store.Open(ctx, url)
}

func logger() *slog.Logger { return slog.New(slog.NewTextHandler(os.Stderr, nil)) }

func runAPI(stop context.Context, args []string) error {
	fs := flag.NewFlagSet("api", flag.ExitOnError)
	port := fs.Int("port", 8099, "port on 127.0.0.1")
	_ = fs.Parse(args)
	s, err := open(stop)
	if err != nil {
		return err
	}
	defer s.Close()
	return serve(stop, *port, api.Handler(s, logger()))
}

func runWorld(stop context.Context, args []string) error {
	fs := flag.NewFlagSet("world", flag.ExitOnError)
	port := fs.Int("port", 8098, "port on 127.0.0.1")
	_ = fs.Parse(args)
	return serve(stop, *port, fakeworld.New().Handler())
}

func serve(stop context.Context, port int, h http.Handler) error {
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-stop.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()
	fmt.Println("listening on http://" + ln.Addr().String())
	if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func runWorker(stop context.Context, args []string) error {
	host, _ := os.Hostname()
	var c worker.Config
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	fs.StringVar(&c.Name, "name", fmt.Sprintf("%s-%d", host, os.Getpid()), "name shown in the journal")
	fs.StringVar(&c.Queue, "queue", "default", "queue to work on")
	fs.DurationVar(&c.Lease, "lease", 15*time.Second, "how long a silent worker keeps its job")
	fs.DurationVar(&c.Settle, "settle", 30*time.Second, "how long a sent request may still be on its way, for services without keys")
	fs.DurationVar(&c.KeyTTL, "key-ttl", 24*time.Hour, "how long the outside service remembers a key")
	fs.StringVar(&c.Dir, "dir", filepath.Join(os.TempDir(), "ninelives"), "where job files go")
	world := fs.String("world", "http://127.0.0.1:8098", "address of the outside service")
	timeout := fs.Duration("timeout", 10*time.Second, "how long to wait for the outside service")
	_ = fs.Parse(args)
	if c.Settle < *timeout {
		return errors.New("-settle must be at least -timeout: a request can still be on its way that long")
	}
	s, err := open(stop)
	if err != nil {
		return err
	}
	defer s.Close()
	w := &worker.Worker{Config: c, Store: s, Model: model.Scripted{}, World: tools.NewClient(*world, *timeout), Log: logger()}
	return w.Run(stop)
}

func submit(ctx context.Context, args []string) error {
	fs, base := client("submit")
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		return errors.New("submit needs one file")
	}
	raw, err := os.ReadFile(fs.Arg(0))
	if err != nil {
		return err
	}
	return call(ctx, http.MethodPost, *base+"/jobs", raw)
}

func show(ctx context.Context, args []string) error {
	fs, base := client("show")
	_ = fs.Parse(args)
	if fs.NArg() != 1 {
		return errors.New("show needs a job number")
	}
	for _, p := range []string{"", "/steps", "/files"} {
		if err := call(ctx, http.MethodGet, *base+"/jobs/"+fs.Arg(0)+p, nil); err != nil {
			return err
		}
	}
	return nil
}

func settle(ctx context.Context, args []string) error {
	fs, base := client("settle")
	_ = fs.Parse(args)
	if fs.NArg() < 2 || (fs.Arg(1) != "yes" && fs.Arg(1) != "no") {
		return errors.New("use: settle ID yes|no [note]")
	}
	happened := fs.Arg(1) == "yes"
	raw, err := json.Marshal(api.Settlement{Happened: &happened, Note: strings.Join(fs.Args()[2:], " ")})
	if err != nil {
		return err
	}
	return call(ctx, http.MethodPost, *base+"/jobs/"+fs.Arg(0)+"/settle", raw)
}

func client(name string) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	return fs, fs.String("api", "http://127.0.0.1:8099", "address of the api")
}

func call(ctx context.Context, method, url string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	var out bytes.Buffer
	if json.Indent(&out, raw, "", "  ") != nil {
		out.Write(raw)
	}
	if res.StatusCode >= 300 {
		return fmt.Errorf("%s: %s", res.Status, strings.TrimSpace(out.String()))
	}
	fmt.Println(strings.TrimSpace(out.String()))
	return nil
}

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"

	"github.com/Aryan-MP/ninelives/internal/fakeworld"
	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/worker"
	"github.com/Aryan-MP/ninelives/internal/workspace"
)

const (
	lease  = time.Second
	settle = 800 * time.Millisecond
	within = 400 * time.Millisecond // a delay shorter than settle
	beyond = 3 * time.Second        // a delay longer than settle
	target = 2                      // the step that things happen to
)

// Scenario is one job and what goes wrong with it.
type Scenario struct {
	Group   string          `json:"group"` // crash, fault, freeze
	Name    string          `json:"name"`  // crash point or fault
	Runner  worker.Recovery `json:"runner"`
	Vary    bool            `json:"vary"`
	Kind    store.Kind      `json:"kind"`
	Crashes []string        `json:"crashes,omitempty"` // one per worker that dies
	Freeze  string          `json:"freeze,omitempty"`
	Fault   fakeworld.Mode  `json:"fault,omitempty"`
	Delay   time.Duration   `json:"delay,omitempty"`
	Settle  time.Duration   `json:"settle"`
	Same    bool            `json:"same,omitempty"` // the task asks for the same write twice
	// Want is the outcome we claim. A better outcome also fails the test, so the
	// README can't stay wrong. Empty for the runners we only compare with. "a|b"
	// where it depends on a race we can't decide.
	Want string `json:"want,omitempty"`
}

// Outcomes, worst first.
const (
	Repeated  = "repeated"      // something happened more often than the task asked for
	Lost      = "lost"          // the job never ended, or ended without its effect
	Misled    = "misled"        // it happened once, but the agent was told it failed
	WrongFile = "wrong files"   // the job's files are not what the steps should give
	Unknown   = "unknown"       // stopped for a person, and it had happened
	FalseStop = "false unknown" // stopped for a person, but nothing had happened
	OK        = "ok"
)

type Result struct {
	Scenario
	Outcome   string `json:"outcome"`
	Effects   int    `json:"effects"`
	State     string `json:"state"`
	Reason    string `json:"reason,omitempty"`
	RecoverMS int64  `json:"recover_ms,omitempty"` // from the last death to the end of the job
}

func scenarios() []Scenario {
	var out []Scenario
	add := func(s Scenario) {
		if s.Runner == "" {
			s.Runner, s.Vary = worker.Journal, true
		}
		if s.Settle == 0 && s.Name != "late, no settle time" {
			s.Settle = settle
		}
		out = append(out, s)
	}
	kinds := []store.Kind{store.Read, store.Workspace, store.Keyed, store.Lookup, store.Blind}
	outside := kinds[2:]

	for _, runner := range []worker.Recovery{worker.Journal, worker.Restart, worker.AskAgain, worker.FixedKey} {
		for _, vary := range []bool{false, true} {
			for _, kind := range kinds {
				for _, point := range points {
					if (point == "after-mark" || point == "in-flight") && !kind.Outside() {
						continue
					}
					s := Scenario{Group: "crash", Name: point, Runner: runner, Vary: vary, Kind: kind, Crashes: []string{at(point)}}
					if point == "in-flight" {
						s.Fault, s.Delay = fakeworld.Slow, 250*time.Millisecond
					}
					if runner == worker.Journal {
						s.Want = OK
						if kind == store.Blind {
							switch point {
							case "after-mark":
								s.Want = FalseStop
							case "in-flight", "after-effect":
								s.Want = Unknown
							}
						}
					}
					add(s)
				}
			}
		}
	}
	for _, kind := range []store.Kind{store.Keyed, store.Lookup} {
		add(Scenario{Group: "crash twice", Name: "effect, then again", Kind: kind, Want: OK, Crashes: []string{at("after-effect"), at("after-effect")}})
		add(Scenario{Group: "crash twice", Name: "before sending, then after the effect", Kind: kind, Want: OK, Crashes: []string{at("after-mark"), at("after-effect")}})
		add(Scenario{Group: "crash twice", Name: "the task wants the same write twice", Kind: kind, Want: OK, Same: true, Crashes: []string{"after-effect:3:kill"}})
	}

	type want map[store.Kind]string
	for _, f := range []struct {
		name  string
		mode  fakeworld.Mode
		delay time.Duration
		want  want
	}{
		{"reply lost", fakeworld.LostReply, 0, want{store.Keyed: OK, store.Lookup: OK, store.Blind: Unknown}},
		{"500, nothing happened", fakeworld.ErrorBefore, 0, want{store.Keyed: OK, store.Lookup: OK, store.Blind: FalseStop}},
		{"500, but it happened", fakeworld.ErrorAfter, 0, want{store.Keyed: OK, store.Lookup: OK, store.Blind: Unknown}},
		{"429", fakeworld.Busy, 0, want{store.Keyed: OK, store.Lookup: OK, store.Blind: OK}},
		{"409 on the repeat", fakeworld.ExistsOnNext, 0, want{store.Keyed: Unknown, store.Lookup: OK, store.Blind: Unknown}},
		{"late, within the settle time", fakeworld.Late, within, want{store.Keyed: OK, store.Lookup: OK, store.Blind: Unknown}},
		{"late, beyond the settle time", fakeworld.Late, beyond, want{store.Keyed: OK, store.Lookup: Repeated, store.Blind: Unknown}},
		{"late, no settle time", fakeworld.Late, within, want{store.Lookup: Repeated}},
		{"search lags, within the settle time", fakeworld.Lag, within, want{store.Lookup: OK}},
		{"search lags, beyond the settle time", fakeworld.Lag, beyond, want{store.Lookup: Repeated}},
		{"network delivers it twice", fakeworld.Twice, 0, want{store.Keyed: OK, store.Lookup: Repeated, store.Blind: Repeated}},
	} {
		for _, kind := range outside {
			if f.want[kind] != "" {
				add(Scenario{Group: "fault", Name: f.name, Kind: kind, Fault: f.mode, Delay: f.delay, Want: f.want[kind]})
			}
		}
	}
	for _, f := range []struct {
		name, at string
		want     want
	}{
		{"before the send is marked", "after-intent", want{store.Keyed: OK, store.Lookup: OK, store.Blind: OK}},
		{"between the last check and the send", "before-send", want{store.Keyed: OK, store.Lookup: Repeated + "|" + OK, store.Blind: Unknown + "|" + FalseStop}},
	} {
		for _, kind := range outside {
			add(Scenario{Group: "freeze", Name: f.name, Kind: kind, Freeze: fmt.Sprintf("%s:%d:stop", f.at, target), Want: f.want[kind]})
		}
	}
	return out
}

var points = []string{"after-claim", "after-model", "after-intent", "after-mark", "in-flight", "after-effect", "after-result", "before-finish"}

func at(point string) string {
	switch point {
	case "after-claim":
		return "after-claim:0:kill"
	case "before-finish":
		return "before-finish:4:kill"
	case "in-flight":
		return fmt.Sprintf("before-send:%d:kill-in-flight", target)
	}
	return fmt.Sprintf("%s:%d:kill", point, target)
}

func call(tool string, args ...string) store.Call {
	c := store.Call{Tool: tool, Args: store.Args{}}
	for i := 0; i < len(args); i += 2 {
		c.Args[args[i]] = args[i+1]
	}
	return c
}

func outsideCall(kind store.Kind, text string) store.Call {
	switch kind {
	case store.Keyed:
		return call("create_pr", "title", "Fix", "body", text)
	case store.Lookup:
		return call("post_comment", "body", text)
	}
	return call("send_email", "to", "team@example.com", "body", text)
}

func (s Scenario) script(tag string) (script []store.Call, effects int, file string) {
	script = []store.Call{
		call("write_file", "path", "notes.txt", "text", "one\n"),
		call("append_file", "path", "notes.txt", "text", "two\n"),
	}
	file = "one\ntwo\n"
	last := call("read_file", "path", "notes.txt")
	switch s.Kind {
	case store.Read:
		script = append(script, last)
	case store.Workspace:
		script = append(script, call("append_file", "path", "notes.txt", "text", "three\n"))
		file += "three\n"
	default:
		script = append(script, outsideCall(s.Kind, tag))
		effects = 1
	}
	if s.Same {
		last = script[target]
		effects++
	}
	return append(script, last), effects, file
}

type lab struct {
	store *store.Store
	dsn   string
	world *fakeworld.World
	url   string
	dir   string
}

type proc struct {
	cmd  *exec.Cmd
	log  bytes.Buffer
	done chan struct{}
	err  error
}

func (l *lab) start(queue, name string, runner worker.Recovery, settle time.Duration, crash string) (*proc, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	p := &proc{done: make(chan struct{})}
	p.cmd = exec.Command(self, "worker", "-queue", queue, "-name", name, "-recovery", string(runner), "-lease", lease.String(),
		"-settle", settle.String(), "-world", l.url, "-dir", l.dir, "-crash", crash)
	p.cmd.Env = append(os.Environ(), "KILLTEST_DB="+l.dsn)
	p.cmd.Stderr = &p.log
	if err := p.cmd.Start(); err != nil {
		return nil, err
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	return p, nil
}

// killed waits for the worker to die, and insists that it was by SIGKILL. A worker
// that ended any other way never reached its crash point, and the scenario would
// have tested nothing.
func (p *proc) killed() error {
	select {
	case <-p.done:
	case <-time.After(25 * time.Second):
		p.kill()
		return fmt.Errorf("worker never reached its crash point\n%s", p.log.String())
	}
	if ws, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		return fmt.Errorf("worker ended with %v, not by SIGKILL\n%s", p.err, p.log.String())
	}
	return nil
}

// frozen waits until the operating system says the process is stopped.
func (p *proc) frozen() error {
	for range 500 {
		out, _ := exec.Command("ps", "-o", "state=", "-p", fmt.Sprint(p.cmd.Process.Pid)).Output()
		if strings.HasPrefix(strings.TrimSpace(string(out)), "T") {
			return nil
		}
		select {
		case <-p.done:
			return fmt.Errorf("worker ended instead of freezing\n%s", p.log.String())
		case <-time.After(20 * time.Millisecond):
		}
	}
	return fmt.Errorf("worker never froze\n%s", p.log.String())
}

func (p *proc) signal(s os.Signal) { _ = p.cmd.Process.Signal(s) } // it may be gone already

func (p *proc) kill() { p.signal(syscall.SIGKILL); <-p.done }

// stop asks the worker to end, and reports one that doesn't do so cleanly.
func (p *proc) stop() error {
	p.signal(syscall.SIGTERM)
	select {
	case <-p.done:
	case <-time.After(15 * time.Second):
		p.kill()
		return fmt.Errorf("worker ignored SIGTERM\n%s", p.log.String())
	}
	if p.err != nil {
		return fmt.Errorf("worker ended with %w\n%s", p.err, p.log.String())
	}
	return nil
}

func ended(state string) bool {
	return state == store.Done || state == store.Failed || state == store.Unknown
}

// wait gives the job once it ended, or as it is when time is up.
func (l *lab) wait(ctx context.Context, id int64, limit time.Duration) (*store.Job, error) {
	deadline := time.Now().Add(limit)
	for {
		job, err := l.store.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		if ended(job.State) || time.Now().After(deadline) {
			return job, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (l *lab) run(ctx context.Context, s Scenario) (res Result, err error) {
	res.Scenario = s
	tag := "run-" + strings.ToLower(rand.Text()[:12])
	script, want, file := s.script(tag)
	if s.Fault != "" {
		l.world.Break(fakeworld.Fault{Match: tag, Mode: s.Fault, Delay: s.Delay})
	}
	id, err := l.store.Submit(ctx, tag, s.Group+": "+s.Name, store.Spec{Script: script, Vary: s.Vary}, 0, tag)
	if err != nil {
		return res, err
	}
	var died time.Time
	for i, c := range s.Crashes {
		p, err := l.start(tag, fmt.Sprintf("dies-%d", i+1), s.Runner, s.Settle, c)
		if err != nil {
			return res, err
		}
		if err := p.killed(); err != nil {
			return res, err
		}
		died = time.Now()
	}
	var icy *proc
	if s.Freeze != "" {
		if icy, err = l.start(tag, "freezes", s.Runner, s.Settle, s.Freeze); err != nil {
			return res, err
		}
		defer icy.kill()
		if err := icy.frozen(); err != nil {
			return res, err
		}
	}
	last, err := l.start(tag, "last", s.Runner, s.Settle, "")
	if err != nil {
		return res, err
	}
	job, err := l.wait(ctx, id, 20*time.Second)
	if err != nil {
		last.kill()
		return res, err
	}
	if !died.IsZero() {
		res.RecoverMS = time.Since(died).Milliseconds()
	}
	if err := last.stop(); err != nil {
		return res, err
	}
	if icy != nil { // wake it up, and give it time to do harm
		icy.signal(syscall.SIGCONT)
		time.Sleep(1500 * time.Millisecond)
		if err := icy.stop(); err != nil {
			return res, err
		}
	}
	if s.Fault == fakeworld.Late {
		time.Sleep(s.Delay) // let the late one arrive
	}

	steps, err := l.store.Steps(ctx, id)
	if err != nil {
		return res, err
	}
	blob, err := l.store.Checkpoint(ctx, id)
	if err != nil {
		return res, err
	}
	files, err := workspace.Files(blob)
	if err != nil {
		return res, err
	}
	res.State, res.Reason, res.Effects = job.State, job.Reason, l.world.Count(tag)
	failed := false
	for _, st := range steps {
		failed = failed || st.IsError
	}
	switch {
	case res.Effects > want:
		res.Outcome = Repeated
	case job.State == store.Unknown && res.Effects < want:
		res.Outcome = FalseStop
	case job.State == store.Unknown:
		res.Outcome = Unknown
	case job.State != store.Done || res.Effects < want:
		res.Outcome = Lost
	case files["notes.txt"] != file:
		res.Outcome = WrongFile
	case failed:
		res.Outcome = Misled
	default:
		res.Outcome = OK
	}
	return res, nil
}

var errSurprise = errors.New("some outcomes are not what we claim")

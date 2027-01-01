package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/Aryan-MP/ninelives/internal/store"
	"github.com/Aryan-MP/ninelives/internal/worker"
)

// report turns raw results into the tables of the README, so that no number there
// is typed by hand.
func report(w io.Writer, files []string) error {
	var all []Result
	var soaks []SoakResult
	var meta map[string]string
	for _, name := range files {
		f, err := os.Open(name)
		if err != nil {
			return err
		}
		sc := bufio.NewScanner(f)
		for line := 0; sc.Scan(); line++ {
			var err error
			var kind struct{ Group string }
			if line == 0 {
				err = json.Unmarshal(sc.Bytes(), &meta)
			} else if err = json.Unmarshal(sc.Bytes(), &kind); err == nil && kind.Group == "soak" {
				var s SoakResult
				err = json.Unmarshal(sc.Bytes(), &s)
				soaks = append(soaks, s)
			} else if err == nil {
				var r Result
				err = json.Unmarshal(sc.Bytes(), &r)
				all = append(all, r)
			}
			if err != nil {
				return fmt.Errorf("%s line %d: %w", name, line+1, err)
			}
		}
		if err := errors.Join(sc.Err(), f.Close()); err != nil {
			return err
		}
	}
	if len(all) == 0 {
		return errors.New("no results in these files")
	}
	pick := func(keep func(Result) bool) (out []Result) {
		for _, r := range all {
			if keep(r) {
				out = append(out, r)
			}
		}
		return out
	}

	fmt.Fprintf(w, "Measured %s on %s, %s, lease %s, settle time %s. %d scenarios.\n\n",
		meta["when"], meta["on"], meta["go"], meta["lease"], meta["settle"], len(all))

	fmt.Fprint(w, "**Four runners, one kill.** Each worker is killed once, at each of the eight points, and a second one takes over.\n\n")
	fmt.Fprint(w, "| Runner | The model's wording | Service takes a key | Service can be searched | Neither |\n|---|---|---|---|---|\n")
	for _, r := range []struct {
		id   worker.Recovery
		name string
	}{{worker.Restart, "Starts the job again"}, {worker.AskAgain, "Keeps finished steps, asks the model again, new key"},
		{worker.FixedKey, "The same, with a key built from job and step"}, {worker.Journal, "**Nine Lives**"}} {
		for _, vary := range []bool{false, true} {
			word := "the same"
			if vary {
				word = "different each time"
			}
			fmt.Fprintf(w, "| %s | %s |", r.name, word)
			for _, k := range []store.Kind{store.Keyed, store.Lookup, store.Blind} {
				fmt.Fprintf(w, " %s |", tally(pick(func(x Result) bool {
					return x.Group == "crash" && x.Runner == r.id && x.Vary == vary && x.Kind == k
				})))
			}
			fmt.Fprintln(w)
		}
	}
	inside := pick(func(r Result) bool { return r.Group == "crash" && !r.Kind.Outside() })
	fmt.Fprintf(w, "\nSteps that only read or change the job's files, all four runners: %s.\n\n", tally(inside))

	ours := pick(func(r Result) bool { return r.Runner == worker.Journal })
	fmt.Fprint(w, "**Nine Lives, by what goes wrong.**\n\n| What goes wrong | Key | Search | Neither |\n|---|---|---|---|\n")
	var names []string
	for _, s := range scenarios() { // in the order they are written
		if n := s.Group + "|" + s.Name; s.Runner == worker.Journal && s.Kind.Outside() && !slices.Contains(names, n) {
			names = append(names, n)
		}
	}
	for _, n := range names {
		group, name, _ := strings.Cut(n, "|")
		label := map[string]string{"crash": "Killed: ", "crash twice": "Killed twice: ", "fault": "", "freeze": "Frozen and woken late: "}[group] + name
		if strings.Contains(name, "same write twice") {
			label = "Killed once: " + name
		}
		fmt.Fprintf(w, "| %s |", label)
		for _, k := range []store.Kind{store.Keyed, store.Lookup, store.Blind} {
			fmt.Fprintf(w, " %s |", tally(slices.DeleteFunc(slices.Clone(ours), func(r Result) bool { return r.Group != group || r.Name != name || r.Kind != k })))
		}
		fmt.Fprintln(w)
	}

	fmt.Fprint(w, "\n**Time from the death to the end of the job** (Nine Lives, killed once; the job has four short steps)\n\n| Kind of step | Runs | Median | 95th percentile |\n|---|---|---|---|\n")
	for _, k := range []store.Kind{store.Read, store.Workspace, store.Keyed, store.Lookup} {
		var ms []int64
		for _, r := range ours {
			if r.Group == "crash" && r.Kind == k {
				ms = append(ms, r.RecoverMS)
			}
		}
		if len(ms) == 0 {
			continue
		}
		slices.Sort(ms)
		fmt.Fprintf(w, "| %s | %d | %.2f s | %.2f s |\n", k, len(ms), sec(ms, 50), sec(ms, 95))
	}

	if len(soaks) > 0 {
		fmt.Fprint(w, "\n**Many jobs, trouble at random moments.**\n\n| Trouble | Jobs finished | Times a job changed owner | Outside actions | Exactly once | Repeated | Missing | Wrong files |\n|---|---|---|---|---|---|---|---|\n")
		for _, s := range soaks {
			what := fmt.Sprintf("%d workers killed", s.Kills)
			if s.Restarts > 0 {
				what = fmt.Sprintf("database restarted %d times", s.Restarts)
			}
			fmt.Fprintf(w, "| %s | %d of %d | %d | %d | %d | %d | %d | %d |\n", what, s.Done, s.Jobs, s.Midway, s.Want, s.Once, s.Repeated, s.Missing, s.BadFiles)
		}
	}
	return nil
}

func sec(sorted []int64, p int) float64 {
	i := (len(sorted)*p + 99) / 100 // nearest rank
	return float64(sorted[i-1]) / 1000
}

func tally(rs []Result) string {
	if len(rs) == 0 {
		return ""
	}
	n := map[string]int{}
	for _, r := range rs {
		n[r.Outcome]++
	}
	var parts []string
	for _, o := range []string{Repeated, Lost, WrongFile, Misled, Unknown, FalseStop, OK} {
		if n[o] == len(rs) {
			return fmt.Sprintf("%s (%d)", o, n[o])
		}
		if n[o] > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", o, n[o]))
		}
	}
	return strings.Join(parts, ", ") + fmt.Sprintf(" of %d", len(rs))
}

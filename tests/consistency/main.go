//go:build unix

// Consistency checks the storage layer while parts of it fail.
//
// It starts three coordinators and six storage nodes, lets clients use them,
// and meanwhile kills and freezes processes, empties disks and cuts network
// connections. Every call is recorded. In the end it decides whether one
// correct store, which does one thing at a time, could have given all the
// answers (this is called linearizability).
//
// With -matching, the project's services run on that storage instead, and it
// checks what they promise: see Matching.
//
//	go run ./tests/consistency                       # 30 seconds
//	go run ./tests/consistency -matching             # needs the packages in requirements.txt
//	go run ./tests/consistency -seconds 300 -seed 7  # longer, with the same choices as another run
//	go run ./tests/consistency -judge calls.jsonl    # judge a recording again
//
// It uses only processes and folders of its own.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/anishathalye/porcupine"
)

type options struct {
	seconds      float64
	seed         uint64
	faults       string
	coordinators int
	lists        bool
	bin          string
	out          string
	matching     bool
	python       string
	services     string
	keep         bool
	limit        time.Duration
}

func main() {
	var o options
	flag.Float64Var(&o.seconds, "seconds", 30, "how long the clients work")
	flag.Uint64Var(&o.seed, "seed", 0, "makes the same random choices again (default: another one each time). Timing still differs")
	flag.StringVar(&o.faults, "faults", "all", "what may go wrong, separated by commas: "+strings.Join(faultNames(), ", "))
	flag.IntVar(&o.coordinators, "coordinators", 3, "3, or 1 for versions that have only one")
	flag.BoolVar(&o.lists, "lists", true, "also list records by status and page by page; false for versions that cannot")
	flag.StringVar(&o.bin, "bin", "", "a folder with other builds of coordinator and storage-node (default: build this version)")
	flag.StringVar(&o.out, "out", "artifacts/consistency", "where to keep the recording and the logs of a run with a problem")
	flag.BoolVar(&o.keep, "keep", false, "keep them also without a problem")
	flag.DurationVar(&o.limit, "limit", 30*time.Second, "how long to search for an order of the calls about one record")
	flag.BoolVar(&o.matching, "matching", false, "check the matching of requests and resources instead of the storage")
	flag.StringVar(&o.python, "python", "python3", "with -matching: the interpreter for the services")
	flag.StringVar(&o.services, "services", ".", "with -matching: the repository to run the services from")
	recording := flag.String("judge", "", "judge this recording instead of a run")
	flag.Parse()
	if flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}
	if *recording != "" {
		ops, err := load(*recording)
		if err != nil {
			fail(err)
		}
		if !report(os.Stdout, ops, o.limit, filepath.Dir(*recording)) {
			os.Exit(1)
		}
		return
	}
	if o.seed == 0 {
		o.seed = rand.Uint64N(1_000_000) + 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	good, err := run(ctx, o)
	if err != nil {
		fail(err)
	}
	if !good {
		os.Exit(1)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "the check itself failed:", err)
	os.Exit(2)
}

// run returns whether everything was right, and an error if it cannot tell.
func run(ctx context.Context, o options) (good bool, err error) {
	chosen, err := choose(o.faults, o.matching)
	if err != nil {
		return false, err
	}
	dir, err := os.MkdirTemp("", "consistency-")
	if err != nil {
		return false, err
	}
	defer func() {
		if good && !o.keep || ctx.Err() != nil {
			_ = os.RemoveAll(dir)
			return
		}
		what := "storage"
		if o.matching {
			what = "matching"
		}
		kept := filepath.Join(o.out, fmt.Sprintf("%s-%d", what, o.seed))
		if e := keep(dir, kept); e != nil {
			err = errors.Join(err, e)
		} else {
			fmt.Printf("Recording, faults and logs: %s\n", kept)
		}
	}()
	if o.bin == "" {
		o.bin = filepath.Join(dir, "bin")
		build := exec.CommandContext(ctx, "go", "build", "-o", o.bin+"/", "./cmd/coordinator", "./cmd/storage-node")
		build.Stdout, build.Stderr = os.Stderr, os.Stderr
		if err := build.Run(); err != nil {
			return false, fmt.Errorf("building: %w (run this in the root of the repository)", err)
		}
	}
	rnd := rand.New(rand.NewPCG(o.seed, 0))
	c, err := startCluster(ctx, o.bin, dir, o.coordinators)
	defer c.Close()
	if err != nil {
		return false, fmt.Errorf("starting: %w", err)
	}
	fmt.Printf("Seed %d: %.0f s, %d coordinators, %d storage nodes\n", o.seed, o.seconds, len(c.Coordinators), len(c.Nodes))

	diary, err := os.Create(filepath.Join(dir, "faults.txt"))
	if err != nil {
		return false, err
	}
	defer diary.Close()
	var m *Matching
	if o.matching {
		if m, err = startMatching(ctx, c, o.python, o.services); err != nil {
			return false, fmt.Errorf("starting the services: %w", err)
		}
	}
	w := newWorkload(c, rnd, o.lists)
	note := func(format string, args ...any) {
		fmt.Fprintf(io.MultiWriter(os.Stdout, diary), "%8.3f  %s\n", time.Since(w.history.began).Seconds(), fmt.Sprintf(format, args...))
	}
	working, cancel := context.WithTimeout(ctx, time.Duration(o.seconds*float64(time.Second)))
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		if m != nil {
			m.Run(working, o.seed)
		} else {
			w.Run(working, o.seed)
		}
	}()
	injector := &Injector{c: c, m: m, rnd: rnd, ctx: working, note: note}
	happened, wrong := injector.Run(chosen)
	<-stopped
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	fmt.Printf("Failures: %s\n", counted(happened))
	if wrong == nil {
		if wrong = c.await(ctx, time.Minute, c.Whole); wrong != nil {
			wrong = fmt.Errorf("a minute after the last failure, not every copy is back: %w", wrong)
		}
	}
	switch {
	case wrong != nil:
		good = false
	case m != nil:
		good, err = m.verdict(ctx, dir)
	default:
		wrong = w.Finish()
	}
	if err != nil {
		return false, err
	}
	if m == nil {
		if err := save(filepath.Join(dir, "calls.jsonl"), w.history.ops); err != nil {
			return false, err
		}
		good = report(os.Stdout, w.history.ops, o.limit, dir)
		if text := w.unexpected(); text != "" {
			fmt.Println("WRONG:", text)
			good = false
		}
	}
	if wrong != nil {
		fmt.Println("WRONG:", wrong)
		good = false
	}
	if c.net.strangers > 0 {
		return false, fmt.Errorf("%d Raft connections did not say whose they are, so cuts did not work", c.net.strangers)
	}
	return good, nil
}

func choose(names string, matching bool) ([]fault, error) {
	all := faults
	if matching { // twice, so that they make up a third
		all = slices.Concat(faults, matcherFaults, matcherFaults)
	}
	if names == "all" {
		return all, nil
	}
	var chosen []fault
	for _, name := range strings.Split(names, ",") {
		i := slices.IndexFunc(all, func(f fault) bool { return f.name == name })
		if i < 0 {
			return nil, fmt.Errorf("there is no failure %q here", name)
		}
		chosen = append(chosen, all[i])
	}
	return chosen, nil
}

func counted(count map[string]int) string {
	var parts []string
	for _, name := range faultNames() {
		if count[name] > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", count[name], name))
		}
	}
	return strings.Join(parts, ", ")
}

// report judges the calls and prints the verdict. Pictures of what is wrong go
// into dir.
func report(out io.Writer, ops []Op, limit time.Duration, dir string) (good bool) {
	began := time.Now()
	findings := judge(ops, limit)
	calls, unanswered, open := 0, 0, 0
	for _, op := range ops {
		if calls++; op.unknown() {
			unanswered++
		}
	}
	good = true
	for _, f := range findings {
		open += f.Open
	}
	fmt.Fprintf(out, "%d answers about %d records, %d writes without an answer (%d of them still unclear). Judged in %v\n",
		calls-unanswered, len(findings), unanswered, open, time.Since(began).Round(time.Millisecond))
	for _, f := range findings {
		switch f.Result {
		case porcupine.Illegal:
			good = false
			fmt.Fprintf(out, "WRONG: %s: %s\n", f.Key, f.Why)
			for i, op := range f.Around {
				mark := "  "
				if i == len(f.Around)-1 {
					mark = "=>"
				}
				fmt.Fprintln(out, mark, op)
			}
			path := filepath.Join(dir, strings.ReplaceAll(f.Key, ":", "-")+".html")
			if err := porcupine.VisualizePath(model, f.info, path); err != nil {
				fmt.Fprintln(out, "no picture:", err)
			}
		case porcupine.Unknown:
			good = false
			fmt.Fprintf(out, "UNDECIDED: %s: no result after %v. Judge the recording again with a higher -limit\n", f.Key, limit)
		}
	}
	if good && len(findings) > 0 {
		fmt.Fprintln(out, "One correct store could have given every answer.")
	}
	return good && len(findings) > 0
}

// keep moves what helps to understand a problem out of the temporary folder.
func keep(dir, to string) error {
	if err := errors.Join(os.RemoveAll(to), os.MkdirAll(to, 0o755)); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue // disks and binaries
		}
		raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(to, entry.Name()), raw, 0o644); err != nil {
			return err
		}
	}
	return os.RemoveAll(dir)
}

// Command report runs the end-to-end benchmark suite and prints the results
// as a Markdown table, ready to paste into a plan.
//
//	go run ./bench/cmd/report                 # full size: 1M rows in 100 files
//	go run ./bench/cmd/report -size small     # a quick run
//	go run ./bench/cmd/report -repeat 3            # median of three runs, on a busy machine
//	go run ./bench/cmd/report -profile load -cpuprofile cpu.out -memprofile mem.out
//	go run ./bench/cmd/report -profile recompute -trace trace.out
//	go run ./bench/cmd/report -repeat 5 -save bench/results   # keep the run, to compare later
//
// -save writes every sample of every step, with the commit and machine,
// as JSON (see bench.Record); go run ./bench/cmd/compare reads them.
// Progress goes to standard error; the report goes to standard output.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"

	"github.com/uhstray-io/stream/bench"
)

func main() { os.Exit(run()) }

// run runs the report and returns the exit code. It returns instead of
// exiting, so that its deferred cleanup always removes the working folder.
func run() int {
	sizeName := flag.String("size", "full", "small or full")
	rows := flag.Int("rows", 0, "override: page views in the initial load")
	files := flag.Int("files", 0, "override: files in the initial load")
	users := flag.Int("users", 0, "override: distinct users")
	updates := flag.Int("updates", 0, "override: incremental updates to measure")
	repeat := flag.Int("repeat", 1, "run the suite this many times and report the median of each figure")
	dir := flag.String("dir", "", "working folder (default: a new temporary folder, removed after)")
	profile := flag.String("profile", "", "step to profile: "+strings.Join(bench.Steps, ", "))
	cpu := flag.String("cpuprofile", "", "write a CPU profile of the -profile step")
	mem := flag.String("memprofile", "", "write an allocation profile of the -profile step (and FILE.base, for pprof -diff_base)")
	traceFile := flag.String("trace", "", "write an execution trace of the -profile step (go tool trace)")
	save := flag.String("save", "", "write the run as a JSON record into this folder (for example bench/results)")
	label := flag.String("label", "", "a word added to the saved record's name, such as the change being measured")
	flag.Parse()

	size := bench.Full
	if *sizeName == "small" {
		size = bench.Small
	}
	for _, o := range []struct {
		v   int
		dst *int
	}{{*rows, &size.Rows}, {*files, &size.Files}, {*users, &size.Users}, {*updates, &size.Updates}} {
		if o.v > 0 {
			*o.dst = o.v
		}
	}
	work, temp := *dir, *dir == ""
	if temp {
		d, err := os.MkdirTemp("", "stream-bench-")
		if err != nil {
			return fail(err)
		}
		defer os.RemoveAll(d)
		work = d
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	var reps []*bench.Report
	var err error
	for i := range max(*repeat, 1) {
		var rep *bench.Report
		runDir := filepath.Join(work, fmt.Sprintf("run%d", i+1))
		rep, err = bench.Suite(ctx, bench.Config{
			Size: size, Dir: runDir, Profile: *profile, CPUProfile: *cpu, MemProfile: *mem, Trace: *traceFile,
			Log: func(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...) },
		})
		if temp {
			os.RemoveAll(runDir) // keep one run's data on disk at a time
		}
		if rep != nil {
			reps = append(reps, rep)
		}
		if err != nil {
			break
		}
	}
	rep := bench.Median(reps)
	if rep != nil {
		rep.Markdown(os.Stdout)
	}
	if *save != "" && err == nil {
		rec, rerr := bench.NewRecord(reps, *label)
		var path string
		if rerr == nil {
			path, rerr = rec.Save(*save)
		}
		if rerr != nil {
			return fail(fmt.Errorf("save: %w", rerr))
		}
		fmt.Fprintln(os.Stderr, "saved", path)
	}
	if err != nil {
		return fail(err)
	}
	if err := rep.Failed(); err != nil {
		fmt.Fprintln(os.Stderr, "some checks failed")
		return 1
	}
	return 0
}

func fail(err error) int {
	fmt.Fprintln(os.Stderr, "report:", err)
	return 1
}

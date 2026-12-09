// Command replay runs the replay suite (package bench/replay) and prints a
// short report: input, batches, time per batch, rows in and out, the
// worst efficiency ratio, and PASS or FAIL.
//
//	go run ./bench/cmd/replay                      # small: a few seconds
//	go run ./bench/cmd/replay -size medium
//	go run ./bench/cmd/replay -size 1g             # about 1 GiB of input
//	go run ./bench/cmd/replay -size medium -update # rewrite the golden file
//	go run ./bench/cmd/replay -size medium -continuous
//
// With -continuous, one engine runs with a continuous trigger, as 'stream
// serve' does, while the batches are written back to back; only the final
// tables and the totals are checked.
//
// The run's folder is removed at the end unless -keep is given. A kept
// folder has a stream.yaml, so 'stream serve DIR' and 'stream show TABLE
// --dir DIR' open it.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/bench/replay"
)

func main() { os.Exit(run()) }

// run runs the suite and returns the exit code. It returns instead of
// exiting, so that its deferred cleanup always removes the run's folder.
func run() int {
	sizeName := flag.String("size", "small", "small, medium or 1g")
	dir := flag.String("dir", "", "run folder, empty or new (default: a new temporary folder)")
	keep := flag.Bool("keep", false, "keep the run folder")
	update := flag.Bool("update", false, "rewrite the golden file of the size")
	seed := flag.Uint64("seed", 1, "random seed; the golden files are for seed 1")
	verbose := flag.Bool("v", false, "print every batch (default: at most 40 lines)")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile of the whole run to this file")
	memProfile := flag.String("memprofile", "", "write a heap profile to this file after each fully checked batch (the last one is kept)")
	traceFile := flag.String("trace", "", "write an execution trace of the whole run to this file (go tool trace)")
	continuous := flag.Bool("continuous", false, "write the batches back to back while an engine with a continuous trigger picks them up; check the final tables only")
	flag.Parse()

	size, ok := replay.Sizes[*sizeName]
	if !ok {
		fmt.Fprintf(os.Stderr, "replay: unknown size %q (small, medium or 1g)\n", *sizeName)
		return 2
	}
	work := *dir
	if work == "" {
		d, err := os.MkdirTemp("", "stream-replay-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "replay:", err)
			return 1
		}
		work = d
	} else if abs, err := filepath.Abs(work); err == nil {
		work = abs
	}
	if !*keep {
		defer os.RemoveAll(work)
	}
	need := replay.EstimateBytes(size) * 4
	if free, ok := freeBytes(filepath.Dir(work)); ok && free < need+1<<30 {
		fmt.Fprintf(os.Stderr, "replay: %s has %s free; size %s needs about %s plus 1 GiB to spare\n",
			filepath.Dir(work), gib(free), size.Name, gib(need))
		return 1
	}

	if *cpuProfile != "" {
		stopProfile, err := startProfile(*cpuProfile, pprof.StartCPUProfile, pprof.StopCPUProfile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "replay:", err)
			return 1
		}
		defer stopProfile()
	}
	if *traceFile != "" {
		stopTrace, err := startProfile(*traceFile, trace.Start, trace.Stop)
		if err != nil {
			fmt.Fprintln(os.Stderr, "replay:", err)
			return 1
		}
		defer stopTrace()
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	fmt.Printf("replay %s, seed %d, in %s\n", size.Name, *seed, work)
	fmt.Println("batch  files     bytes  rows in  rows out  epochs  update ms     rows/s    work  max in  ratio  node          state written")
	every := 1
	if !*verbose {
		every = max(1, size.Slots/40)
	}
	if *continuous {
		fmt.Println("continuous: update ms is the time to write the batch; the engine runs on its own")
	}
	res, err := replay.Run(ctx, replay.Config{Size: size, Seed: *seed, Dir: work, Continuous: *continuous, Guard: func() error {
		if free, ok := freeBytes(work); ok && free < 1<<30 {
			return fmt.Errorf("stopped: only %s free on the disk of %s", gib(free), work)
		}
		return nil
	}, Log: func(s replay.BatchStat) {
		if s.Checked && *memProfile != "" {
			if err := writeHeap(*memProfile); err != nil {
				fmt.Fprintln(os.Stderr, "replay: heap profile:", err)
			}
		}
		if s.Batch%every == 0 || s.Restarted || s.Ratio() > 0.75 {
			printBatch(s)
		}
	}})
	if err != nil {
		// Say what the batches that ran found before the run stopped.
		if res != nil {
			fmt.Printf("stopped after %d batches; %d checks failed before\n", len(res.Batches), len(res.Failures))
			for _, f := range res.Failures {
				fmt.Println("FAIL:", f)
			}
		}
		fmt.Fprintln(os.Stderr, "replay:", err)
		return 1
	}
	report(res)

	failed := len(res.Failures) > 0
	for _, f := range res.Failures {
		fmt.Println("FAIL:", f)
	}
	path := replay.GoldenPath(filepath.Join("bench", "replay"), size.Name)
	switch want, exists, err := replay.ReadGolden(path); {
	case err != nil:
		fmt.Println("FAIL: golden:", err)
		failed = true
	case *update:
		if failed {
			fmt.Println("golden not written: the run failed")
		} else if err := replay.WriteGolden(path, res.Summary); err != nil {
			fmt.Println("FAIL: golden:", err)
			failed = true
		} else {
			fmt.Println("golden: wrote", path)
		}
	case !exists:
		fmt.Println("golden: none at", path, "(run from the repository root; -update writes it)")
	case want.Seed != *seed:
		fmt.Printf("golden: skipped, %s is for seed %d\n", path, want.Seed)
	default:
		if d := replay.DiffGolden(res.Summary, want); d != "" {
			fmt.Printf("FAIL: summary differs from %s:\n%s\n", path, d)
			failed = true
		} else {
			fmt.Println("golden: matches", path)
		}
	}
	if *keep {
		fmt.Println("kept:", work)
	}
	if failed {
		fmt.Println("FAIL")
		return 1
	}
	fmt.Println("PASS")
	return 0
}

// startProfile creates path and starts a profile or trace into it; the
// returned function stops it and closes the file.
func startProfile(path string, start func(io.Writer) error, stop func()) (func(), error) {
	fh, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	if err := start(fh); err != nil {
		fh.Close()
		return nil, err
	}
	return func() { stop(); fh.Close() }, nil
}

// writeHeap writes a heap profile of the live objects to path.
func writeHeap(path string) error {
	runtime.GC()
	fh, err := os.Create(path)
	if err != nil {
		return err
	}
	defer fh.Close()
	return pprof.Lookup("heap").WriteTo(fh, 0)
}

func printBatch(s replay.BatchStat) {
	rows := s.ViewRows + s.UserRows
	note := ""
	if s.Restarted {
		note += " (reopened)"
	}
	if s.Checked {
		note += " (checked)"
	}
	fmt.Printf("%5d  %5d  %8s  %7d  %8d  %6d  %9.1f  %9.0f  %6d  %6d  %5.3f  %-12s  %9s%s\n",
		s.Batch, s.Files, mib(s.Bytes), rows, s.RowsOut, s.Epochs, ms(s.Wall), perSec(rows, s.Wall), s.Work, s.MaxRowsIn, s.Ratio(), s.MaxNode, mib(s.StateBytes), note)
}

func report(res *replay.Result) {
	sum := res.Summary
	var walls []time.Duration
	for _, s := range res.Batches {
		if s.Files > 0 {
			walls = append(walls, s.Wall)
		}
	}
	slices.Sort(walls)
	fmt.Println()
	fmt.Printf("input       %s in %d files, %d rows, %d batches\n", gib(sum.InputBytes), sum.Files, sum.InputRows, sum.Batches)
	fmt.Printf("wall time   %s total, %s in updates (%.0f rows/s)\n", res.Wall.Round(time.Millisecond), res.Update.Round(time.Millisecond), perSec(sum.InputRows, res.Update))
	if len(walls) > 0 {
		fmt.Printf("per batch   median %.1f ms, fastest %.1f ms, slowest %.1f ms\n", ms(walls[len(walls)/2]), ms(walls[0]), ms(walls[len(walls)-1]))
	}
	if w := res.Worst(); w.Work > 0 {
		fmt.Printf("efficiency  worst ratio %.3f at batch %d: node %s read %d rows, work %d\n", w.Ratio(), w.Batch, w.MaxNode, w.MaxRowsIn, w.Work)
	}
	var state []int64
	var stateTotal, work int64
	for _, s := range res.Batches {
		state = append(state, s.StateBytes)
		stateTotal += s.StateBytes
		work += s.Work
	}
	slices.Sort(state)
	if len(state) > 0 && work > 0 {
		fmt.Printf("state       %s written to checkpoints, %.0f bytes per row of work; per batch median %s, largest %s\n",
			gib(stateTotal), float64(stateTotal)/float64(work), mib(state[len(state)/2]), mib(state[len(state)-1]))
	}
	fmt.Printf("lake        peak %s\n", gib(res.PeakLake))
	var names []string
	for name, t := range sum.Tables {
		names = append(names, fmt.Sprintf("%s %d", name, t.Rows))
	}
	slices.Sort(names)
	fmt.Printf("tables      %s\n", strings.Join(names, ", "))
	costs(res)
}

// costs prints where the update time went, the CPU use and the heap: for
// the whole run, then for each quarter of the batches, so that growth
// over the run shows. The stage columns are shares of the update time;
// other is the time outside epochs (compiling, restoring after a
// restart). cpu/wall is the average number of busy cores.
func costs(res *replay.Result) {
	var all []replay.BatchStat
	var peak uint64
	for _, s := range res.Batches {
		if s.Files > 0 {
			all = append(all, s)
			peak = max(peak, s.PeakHeap)
		}
	}
	if len(all) == 0 {
		return
	}
	fmt.Printf("heap        peak %s during an update\n", mib(int64(peak)))
	fmt.Println()
	fmt.Print("batches      n  median ms  ms/1k rows")
	for _, name := range replay.StageNames {
		fmt.Printf(" %10s", name)
	}
	fmt.Println("      other  cpu/wall  gc cpu  peak heap")
	row := func(name string, ss []replay.BatchStat) {
		var walls, per []float64
		var stages [len(replay.StageNames)]time.Duration
		var wall, cpu, gc time.Duration
		var heap uint64
		for _, s := range ss {
			walls = append(walls, ms(s.Wall))
			if rows := s.ViewRows + s.UserRows; rows > 0 {
				per = append(per, ms(s.Wall)*1000/float64(rows))
			}
			for i, d := range s.Stages {
				stages[i] += d
			}
			wall, cpu, gc = wall+s.Wall, cpu+s.CPU, gc+s.GCCPU
			heap = max(heap, s.PeakHeap)
		}
		fmt.Printf("%-10s %3d  %9.1f  %10.2f", name, len(ss), median(walls), median(per))
		other := wall
		for _, d := range stages {
			fmt.Printf(" %9.1f%%", 100*d.Seconds()/wall.Seconds())
			other -= d
		}
		fmt.Printf(" %9.1f%%  %7.1fx  %5.1f%%  %9s\n", 100*other.Seconds()/wall.Seconds(),
			cpu.Seconds()/wall.Seconds(), 100*gc.Seconds()/max(cpu.Seconds(), 1e-9), mib(int64(heap)))
	}
	row("all", all)
	for q := range 4 {
		lo, hi := q*len(all)/4, (q+1)*len(all)/4
		if hi > lo {
			row(fmt.Sprintf("%d-%d", all[lo].Batch, all[hi-1].Batch), all[lo:hi])
		}
	}
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	v = slices.Clone(v)
	slices.Sort(v)
	return v[len(v)/2]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func perSec(rows int64, d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return float64(rows) / d.Seconds()
}

func mib(b int64) string { return fmt.Sprintf("%.1f MiB", float64(b)/(1<<20)) }

func gib(b int64) string {
	if b < 1<<30 {
		return mib(b)
	}
	return fmt.Sprintf("%.2f GiB", float64(b)/(1<<30))
}

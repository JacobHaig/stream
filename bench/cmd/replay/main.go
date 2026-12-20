// Command replay runs the replay suite (package bench/replay) and prints a
// short report: input, batches, time per batch, rows in and out, the
// worst efficiency ratio, and PASS or FAIL.
//
//	go run ./bench/cmd/replay                      # small: a few seconds
//	go run ./bench/cmd/replay -size medium
//	go run ./bench/cmd/replay -size 1g             # about 1 GiB of input
//	go run ./bench/cmd/replay -size medium -update # rewrite the golden file
//	go run ./bench/cmd/replay -size medium -continuous
//	go run ./bench/cmd/replay -size 1g -full       # the whole input in one load
//	go run ./bench/cmd/replay -size 1g -measure    # what each step and layer allocates
//
// With -continuous, one engine runs with a continuous trigger, as 'stream
// serve' does, while the batches are written back to back; only the final
// tables and the totals are checked.
//
// With -full, every file is delivered before the first update, so the
// engine loads the whole input at once. It must end in the same tables as
// a batched run of the same seed, which is checked against the same
// golden file; what it costs in memory is what differs, and the report
// says so.
//
// # Data
//
// Nothing is stored that the run does not need. Each file is generated
// just before the engine needs it and deleted once the update that read
// it has committed, so the input never piles up: at 1 GiB the input on
// disk is the few files in flight, not a gigabyte. By default the input
// does not touch the file system at all (-input mem); -input disk puts it
// in the run folder, which is what to use when comparing against a
// production-like read path. The run's folder is removed at the end,
// including after a failure and on Ctrl-C, unless -keep is given. A kept
// folder keeps its input files and has a stream.yaml, so 'stream serve
// DIR' and 'stream show TABLE --dir DIR' open it.
//
// # Memory
//
// Every run reports what it allocated, how many objects, per input row,
// and how the peak and live heap moved over the run. With -measure it
// also reports the allocations of each step of an epoch and of each layer
// of the pipeline. -measure runs the operators one at a time, which is
// what makes an operator's share its own, so a run with it measures
// memory and not speed.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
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
	"github.com/uhstray-io/stream/internal/memstat"
)

func main() { os.Exit(run()) }

// run runs the suite and returns the exit code. It returns instead of
// exiting, so that its deferred cleanup always removes the run's folder.
func run() int {
	sizeName := flag.String("size", "small", "small, medium, 1g or small-money")
	dir := flag.String("dir", "", "run folder, empty or new (default: a new temporary folder)")
	keep := flag.Bool("keep", false, "keep the run folder")
	update := flag.Bool("update", false, "rewrite the golden file of the size")
	seed := flag.Uint64("seed", 1, "random seed; the golden files are for seed 1")
	verbose := flag.Bool("v", false, "print every batch (default: at most 40 lines)")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile of the whole run to this file")
	memProfile := flag.String("memprofile", "", "write a heap profile to this file after each fully checked batch (the last one is kept)")
	traceFile := flag.String("trace", "", "write an execution trace of the whole run to this file (go tool trace)")
	continuous := flag.Bool("continuous", false, "write the batches back to back while an engine with a continuous trigger picks them up; check the final tables only")
	full := flag.Bool("full", false, "deliver every file before the first update, so the engine loads the whole input at once")
	input := flag.String("input", "mem", "where the input files go: mem (out of the file system), disk, or a storage URL")
	keepInput := flag.Bool("keep-input", false, "keep each input file after the engine has read it (the default deletes it, so the input never piles up)")
	measure := flag.Bool("measure", false, "count what each step and operator allocates; this runs the operators one at a time, so it measures memory, not speed")
	memoryLimit := flag.Int64("memory-limit", 0, "bytes of memory the engine may hold (engine.MemoryLimit); above 0 the state of the joins goes on local disk (engine.StateOnDisk). 0, the default, is no limit and keeps it in Go maps")
	jsonOut := flag.String("json", "", "write the run's figures to this file as JSON, for a series that compares two runs")
	flag.Parse()

	size, ok := replay.Sizes[*sizeName]
	if !ok {
		fmt.Fprintf(os.Stderr, "replay: unknown size %q (small, medium, 1g or small-money)\n", *sizeName)
		return 2
	}
	if *update && (*full || *continuous) {
		fmt.Fprintln(os.Stderr, "replay: -update needs a batched run: the golden file records how many batches it took")
		return 2
	}
	if *full && *continuous {
		fmt.Fprintln(os.Stderr, "replay: -full and -continuous are two different ways to deliver; pick one")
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
	// A kept folder is one the stream command can open, so its input
	// must be real files that stay.
	landing, err := landingURL(*input, work, *keep)
	if err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
		return 2
	}
	keepFiles := *keepInput || *keep
	// The lake is on disk whatever the input does. Input files are
	// deleted as they are read, so they need room only when they are
	// kept, or when a full load delivers them all before the update.
	need := replay.EstimateBytes(size) * 3
	if landing == "" && (keepFiles || *full) {
		need += replay.EstimateBytes(size)
	}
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
	res, err := replay.Run(ctx, replay.Config{Size: size, Seed: *seed, Dir: work,
		Landing: landing, KeepInput: keepFiles, Full: *full, Measure: *measure, MemoryLimit: *memoryLimit,
		Continuous: *continuous, Guard: func() error {
			if free, found := freeBytes(work); found && free < 1<<30 {
				return fmt.Errorf("stopped: only %s free on the disk of %s", gib(free), work)
			}
			return nil
		}, Log: func(batchStat replay.BatchStat) {
			if batchStat.Checked && *memProfile != "" {
				if err := writeHeap(*memProfile); err != nil {
					fmt.Fprintln(os.Stderr, "replay: heap profile:", err)
				}
			}
			if batchStat.Batch%every == 0 || batchStat.Restarted || batchStat.Ratio() > 0.75 {
				printBatch(batchStat)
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
	if *jsonOut != "" {
		if err := writeRunJSON(*jsonOut, res, work, *memoryLimit); err != nil {
			fmt.Fprintln(os.Stderr, "replay: json:", err)
			return 1
		}
		fmt.Println("json:", *jsonOut)
	}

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
		got := res.Summary
		if *full {
			// A full load delivers the same files in one update, so
			// every number but the count of updates must match.
			fmt.Printf("golden: a full load took %d update(s) instead of %d batches; every other number must match\n",
				got.Batches, want.Batches)
			got.Batches = want.Batches
		}
		if diff := replay.DiffGolden(got, want); diff != "" {
			fmt.Printf("FAIL: summary differs from %s:\n%s\n", path, diff)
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

// landingURL turns the -input flag into the landing location: "" for the
// run folder, or a storage URL. "mem" keeps the input out of the file
// system, which a kept run cannot use, because the stream command that
// opens the kept folder is another process.
func landingURL(input, work string, keep bool) (string, error) {
	switch input {
	case "disk":
		return "", nil
	case "mem":
		if keep {
			return "", nil
		}
		return "mem://" + filepath.Base(work) + "/landing", nil
	case "":
		return "", fmt.Errorf("-input needs a value: mem, disk or a storage URL")
	}
	return input, nil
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
	where := "the run folder"
	if res.InputOn != "" && strings.Contains(res.InputOn, "://") {
		where = res.InputOn
	}
	fmt.Printf("lake        peak %s\n", gib(res.PeakLake))
	fmt.Printf("disk        peak %s in the run folder, %s in it when the run ended (removed unless -keep)\n", gib(res.PeakDisk), gib(res.DiskAfter))
	fmt.Printf("input       peak %s held at once in %s, of %s delivered\n", gib(res.PeakInput), where, gib(sum.InputBytes))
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
	memory(all)
}

// memory prints what the run allocated: the whole run, then per step of
// an epoch and per layer of the pipeline, with the figure that answers
// whether the engine thrashes â€” bytes and objects allocated per input
// row, and whether it stays flat as the tables grow.
//
// The per-step and per-layer lines need -measure; without it only the
// totals are known, which cost nothing to read.
func memory(all []replay.BatchStat) {
	var rows, allocBytes, allocObjects, stageBytes uint64
	var cycles uint64
	var live uint64
	for _, batchStat := range all {
		rows += uint64(batchStat.ViewRows + batchStat.UserRows)
		allocBytes += batchStat.AllocBytes
		allocObjects += batchStat.AllocObjects
		cycles += batchStat.GCCycles
		live = batchStat.LiveHeap
		for _, stageAlloc := range batchStat.StageBytes {
			stageBytes += stageAlloc
		}
	}
	if rows == 0 {
		return
	}
	fmt.Println()
	fmt.Printf("allocated   %s in %s objects over the run: %.0f bytes and %.2f objects per input row\n",
		gib(int64(allocBytes)), count(allocObjects), float64(allocBytes)/float64(rows), float64(allocObjects)/float64(rows))
	fmt.Printf("collector   %d cycles during the updates; live heap %s after the last one\n", cycles, mib(int64(live)))
	// Whether the cost per row stays flat as the tables grow is the
	// question a run answers without -measure.
	fmt.Println()
	fmt.Println("quarter          rows   B/row   obj/row   peak heap   live heap")
	for q := range 4 {
		quarterStart, quarterEnd := q*len(all)/4, (q+1)*len(all)/4
		if quarterEnd <= quarterStart {
			continue
		}
		var quarterRows, quarterBytes, quarterObjects, peak uint64
		for _, batchStat := range all[quarterStart:quarterEnd] {
			quarterRows += uint64(batchStat.ViewRows + batchStat.UserRows)
			quarterBytes, quarterObjects = quarterBytes+batchStat.AllocBytes, quarterObjects+batchStat.AllocObjects
			peak = max(peak, batchStat.PeakHeap)
		}
		if quarterRows == 0 {
			continue
		}
		fmt.Printf("%-10s %10d %7.0f %9.2f %11s %11s\n",
			fmt.Sprintf("%d-%d", all[quarterStart].Batch, all[quarterEnd-1].Batch), quarterRows,
			float64(quarterBytes)/float64(quarterRows), float64(quarterObjects)/float64(quarterRows), mib(int64(peak)), mib(int64(all[quarterEnd-1].LiveHeap)))
	}

	if stageBytes == 0 {
		fmt.Println()
		fmt.Println("(allocations per step and per layer need -measure)")
		return
	}

	fmt.Println()
	fmt.Println("-measure ran the operators one at a time, so the times above are not this run's speed.")
	fmt.Println("A step or operator that allocated less than a span can report 0: the counters move a span at a time.")
	fmt.Println("step            alloc MiB   alloc objects   B/row   obj/row   share")
	for i, name := range replay.StageNames {
		var stepBytes, stepObjects uint64
		for _, batchStat := range all {
			stepBytes, stepObjects = stepBytes+batchStat.StageBytes[i], stepObjects+batchStat.StageObjects[i]
		}
		fmt.Printf("%-12s %12.1f %15s %7.0f %9.2f %6.1f%%\n", name, float64(stepBytes)/(1<<20), count(stepObjects),
			float64(stepBytes)/float64(rows), float64(stepObjects)/float64(rows), 100*float64(stepBytes)/float64(allocBytes))
	}
	other := allocBytes - stageBytes
	fmt.Printf("%-12s %12.1f %15s %7s %9s %6.1f%%\n", "outside", float64(other)/(1<<20), "-", "-", "-",
		100*float64(other)/float64(allocBytes))

	fmt.Println()
	fmt.Println("layer           alloc MiB   alloc objects    rows in   B/row in  obj/row in")
	for l := range replay.NumLayers {
		var layerBytes, layerObjects uint64
		var layerRowsIn int64
		for _, batchStat := range all {
			layerBytes, layerObjects, layerRowsIn = layerBytes+batchStat.LayerBytes[l], layerObjects+batchStat.LayerObjects[l], layerRowsIn+batchStat.LayerRowsIn[l]
		}
		if layerBytes == 0 && layerRowsIn == 0 {
			continue
		}
		perB, perO := 0.0, 0.0
		if layerRowsIn > 0 {
			perB, perO = float64(layerBytes)/float64(layerRowsIn), float64(layerObjects)/float64(layerRowsIn)
		}
		fmt.Printf("%-14s %10.1f %15s %10d %10.0f %11.2f\n",
			replay.Layer(l), float64(layerBytes)/(1<<20), count(layerObjects), layerRowsIn, perB, perO)
	}
}

// count writes a number of objects short: 1234567 as "1.23M".
func count(objects uint64) string {
	switch {
	case objects >= 1e9:
		return fmt.Sprintf("%.2fG", float64(objects)/1e9)
	case objects >= 1e6:
		return fmt.Sprintf("%.2fM", float64(objects)/1e6)
	case objects >= 1e3:
		return fmt.Sprintf("%.2fk", float64(objects)/1e3)
	}
	return fmt.Sprintf("%d", objects)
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

// runJSON is what -json writes: the figures a series compares between a
// run that keeps its keyed state in memory and one that keeps it on disk.
// It holds the output's checksums too, so a series can show that the two
// backends built the same tables and not only that one was faster.
type runJSON struct {
	Size           string                     `json:"size"`
	Seed           uint64                     `json:"seed"`
	EngineLimit    int64                      `json:"engine_limit_bytes"`
	Backend        string                     `json:"backend"`
	WallMS         int64                      `json:"wall_ms"`
	UpdateMS       int64                      `json:"update_ms"`
	InputRows      int64                      `json:"input_rows"`
	RowsPerSec     float64                    `json:"input_rows_per_second"`
	PeakRSS        int64                      `json:"peak_rss_bytes"`
	RSSOverLimit   float64                    `json:"peak_rss_over_engine_limit"`
	StateDisk      int64                      `json:"state_disk_bytes"`
	StateOverLimit float64                    `json:"state_over_engine_limit"`
	RunFiles       int                        `json:"state_run_files"`
	DiskAfter      int64                      `json:"run_folder_bytes"`
	Tables         map[string]replay.TableSum `json:"tables"`
}

// writeRunJSON writes the run's figures. The resident set is the whole
// process's peak as the operating system reports it, which is the figure a
// limit has to be judged against: the limit is for what the engine holds,
// and the collector decides what the process holds.
func writeRunJSON(path string, res *replay.Result, work string, limit int64) error {
	_, peak := memstat.Resident()
	stateBytes, runFiles := treeBytes(filepath.Join(work, "lake", "state"))
	var update time.Duration
	for _, batchStat := range res.Batches {
		update += batchStat.Wall
	}
	backend := "memory"
	if limit > 0 {
		backend = "spine"
	}
	out := runJSON{
		Size: res.Summary.Size, Seed: res.Summary.Seed, EngineLimit: limit, Backend: backend,
		WallMS: res.Wall.Milliseconds(), UpdateMS: update.Milliseconds(),
		InputRows: res.Summary.InputRows, PeakRSS: peak,
		StateDisk: stateBytes, RunFiles: runFiles,
		DiskAfter: res.DiskAfter, Tables: res.Summary.Tables,
	}
	if update > 0 {
		out.RowsPerSec = float64(res.Summary.InputRows) / update.Seconds()
	}
	if limit > 0 {
		out.RSSOverLimit = float64(peak) / float64(limit)
		out.StateOverLimit = float64(stateBytes) / float64(limit)
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	return errors.Join(encoder.Encode(out), file.Close())
}

// treeBytes returns the bytes a directory tree holds and how many of its
// files are spine runs.
func treeBytes(dir string) (bytes int64, runs int) {
	filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return nil
		}
		if info, err := entry.Info(); err == nil {
			bytes += info.Size()
		}
		if strings.HasSuffix(entry.Name(), ".run") {
			runs++
		}
		return nil
	})
	return bytes, runs
}

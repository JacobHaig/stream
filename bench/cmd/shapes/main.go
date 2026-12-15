// Command shapes ingests the same rows arranged in different shapes and
// says where each shape slows down and why.
//
//	go run ./bench/cmd/shapes                      # 100k rows, nothing on disk
//	go run ./bench/cmd/shapes -rows 1000000
//	go run ./bench/cmd/shapes -format csv -width 256
//	go run ./bench/cmd/shapes -store disk -source disk -keep
//	go run ./bench/cmd/shapes -shapes "1 file,100k files" -runs 5
//	go run ./bench/cmd/shapes -json out.json       # to diff between commits
//
// The input is made up as it is read and never stored (see package
// bench/shapes). The tables and the checkpoints go in memory unless
// -store disk is given, and the run folder is removed at the end, on
// success, on an error and on Ctrl-C, unless -keep is given.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/uhstray-io/stream/bench/shapes"
)

func main() { os.Exit(run()) }

// run runs the matrix and returns the exit code. It returns instead of
// exiting, so that its deferred cleanup always removes the run's folder.
func run() int {
	rows := flag.Int("rows", 100_000, "total rows every shape ingests")
	files := flag.Int("files", 0, "run one shape of this many files instead of the matrix")
	perFile := flag.Int("rows-per-file", 0, "rows in each file of the single shape (default: rows/files)")
	epochs := flag.Int("epochs", 1, "epochs the single shape's files arrive in")
	width := flag.Int("width", shapes.DefaultWidth, "bytes per row")
	format := flag.String("format", "json", "json (JSON Lines) or csv")
	store := flag.String("store", "mem", "where the tables and checkpoints go: mem or disk")
	source := flag.String("source", "mem", "where the input comes from: mem (made up as it is read), disk (written to a folder first) or s3 (written to an in-process fake S3 server)")
	only := flag.String("shapes", "", "run only the shapes whose name holds one of these words, comma separated")
	runs := flag.Int("runs", 1, "runs of each shape; the table shows the median and the spread")
	maxEpochs := flag.Int("max-epochs", 2000, "epochs to really run before a shape is sampled and extrapolated; 0 runs them all")
	alloc := flag.Bool("alloc", true, "run each shape a second time with allocation counting on")
	dir := flag.String("dir", "", "run folder, empty or new (default: a new temporary folder)")
	partition := flag.Int("partition", 0, "files per landing folder, the way a lake lands a day at a time; 0 is one flat folder (written and s3 sources only)")
	keep := flag.Bool("keep", false, "keep the run folder")
	jsonOut := flag.String("json", "", "also write the report as JSON to this file ('-' for standard output)")
	flag.Parse()

	chosenFormat, err := parseFormat(*format)
	if err != nil {
		fmt.Fprintln(os.Stderr, "shapes:", err)
		return 2
	}
	chosenStore, err := parseStore(*store)
	if err != nil {
		fmt.Fprintln(os.Stderr, "shapes:", err)
		return 2
	}
	src, err := parseSource(*source)
	if err != nil {
		fmt.Fprintln(os.Stderr, "shapes:", err)
		return 2
	}
	if *runs < 1 {
		*runs = 1
	}

	work := *dir
	if work == "" {
		tempDir, err := os.MkdirTemp("", "stream-shapes-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "shapes:", err)
			return 1
		}
		work = tempDir
	} else if abs, err := filepath.Abs(work); err == nil {
		work = abs
	}
	if !*keep {
		defer os.RemoveAll(work)
	}
	// The run folder is removed on Ctrl-C too: the signal cancels the
	// context, Run stops, and the deferred removal happens on the way out.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Only a disk store or a written source needs room; a memory run
	// still gets the check, because it writes the report there.
	if need := diskNeeded(*rows, *width, chosenStore, src); need > 0 {
		if free, found := freeBytes(filepath.Dir(work)); found && free < need+1<<30 {
			fmt.Fprintf(os.Stderr, "shapes: %s has %s free; this run needs about %s plus 1 GiB to spare\n",
				filepath.Dir(work), mib(free), mib(need))
			return 1
		}
	}

	matrix, err := chooseShapes(*rows, *files, *perFile, *epochs, *only)
	if err != nil {
		fmt.Fprintln(os.Stderr, "shapes:", err)
		return 2
	}
	rep := &shapes.Report{Rows: *rows, Width: *width, Format: chosenFormat, Store: chosenStore, Source: src, Seed: 1,
		Procs: runtime.GOMAXPROCS(0), ClockTick: shapes.ClockTick().String(), Runs: *runs}

	fmt.Printf("shapes: %d shapes, %d rows each, %d run(s) a shape, in %s\n", len(matrix), *rows, *runs, work)
	for _, shape := range matrix {
		var got []shapes.Result
		for i := range *runs {
			opts := shapes.Options{Shape: shape, Seed: 1, Width: *width, Format: chosenFormat, Store: chosenStore, Source: src,
				Dir: filepath.Join(work, fmt.Sprintf("%s-%d", safeName(shape.Name), i)), MaxEpochs: *maxEpochs, Partition: *partition}
			res, err := shapes.Run(ctx, opts)
			if err != nil {
				fmt.Fprintf(os.Stderr, "shapes: %s: %v\n", shape.Name, err)
				return 1
			}
			if res.Rows != int64(shape.TotalRows()) && !res.Extrapolated {
				fmt.Fprintf(os.Stderr, "shapes: %s took in %d rows, want %d\n", shape.Name, res.Rows, shape.TotalRows())
				return 1
			}
			got = append(got, res)
			if !*keep {
				os.RemoveAll(opts.Dir)
			}
		}
		med := shapes.Median(got)
		fastest, slowest := shapes.Spread(got)
		if *alloc {
			opts := shapes.Options{Shape: shape, Seed: 1, Width: *width, Format: chosenFormat, Store: chosenStore, Source: src,
				Dir: filepath.Join(work, safeName(shape.Name)+"-alloc"), MaxEpochs: *maxEpochs, Alloc: true, Partition: *partition}
			allocRun, err := shapes.Run(ctx, opts)
			if err != nil {
				fmt.Fprintf(os.Stderr, "shapes: %s (allocations): %v\n", shape.Name, err)
				return 1
			}
			// Only the allocation figures come from that run: it sets the
			// graph's parallelism to 1, so its time is not the time.
			med.AllocBytes, med.AllocObjects = allocRun.AllocBytes, allocRun.AllocObjects
			if !*keep {
				os.RemoveAll(opts.Dir)
			}
		}
		rep.Results = append(rep.Results, med)
		fmt.Printf("  %-30s %8.1f ms  (%d run(s): %.1f to %.1f ms)\n", shape.Name, msOf(med.Wall), len(got), msOf(fastest), msOf(slowest))
		if ctx.Err() != nil {
			fmt.Fprintln(os.Stderr, "shapes: stopped")
			return 1
		}
	}
	rep.Fit = shapes.FitCosts(rep.Results)
	var finished []shapes.Result
	for _, result := range rep.Results {
		if !result.Extrapolated {
			finished = append(finished, result)
		}
	}
	rep.FitMeasured = shapes.FitCosts(finished)
	rep.Notes = notes(rep, *alloc)

	fmt.Println()
	rep.WriteTable(os.Stdout)
	fmt.Println("\nwhere each shape slows down")
	fmt.Print(rep.Limiters())

	if *jsonOut != "" {
		output := os.Stdout
		if *jsonOut != "-" {
			file, err := os.Create(*jsonOut)
			if err != nil {
				fmt.Fprintln(os.Stderr, "shapes:", err)
				return 1
			}
			defer file.Close()
			output = file
		}
		if err := rep.WriteJSON(output); err != nil {
			fmt.Fprintln(os.Stderr, "shapes:", err)
			return 1
		}
	}
	if *keep {
		fmt.Println("kept:", work)
	}
	return 0
}

// chooseShapes returns the shapes to run: the single shape the -files
// flags describe, else the matrix, filtered by -shapes.
func chooseShapes(rows, files, perFile, epochs int, only string) ([]shapes.Shape, error) {
	if files > 0 {
		if perFile <= 0 {
			if rows%files != 0 {
				return nil, fmt.Errorf("%d rows do not divide into %d files; give -rows-per-file", rows, files)
			}
			perFile = rows / files
		}
		name := fmt.Sprintf("%d files x %d rows, %d epochs", files, perFile, max(epochs, 1))
		return []shapes.Shape{{Name: name, Files: files, RowsPerFile: perFile, Epochs: max(epochs, 1)}}, nil
	}
	all := shapes.Matrix(rows)
	if len(all) == 0 {
		return nil, fmt.Errorf("no shape divides %d rows; try a round number", rows)
	}
	var words []string
	for _, word := range strings.Split(only, ",") {
		if word = strings.TrimSpace(word); word != "" {
			words = append(words, word)
		}
	}
	return shapes.Select(all, words)
}

// notes are the things a reader has to know to believe the table.
func notes(report *shapes.Report, alloc bool) []string {
	out := []string{
		"the engine counts a file source's fetching and decoding under \"plan\", " +
			"because that is where its Latest runs; the four source columns are the real split",
		"the source columns are sums over goroutines, so a column above 100% is proof that the work overlapped",
	}
	if alloc {
		out = append(out, "the allocation columns come from a second run with counting on, "+
			"which puts the graph's parallelism at 1; its time is not used")
	} else {
		out = append(out, "allocations were not measured (-alloc=false)")
	}
	if report.Store == "mem" {
		out = append(out, "the tables and the checkpoints were in memory: peak disk is what the run really wrote, and it is 0")
	}
	return out
}

func parseFormat(name string) (shapes.Format, error) {
	switch strings.ToLower(name) {
	case "json", "jsonl", "jsonlines":
		return shapes.JSONLines, nil
	case "csv":
		return shapes.CSV, nil
	}
	return "", fmt.Errorf("unknown format %q (json or csv)", name)
}

func parseStore(name string) (shapes.Store, error) {
	switch shapes.Store(strings.ToLower(name)) {
	case shapes.Memory:
		return shapes.Memory, nil
	case shapes.Disk:
		return shapes.Disk, nil
	}
	return "", fmt.Errorf("unknown store %q (mem or disk)", name)
}

func parseSource(name string) (shapes.Source, error) {
	switch shapes.Source(strings.ToLower(name)) {
	case shapes.Generated:
		return shapes.Generated, nil
	case shapes.Written:
		return shapes.Written, nil
	case shapes.ObjectStore:
		return shapes.ObjectStore, nil
	}
	return "", fmt.Errorf("unknown source %q (mem, disk or s3)", name)
}

// diskNeeded is about how many bytes one run puts on disk.
func diskNeeded(rows, width int, store shapes.Store, src shapes.Source) int64 {
	var bytes int64
	if src == shapes.Written {
		bytes += int64(rows) * int64(width)
	}
	if store == shapes.Disk {
		bytes += 4 * int64(rows) * int64(width) // tables, checkpoints and their history
	}
	return bytes
}

// safeName turns a shape name into a folder name.
func safeName(name string) string {
	keep := func(letter rune) rune {
		if letter >= 'a' && letter <= 'z' || letter >= 'A' && letter <= 'Z' || letter >= '0' && letter <= '9' {
			return letter
		}
		return '-'
	}
	return strings.Map(keep, name)
}

func msOf(duration time.Duration) float64 { return float64(duration.Microseconds()) / 1000 }

func mib(bytes int64) string {
	if bytes >= 1<<30 {
		return fmt.Sprintf("%.2f GiB", float64(bytes)/(1<<30))
	}
	return fmt.Sprintf("%.1f MiB", float64(bytes)/(1<<20))
}

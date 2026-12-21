// Command table-delta-copy runs a SQL pipeline whose tables have a Delta
// copy ('delta.copy' = 'true'), over three days of order events: new
// orders, then updates and cancellations. After each day it reads every
// copy back with stream's own Delta reader (source/delta), the way Spark,
// DuckDB or delta-rs would read it, and checks that it holds the rows of
// its table.
//
//	go run ./examples/table-delta-copy              # a new temporary folder, removed at the end
//	go run ./examples/table-delta-copy -keep        # keep that folder and say where it is
//	go run ./examples/table-delta-copy -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"embed"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/source/delta"
)

// project is the pipeline (the .sql files) and one folder of input per
// day, built into the program.
//
//go:embed *.sql days
var project embed.FS

// tables are the tables of the pipeline. Each has a Delta copy.
var tables = []string{"order_events", "orders", "order_history", "revenue_per_day", "statuses", "status_counts"}

func main() {
	dir := flag.String("dir", "", "project folder (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	os.Exit(start(os.Stdout, *dir, *keep))
}

// start runs the example in dir, or in a project folder under a new
// temporary folder that it removes at the end, unless keep is given. It
// returns the exit code instead of exiting, so that the removal also runs
// after an error and after Ctrl-C.
func start(out io.Writer, dir string, keep bool) int {
	if dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		dir = filepath.Join(tmp, "shop")
		if keep {
			defer fmt.Fprintln(out, "kept:", dir)
		} else {
			defer os.RemoveAll(tmp)
		}
		// run works inside the project folder, and Windows does not
		// remove the folder a program is in.
		if workDir, err := os.Getwd(); err == nil {
			defer os.Chdir(workDir)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, out, dir); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

// run is the whole example. The test calls it.
func run(ctx context.Context, out io.Writer, dir string) error {
	// 1. Make the project folder: the .sql files, and an empty landing/
	//    folder that each day's file is put in. The SQL names landing/
	//    with a relative path, so work inside the project folder.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	if err := os.CopyFS(dir, project); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(dir, "landing"), 0o755); err != nil {
		return err
	}
	if err := os.Chdir(dir); err != nil {
		return err
	}
	fmt.Fprintf(out, "Project folder: %s\n", dir)
	lake := filepath.Join(dir, "_lake")

	for day := 1; day <= 3; day++ {
		// 2. The day's order events arrive.
		events, err := project.ReadFile(fmt.Sprintf("days/%d/orders.jsonl", day))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "landing", fmt.Sprintf("day-%d.jsonl", day)), events, 0o644); err != nil {
			return err
		}

		// 3. Run the pipeline once: every table and its copy take the
		//    day's changes in the same epoch.
		pipeline := stream.NewPipeline("shop", stream.Storage(lake))
		if err := pipeline.LoadSQLDir(dir); err != nil {
			return err
		}
		pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
		if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
			return err
		}
		if err := pipelineEngine.Run(ctx); err != nil {
			return err
		}

		// 4. Read every copy back and compare it with its table.
		fmt.Fprintf(out, "\nDay %d:\n", day)
		for _, name := range tables {
			location := pipeline.TableLocation(name)
			snapshot, err := stream.ReadSnapshot(ctx, location)
			if err != nil {
				return err
			}
			copied, versions, err := readCopy(ctx, name, location+"_delta")
			if err != nil {
				return err
			}
			want := snapshot.Lines()
			if name == "status_counts" {
				// 'delta.copy.weights' = 'column': one row per distinct
				// row, with its count in _weight.
				want = withWeights(want)
			}
			if !slices.Equal(copied, want) {
				return fmt.Errorf("the copy of %s holds\n  %s\nand the table\n  %s", name, strings.Join(copied, "\n  "), strings.Join(want, "\n  "))
			}
			fmt.Fprintf(out, "  %-16s %d rows, the same in its Delta copy (%d Delta versions)\n", name, len(snapshot.Lines()), versions)
		}
	}

	// 5. Print the copies as they are now.
	for _, name := range []string{"orders", "revenue_per_day", "status_counts"} {
		copied, _, err := readCopy(ctx, name, filepath.Join(lake, name+"_delta"))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "\n%s_delta:\n", name)
		for _, line := range copied {
			fmt.Fprintf(out, "  %s\n", line)
		}
	}
	return nil
}

// readCopy reads a Delta table with stream's own Delta reader, as sorted
// lines in the form of Snapshot.Lines, and counts its Delta versions.
func readCopy(ctx context.Context, name, location string) ([]string, int, error) {
	source, err := delta.New(name, location, nil)
	if err != nil {
		return nil, 0, err
	}
	schema, err := source.Schema(ctx)
	if err != nil {
		return nil, 0, err
	}
	latest, err := source.Latest(ctx, nil)
	if err != nil {
		return nil, 0, err
	}
	batch, err := source.Read(ctx, nil, latest)
	if err != nil {
		return nil, 0, err
	}
	var lines []string
	for _, change := range batch.Rows {
		line := stream.Record{Row: change.Row, Schema: schema}.String()
		for range change.Weight {
			lines = append(lines, line)
		}
	}
	slices.Sort(lines)
	entries, err := os.ReadDir(filepath.Join(location, "_delta_log"))
	if err != nil {
		return nil, 0, err
	}
	// A version is a commit, <version>.json. A checkpoint and
	// _last_checkpoint are there too, and are not versions.
	versions := 0
	for _, entry := range entries {
		if digits, isCommit := strings.CutSuffix(entry.Name(), ".json"); isCommit && len(digits) == 20 {
			versions++
		}
	}
	return lines, versions, nil
}

// withWeights turns sorted lines with repeats into one line per distinct
// line with " _weight=<count>" added, as a copy in column mode holds them.
func withWeights(lines []string) []string {
	var out []string
	for index := 0; index < len(lines); {
		end := index
		for end < len(lines) && lines[end] == lines[index] {
			end++
		}
		out = append(out, fmt.Sprintf("%s _weight=%d", lines[index], end-index))
		index = end
	}
	return out
}

// newFolder returns the absolute path of dir. dir must be new or empty:
// the files of an earlier run were read already, and the example would
// have nothing to do.
func newFolder(dir string) (string, error) {
	if entries, _ := os.ReadDir(dir); len(entries) > 0 {
		return "", fmt.Errorf("folder %s is not empty: choose a new or empty folder", dir)
	}
	return filepath.Abs(dir)
}

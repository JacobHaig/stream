// Command run-incremental shows incremental updates. It runs a pipeline
// once, adds a file, and runs it again with a new engine: the second run
// reads only the new file and writes only the rows that change. A third
// run, with no new file, writes nothing.
//
//	go run ./examples/run-incremental              # a new temporary folder, removed at the end
//	go run ./examples/run-incremental -keep        # keep that folder and say where it is
//	go run ./examples/run-incremental -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// The input arrives in two files. The second one has one order of a new
// customer and one more order of customer 1.
const (
	firstFile = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
`
	secondFile = `{"order_id":104,"customer_id":3,"amount":50}
{"order_id":105,"customer_id":1,"amount":10}
`
)

// tables are the tables of the pipeline, in the order they are printed.
var tables = []string{"orders", "spend_per_customer"}

func main() {
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	os.Exit(start(os.Stdout, *dir, *keep))
}

// start runs the example in dir, or in a new temporary folder that it
// removes at the end, unless keep is given. It returns the exit code
// instead of exiting, so that the removal also runs after an error and
// after Ctrl-C.
func start(out io.Writer, dir string, keep bool) int {
	if dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		dir = tmp
		if keep {
			defer fmt.Fprintln(out, "kept:", tmp)
		} else {
			defer os.RemoveAll(tmp)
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
	// 1. Choose the folder that holds everything.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	landing := filepath.Join(dir, "landing", "orders")
	lake := filepath.Join(dir, "lake")

	// 2. Write the first file and run the pipeline. Everything is new.
	if err := writeFile(filepath.Join(landing, "1.jsonl"), firstFile); err != nil {
		return err
	}
	fmt.Fprintln(out, "\n== Run 1: the first file ==")
	before, err := readTables(ctx, lake)
	if err != nil {
		return err
	}
	if err := runOnce(ctx, out, lake, landing); err != nil {
		return err
	}
	if err := printChanges(ctx, out, lake, before); err != nil {
		return err
	}

	// 3. Write the second file and run again, with a new engine, as if the
	//    program had restarted. The checkpoints say that 1.jsonl was read,
	//    so only 2.jsonl is read. spend_per_customer is updated, not
	//    rebuilt: customer 1 changes, customer 3 is added, customer 2 is
	//    not touched.
	if err := writeFile(filepath.Join(landing, "2.jsonl"), secondFile); err != nil {
		return err
	}
	fmt.Fprintln(out, "\n== Run 2: one new file ==")
	before, err = readTables(ctx, lake)
	if err != nil {
		return err
	}
	if err := runOnce(ctx, out, lake, landing); err != nil {
		return err
	}
	if err := printChanges(ctx, out, lake, before); err != nil {
		return err
	}

	// 4. Run once more with no new file. There is nothing to read, so
	//    nothing is written.
	fmt.Fprintln(out, "\n== Run 3: no new file ==")
	before, err = readTables(ctx, lake)
	if err != nil {
		return err
	}
	if err := runOnce(ctx, out, lake, landing); err != nil {
		return err
	}
	return printChanges(ctx, out, lake, before)
}

// newPipeline defines the tables: every order, and the spend of each
// customer.
func newPipeline(lake, landing string) *stream.Pipeline {
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orders := pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON))
	spend := orders.GroupBy("customer_id").Agg(stream.Sum("amount").As("spent"))
	pipeline.MaterializedView("spend_per_customer", spend)
	return pipeline
}

// runOnce runs the pipeline with a new engine until it has processed the
// files that are there, and prints how many changes it wrote to each table.
func runOnce(ctx context.Context, out io.Writer, lake, landing string) error {
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(newPipeline(lake, landing), engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}
	status := pipelineEngine.Status()[0]
	fmt.Fprintf(out, "epochs: %d, changes written: %d\n", status.Epochs, status.Rows)
	return nil
}

// readTables reads every table, by name.
func readTables(ctx context.Context, lake string) (map[string]stream.Snapshot, error) {
	snapshots := map[string]stream.Snapshot{}
	for _, name := range tables {
		snapshot, err := stream.ReadSnapshot(ctx, stream.TableLocation(lake, name))
		if err != nil {
			return nil, err
		}
		snapshots[name] = snapshot
	}
	return snapshots, nil
}

// printChanges prints, for each table, the rows added (+) and removed (-)
// since before. An updated row is one of each.
func printChanges(ctx context.Context, out io.Writer, lake string, before map[string]stream.Snapshot) error {
	after, err := readTables(ctx, lake)
	if err != nil {
		return err
	}
	for _, name := range tables {
		added, removed := after[name].Changes(before[name])
		fmt.Fprintf(out, "  %s:\n", name)
		if len(added) == 0 && len(removed) == 0 {
			fmt.Fprintln(out, "    (no change)")
		}
		for _, line := range removed {
			fmt.Fprintf(out, "    - %s\n", line)
		}
		for _, line := range added {
			fmt.Fprintf(out, "    + %s\n", line)
		}
	}
	return nil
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

// writeFile writes one input file, and the folders above it.
func writeFile(path, content string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(content), 0o644)
}

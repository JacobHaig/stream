// Command run-checkpoints stops a pipeline in the middle of its input and
// starts it again. The checkpoints say what was read and written, so the
// second run continues where the first one stopped: every input row ends
// up in the table exactly once.
//
//	go run ./examples/run-checkpoints              # a new temporary folder, removed at the end
//	go run ./examples/run-checkpoints -keep        # keep that folder and say where it is
//	go run ./examples/run-checkpoints -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// files is the number of input files. Each holds one order.
const files = 6

// stopAfter is the number of epochs the first run commits before it is
// stopped.
const stopAfter = 3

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
	// 1. Choose the folder that holds everything, and write six files of
	//    one order each.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	landing := filepath.Join(dir, "landing", "orders")
	lake := filepath.Join(dir, "lake")
	checkpoints := filepath.Join(lake, "_checkpoints")
	for i := 1; i <= files; i++ {
		order := fmt.Sprintf(`{"order_id":%d,"amount":%d}`+"\n", 100+i, 10*i)
		if err := writeFile(filepath.Join(landing, fmt.Sprintf("%d.jsonl", i)), order); err != nil {
			return err
		}
	}

	// 2. Run 1: read one file per epoch (MaxFilesPerEpoch). An epoch is
	//    first planned (the engine writes down which files it will read),
	//    then run, then committed. Stop the run just after epoch 4 is
	//    planned: cancelling the context stops it before the commit, as a
	//    crash or a Ctrl-C would.
	fmt.Fprintf(out, "\n== Run 1: stopped while epoch %d runs ==\n", stopAfter+1)
	runCtx, stop := context.WithCancel(ctx)
	pipelineEngine := engine.New(
		engine.Checkpoints(checkpoints),
		engine.OnEvent(func(event engine.Event) {
			printEvent(out, event)
			if event.Type == engine.EventEpochPlanned && event.Epoch == stopAfter+1 {
				stop()
			}
		}),
	)
	pipeline := newPipeline(lake, landing)
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	err = pipelineEngine.Run(runCtx)
	stop()
	if !errors.Is(err, context.Canceled) {
		return fmt.Errorf("run 1 should have been stopped, got %v", err)
	}
	fmt.Fprintln(out, "The run was stopped.")
	if err := printState(ctx, out, checkpoints, pipeline); err != nil {
		return err
	}

	// 3. Run 2: a new engine, as after a restart, with the same
	//    checkpoints. It runs until every file is read. It does not read
	//    the files of run 1 again, and an epoch that run 1 planned but did
	//    not commit is run again first, with the same files: nothing is
	//    lost and nothing is written twice.
	fmt.Fprintln(out, "\n== Run 2: start again and finish ==")
	pipelineEngine = engine.New(
		engine.Checkpoints(checkpoints),
		engine.OnEvent(func(event engine.Event) { printEvent(out, event) }),
	)
	pipeline = newPipeline(lake, landing)
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}
	if err := printState(ctx, out, checkpoints, pipeline); err != nil {
		return err
	}

	// 4. Check that every order is in the table exactly once.
	table, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("orders"))
	if err != nil {
		return err
	}
	lines := table.Lines()
	if len(lines) != files || len(slices.Compact(slices.Clone(lines))) != files {
		return fmt.Errorf("want each of the %d orders once, got %q", files, lines)
	}
	fmt.Fprintf(out, "\nEach of the %d orders is in the table exactly once.\n", files)
	return nil
}

// newPipeline defines one streaming table that reads one file per epoch.
func newPipeline(lake, landing string) *stream.Pipeline {
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orderFiles := pipeline.ReadFiles("order_files", landing, stream.JSON, stream.MaxFilesPerEpoch(1))
	pipeline.StreamingTable("orders", orderFiles)
	return pipeline
}

// printEvent prints the events that show the epochs: planned, committed,
// and what a new run recovered.
func printEvent(out io.Writer, event engine.Event) {
	switch event.Type {
	case engine.EventRecovered:
		fmt.Fprintf(out, "  recovered: %s\n", event.Message)
	case engine.EventEpochPlanned:
		fmt.Fprintf(out, "  epoch %d planned\n", event.Epoch)
	case engine.EventEpochCommitted:
		for _, table := range event.Tables {
			fmt.Fprintf(out, "  epoch %d committed: %s +%d\n", event.Epoch, table.Name, table.Added)
		}
	}
}

// printState prints the pipeline's checkpoint (the last committed epoch,
// and an epoch planned but not committed) and the rows of the table.
func printState(ctx context.Context, out io.Writer, checkpoints string, pipeline *stream.Pipeline) error {
	checkpoint, err := engine.ReadCheckpoint(ctx, checkpoints, pipeline.Name())
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Checkpoint: last committed epoch %d\n", checkpoint.Epoch)
	if checkpoint.Pending {
		fmt.Fprintf(out, "            epoch %d was planned but not committed: the next run runs it again\n", checkpoint.PendingEpoch)
	}
	table, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("orders"))
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "orders:")
	for _, line := range table.Lines() {
		fmt.Fprintf(out, "  %s\n", line)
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

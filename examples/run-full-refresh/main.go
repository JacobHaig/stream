// Command run-full-refresh shows a full refresh. An edit renames a column
// of a stored table. The engine cannot apply that change to the stored
// rows, so the run stops and asks for a full refresh. A run with
// engine.FullRefresh then drops the tables and the checkpoints, and builds
// everything again from the beginning of the input files.
//
//	go run ./examples/run-full-refresh              # a new temporary folder, removed at the end
//	go run ./examples/run-full-refresh -keep        # keep that folder and say where it is
//	go run ./examples/run-full-refresh -dir ./demo  # uses ./demo (must be new or empty)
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
	"text/tabwriter"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// orders is the input: four orders of three customers.
const orders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
{"order_id":104,"customer_id":3,"amount":60}
`

func main() {
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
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
	// 1. Choose the folder that holds everything, and write the input.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	landing := filepath.Join(dir, "landing", "orders")
	lake := filepath.Join(dir, "lake")
	if err := writeFile(filepath.Join(landing, "1.jsonl"), orders); err != nil {
		return err
	}

	// 2. Run 1: the spend of each customer is in a column named "spent".
	fmt.Fprintln(out, "\n== Run 1: the column is named spent ==")
	pipeline := newPipeline(lake, landing, "spent")
	if _, err := runOnce(ctx, out, lake, pipeline); err != nil {
		return err
	}
	if err := printTable(ctx, out, pipeline); err != nil {
		return err
	}

	// 3. Run 2: the column is renamed to "total". The stored rows have a
	//    column "spent", and the engine does not rename stored data: a
	//    dropped, renamed or narrower column is a breaking change. The run
	//    writes nothing and fails with "full refresh needed".
	fmt.Fprintln(out, "\n== Run 2: the column is renamed to total ==")
	pipeline = newPipeline(lake, landing, "total")
	if _, err := runOnce(ctx, out, lake, pipeline); err != nil {
		fmt.Fprintf(out, "\nThe run stopped, as expected:\n  %v\n", err)
	} else {
		return fmt.Errorf("run 2 should have asked for a full refresh")
	}

	// 4. Run 3: the same pipeline, with engine.FullRefresh. The engine
	//    drops the tables and the checkpoints, then reads every input file
	//    again from the beginning. The table now has the column "total".
	fmt.Fprintln(out, "\n== Run 3: a full refresh ==")
	if _, err := runOnce(ctx, out, lake, pipeline, engine.FullRefresh()); err != nil {
		return err
	}
	return printTable(ctx, out, pipeline)
}

// newPipeline defines the tables: every order, and the spend of each
// customer in a column named spendColumn. The example edits that name.
func newPipeline(lake, landing, spendColumn string) *stream.Pipeline {
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orders := pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON))
	spend := orders.GroupBy("customer_id").Agg(stream.Sum("amount").As(spendColumn))
	pipeline.MaterializedView("spend_per_customer", spend)
	return pipeline
}

// runOnce runs the pipeline with a new engine until it has processed the
// files that are there, and prints the engine's decision for each table.
// opts are engine.FullRefresh, or nothing.
func runOnce(ctx context.Context, out io.Writer, lake string, pipeline *stream.Pipeline, opts ...engine.PipelineOption) (engine.Status, error) {
	// The engine's log is turned off: run 2 fails on purpose, and this
	// program prints the outcome of every run itself.
	pipelineEngine := engine.New(
		engine.Checkpoints(filepath.Join(lake, "_checkpoints")),
		engine.Logger(slog.New(slog.DiscardHandler)),
	)
	if err := pipelineEngine.Add(pipeline, engine.Triggered(), opts...); err != nil {
		return engine.Status{}, err
	}
	runErr := pipelineEngine.Run(ctx)
	status := pipelineEngine.Status()[0]
	fmt.Fprintln(out, "Decisions:")
	writer := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, table := range status.Tables {
		fmt.Fprintf(writer, "  %s\t%s\t%s\n", table.Name, table.Decision, table.Reason)
	}
	writer.Flush()
	fmt.Fprintf(out, "Changes written: %d\n", status.Rows)
	return status, runErr
}

// printTable prints the rows of spend_per_customer.
func printTable(ctx context.Context, out io.Writer, pipeline *stream.Pipeline) error {
	spend, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("spend_per_customer"))
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\nspend_per_customer:")
	for _, line := range spend.Lines() {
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

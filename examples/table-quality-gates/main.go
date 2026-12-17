// Command table-quality-gates shows a table that may not publish an epoch
// until its declared rules clear: a row-level rule that holds bad rows in
// a quarantine table, and a table-level gate that stops the update when
// the table would hold a key twice.
//
//	go run ./examples/table-quality-gates              # a new temporary folder, removed at the end
//	go run ./examples/table-quality-gates -keep        # keep that folder and say where it is
//	go run ./examples/table-quality-gates -dir ./demo  # uses ./demo (must be new or empty)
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

// firstBatch has one order with no customer: the quarantine rule holds it
// back. The other two orders have different ids, so the gate passes.
const firstBatch = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":null,"amount":40}
{"order_id":103,"customer_id":2,"amount":90}
`

// secondBatch repeats order 101: with it the table would hold that id
// twice, so the gate stops the epoch and nothing of it is published.
const secondBatch = `{"order_id":104,"customer_id":3,"amount":15}
{"order_id":101,"customer_id":4,"amount":200}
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
	// 1. Choose the folder that holds everything.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	landing := filepath.Join(dir, "landing", "orders")
	lake := filepath.Join(dir, "lake")

	// 2. Define the pipeline: one streaming table with two kinds of rule.
	//
	//    stream.Expect is about one row. With stream.Quarantine the row is
	//    kept out of the table and written to the table's quarantine
	//    table, with the names of the rules it broke.
	//
	//    stream.Gate is about the table the epoch leaves behind. Its rule
	//    is unique(columns) or a bound on row_count(). The engine measures
	//    it after the epoch is computed and before anything of the epoch is
	//    written, so a gate that does not hold under stream.Fail leaves
	//    every table at the version it already had.
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orders := pipeline.ReadFiles("order_files", landing, stream.JSON)
	pipeline.StreamingTable("orders", orders,
		stream.Expect("has_customer", "customer_id IS NOT NULL", stream.Quarantine),
		stream.Gate("one_per_order", "unique(order_id)", stream.Fail),
		stream.Gate("not_empty", "row_count() >= 1", stream.Warn))

	// 3. Run the first batch. The order with no customer is held back.
	if err := writeFile(filepath.Join(landing, "1.jsonl"), firstBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, lake, pipeline); err != nil {
		return err
	}
	before, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("orders"))
	if err != nil {
		return err
	}
	printRows(out, "orders (the order with no customer was held back):", before.Lines())

	// 4. The held rows are in the table's quarantine table, a sibling of
	//    the table, committed with the same epoch. Each row keeps the
	//    rules it broke in _rules, then the source, the file and the byte
	//    it was read from, then its own columns.
	held, err := stream.ReadSnapshot(ctx, engine.QuarantineLocation(pipeline.TableLocation("orders")))
	if err != nil {
		return err
	}
	printRows(out, "orders_quarantine:", held.Lines())

	// 5. Run the second batch, which repeats order 101. The gate measures
	//    the table the epoch would leave behind, sees the id twice, and
	//    refuses the epoch.
	if err := writeFile(filepath.Join(landing, "2.jsonl"), secondBatch); err != nil {
		return err
	}
	runErr := runOnce(ctx, lake, pipeline)
	if runErr == nil {
		return fmt.Errorf("the second run should have failed")
	}
	fmt.Fprintf(out, "\nThe second run failed:\n  %v\n", runErr)

	// 6. Nothing of the refused epoch was published: order 104, which
	//    breaks no rule, is not in the table either. The offsets still
	//    point before the batch, so fixing the input or the rule and
	//    running again reads the same files.
	after, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("orders"))
	if err != nil {
		return err
	}
	added, removed := after.Changes(before)
	fmt.Fprintf(out, "\nRows the refused epoch wrote: %d added, %d removed\n", len(added), len(removed))
	return nil
}

// runOnce processes the data available now with a fresh engine, as a new
// process would.
func runOnce(ctx context.Context, lake string, pipeline *stream.Pipeline) error {
	pipelineEngine := engine.New(
		engine.Checkpoints(filepath.Join(lake, "_checkpoints")),
		engine.Logger(slog.New(slog.DiscardHandler)),
	)
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	return pipelineEngine.Run(ctx)
}

// printRows prints lines under a title.
func printRows(out io.Writer, title string, lines []string) {
	fmt.Fprintf(out, "\n%s\n", title)
	for _, line := range lines {
		fmt.Fprintf(out, "  %s\n", line)
	}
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

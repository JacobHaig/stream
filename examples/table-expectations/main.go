// Command table-expectations shows the three kinds of data quality rules
// (expectations) on a table: warn keeps a bad row, drop leaves it out, and
// fail stops the update. It prints the counts of each rule, then shows that
// a failing row stops the run and writes nothing.
//
//	go run ./examples/table-expectations              # a new temporary folder, removed at the end
//	go run ./examples/table-expectations -keep        # keep that folder and say where it is
//	go run ./examples/table-expectations -dir ./demo  # uses ./demo (must be new or empty)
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

// firstBatch has an order with a large amount (the warn rule counts it but
// keeps it) and an order with a negative amount (the drop rule leaves it
// out). Every order has an id, so the fail rule passes.
const firstBatch = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":5000}
{"order_id":103,"customer_id":1,"amount":-10}
`

// secondBatch has an order with no id: the fail rule stops the update.
const secondBatch = `{"order_id":104,"customer_id":3,"amount":40}
{"order_id":null,"customer_id":3,"amount":60}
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

	// 2. Define the pipeline: one streaming table with three rules. A rule
	//    has a name, a condition that a good row meets (SQL text, or an
	//    expression such as stream.Col("amount").Gt(0)), and a policy:
	//
	//    - stream.Warn keeps the row and counts it as failed.
	//    - stream.Drop leaves the row out and counts it.
	//    - stream.Fail stops the update: nothing of it is written.
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orders := pipeline.ReadFiles("order_files", landing, stream.JSON)
	pipeline.StreamingTable("orders", orders,
		stream.Expect("amount_is_usual", "amount < 1000", stream.Warn),
		stream.Expect("amount_is_positive", stream.Col("amount").Gt(0), stream.Drop),
		stream.Expect("has_order_id", "order_id IS NOT NULL", stream.Fail))

	// 3. Write the first batch, run the pipeline once, and print the counts
	//    of each rule and the table.
	if err := writeFile(filepath.Join(landing, "1.jsonl"), firstBatch); err != nil {
		return err
	}
	pipelineEngine := newEngine(lake)
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}
	fmt.Fprintln(out, "\nRules after the first batch:")
	for _, table := range pipelineEngine.Status()[0].Tables {
		for _, rule := range table.Expectations {
			fmt.Fprintf(out, "  %-18s %-4s  %d passed, %d failed\n", rule.Name, rule.Policy, rule.Passed, rule.Failed)
		}
	}
	before, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("orders"))
	if err != nil {
		return err
	}
	printRows(out, "orders (the large order is kept, the negative one dropped):", before.Lines())

	// 4. Write the second batch, with an order that has no id, and run
	//    again. The fail rule stops the update, and the run returns its
	//    error.
	if err := writeFile(filepath.Join(landing, "2.jsonl"), secondBatch); err != nil {
		return err
	}
	pipelineEngine = newEngine(lake)
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	runErr := pipelineEngine.Run(ctx)
	if runErr == nil {
		return fmt.Errorf("the second run should have failed")
	}
	fmt.Fprintf(out, "\nThe second run failed:\n  %v\n", runErr)

	// 5. Nothing of the failed update was written: the good order 104 is
	//    not in the table either. The checkpoints still point before the
	//    batch: change the rule (to Drop, say) and run again, and the same
	//    files are read again. Input files must not change once written.
	after, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("orders"))
	if err != nil {
		return err
	}
	added, removed := after.Changes(before)
	fmt.Fprintf(out, "\nRows the failed run wrote: %d added, %d removed\n", len(added), len(removed))
	return nil
}

// newEngine returns an engine that keeps its checkpoints in the lake. Its
// log is turned off: the second run fails on purpose, and this program
// prints the outcome itself.
func newEngine(lake string) *engine.Engine {
	return engine.New(
		engine.Checkpoints(filepath.Join(lake, "_checkpoints")),
		engine.Logger(slog.New(slog.DiscardHandler)),
	)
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

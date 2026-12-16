// Command run-definition-change edits a table's query between two runs. The
// engine sees that the definition changed, computes the table again from
// its inputs, and writes only the rows that differ from what is stored
// ("recompute by difference"). A second table with the same edit and the
// refresh policy new_data_only keeps its stored rows, and applies the new
// query to new data only.
//
//	go run ./examples/run-definition-change              # a new temporary folder, removed at the end
//	go run ./examples/run-definition-change -keep        # keep that folder and say where it is
//	go run ./examples/run-definition-change -dir ./demo  # uses ./demo (must be new or empty)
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

// The input arrives in two files, one before the edit and one after.
const (
	firstFile = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
{"order_id":104,"customer_id":3,"amount":60}
`
	secondFile = `{"order_id":105,"customer_id":2,"amount":70}
{"order_id":106,"customer_id":3,"amount":150}
`
)

// tables are the tables of the pipeline, in the order they are printed.
var tables = []string{"orders", "big_orders", "big_orders_kept", "big_order_count"}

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

	// 2. Run 1: write the first file, and run the pipeline with a big
	//    order being 50 or more.
	if err := writeFile(filepath.Join(landing, "1.jsonl"), firstFile); err != nil {
		return err
	}
	fmt.Fprintln(out, "\n== Run 1: a big order is 50 or more ==")
	if err := runOnce(ctx, out, lake, newPipeline(lake, landing, 50)); err != nil {
		return err
	}

	// 3. Run 2: edit the query, so that a big order is 100 or more. No new
	//    file arrives.
	//
	//    - big_orders has the default refresh policy, recompute: the engine
	//      computes it again from orders, compares the result with what is
	//      stored, and writes only the difference. The orders of 80 and 60
	//      are removed; the order of 120 is not written again.
	//    - big_orders_kept has the refresh policy new_data_only: its stored
	//      rows stay. The new query applies to new orders only.
	//    - big_order_count reads big_orders, so it is computed again too.
	//    - orders did not change, and there is no new file: it writes
	//      nothing.
	fmt.Fprintln(out, "\n== Run 2: the query is edited, a big order is 100 or more ==")
	if err := runOnce(ctx, out, lake, newPipeline(lake, landing, 100)); err != nil {
		return err
	}

	// 4. Run 3: a new file arrives, with orders of 70 and 150. Both big
	//    order tables now use the new query: only the order of 150 goes in.
	//    The definitions are the same as in run 2, so nothing is computed
	//    again.
	if err := writeFile(filepath.Join(landing, "2.jsonl"), secondFile); err != nil {
		return err
	}
	fmt.Fprintln(out, "\n== Run 3: a new file, with the edited query ==")
	return runOnce(ctx, out, lake, newPipeline(lake, landing, 100))
}

// newPipeline defines the tables. minAmount is the part of the query that
// the example edits: the smallest amount of a big order.
func newPipeline(lake, landing string, minAmount int) *stream.Pipeline {
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))

	// Every order, as it arrived.
	orders := pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON))

	// The big orders, twice: with the default refresh policy (recompute),
	// and with new_data_only.
	isBig := fmt.Sprintf("amount >= %d", minAmount)
	big := pipeline.StreamingTable("big_orders", orders.Where(isBig))
	pipeline.StreamingTable("big_orders_kept", orders.Where(isBig), stream.RefreshPolicy(stream.RefreshNewDataOnly))

	// The number of big orders.
	pipeline.MaterializedView("big_order_count", big.GroupBy().Agg(stream.Count().As("orders")))
	return pipeline
}

// runOnce runs the pipeline with a new engine until it has processed the
// files that are there. It prints the engine's decision for each table,
// how many rows each table wrote, and the rows that changed.
func runOnce(ctx context.Context, out io.Writer, lake string, pipeline *stream.Pipeline) error {
	// 1. Read every table now, to compare with after the run.
	before, err := readTables(ctx, lake)
	if err != nil {
		return err
	}

	// 2. Run the pipeline. OnEvent collects what each epoch committed.
	var committed []engine.Event
	pipelineEngine := engine.New(
		engine.Checkpoints(filepath.Join(lake, "_checkpoints")),
		engine.OnEvent(func(event engine.Event) {
			if event.Type == engine.EventEpochCommitted {
				committed = append(committed, event)
			}
		}),
	)
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 3. Print what the engine decided for each table when the pipeline
	//    started, and why.
	fmt.Fprintln(out, "\nDecisions:")
	writer := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	for _, table := range pipelineEngine.Status()[0].Tables {
		fmt.Fprintf(writer, "  %s\t%s\t%s\n", table.Name, table.Decision, table.Reason)
	}
	writer.Flush()

	// 4. Print how many rows each table wrote. For a recomputed table, also
	//    print how many rows the recompute produced: only the difference
	//    with the stored rows was written.
	fmt.Fprintln(out, "\nRows written:")
	written, computed := map[string]int{}, map[string]int{}
	for _, event := range committed {
		for _, table := range event.Tables {
			written[table.Name] += table.Rows
			if table.Recomputed {
				computed[table.Name] = table.RowsComputed
			}
		}
	}
	for _, name := range tables {
		note := ""
		if computedRows, ok := computed[name]; ok {
			unit := "rows"
			if computedRows == 1 {
				unit = "row"
			}
			note = fmt.Sprintf(" (recomputed to %d %s; only the difference was written)", computedRows, unit)
		}
		fmt.Fprintf(out, "  %s: %d%s\n", name, written[name], note)
	}

	// 5. Print the rows that changed.
	after, err := readTables(ctx, lake)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\nRows (+ added, - removed):")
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

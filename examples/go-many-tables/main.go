// Command go-many-tables chains three tables in Go: bronze (the raw rows),
// silver (cleaned rows) and gold (totals). Each table reads the one before
// it. It runs the pipeline once and prints every table.
//
//	go run ./examples/go-many-tables              # uses a new temporary folder
//	go run ./examples/go-many-tables -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// orders is the input: five orders. Order 104 has a negative amount, so
// the silver table leaves it out.
const orders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
{"order_id":104,"customer_id":2,"amount":-10}
{"order_id":105,"customer_id":3,"amount":250}
`

// tables lists the tables in the order they are printed.
var tables = []string{"orders_raw", "orders", "revenue_per_customer", "orders_per_size"}

func main() {
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder)")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	if err := run(context.Background(), os.Stdout, *dir); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run is the whole example. The test calls it.
func run(ctx context.Context, out io.Writer, dir string) error {
	// 1. Choose the folder that holds everything.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	// 2. Write the input file into landing/orders/.
	landing := filepath.Join(dir, "landing", "orders")
	if err := writeFile(filepath.Join(landing, "1.jsonl"), orders); err != nil {
		return err
	}

	// 3. Bronze: every order, as it arrived.
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	raw := pipeline.StreamingTable("orders_raw", pipeline.ReadFiles("order_files", landing, stream.JSON))

	// 4. Silver: read bronze, keep the orders with a positive amount, and
	//    add a column "size". The conditions are built with the expression
	//    API: Col names a column, Gt and Ge compare, and When ... Else is
	//    SQL's CASE. A Go value, such as 0 or "large", is a constant.
	amount := stream.Col("amount")
	size := stream.When(amount.Ge(100), "large").Else("small").As("size")
	clean := raw.Where(amount.Gt(0)).Select("order_id", "customer_id", "amount", size)
	silver := pipeline.StreamingTable("orders", clean)

	// 5. Gold: read silver, and keep two totals up to date. A materialized
	//    view always equals the result of its query.
	perCustomer := silver.GroupBy("customer_id").Agg(
		stream.Sum("amount").As("revenue"),
		stream.Count().As("orders"))
	pipeline.MaterializedView("revenue_per_customer", perCustomer)
	pipeline.MaterializedView("orders_per_size", silver.GroupBy("size").Count())

	// 6. Run it once. The engine runs the tables in order: bronze, then
	//    silver, then gold.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 7. Print every table.
	for _, name := range tables {
		table, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "\n%s:\n", name)
		for _, line := range table.Lines() {
			fmt.Fprintf(out, "  %s\n", line)
		}
	}
	return nil
}

// newFolder returns dir, or a new temporary folder when dir is empty. dir
// must be new or empty: the files of an earlier run were read already, and
// the example would have nothing to do.
func newFolder(dir string) (string, error) {
	if dir == "" {
		return os.MkdirTemp("", "stream-example-")
	}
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

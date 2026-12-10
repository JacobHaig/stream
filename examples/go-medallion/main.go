// Command go-medallion builds a full medallion in Go: bronze tables from
// JSON and CSV files, silver tables with rules and AUTO CDC, and gold
// materialized views with an aggregate and a join. It runs the pipeline
// once and prints every table and the rule counts.
//
//	go run ./examples/go-medallion              # a new temporary folder, removed at the end
//	go run ./examples/go-medallion -keep        # keep that folder and say where it is
//	go run ./examples/go-medallion -dir ./demo  # uses ./demo (must be new or empty)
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

// The input is the same as in examples/sql-medallion, so the two programs
// print the same tables.

// orders is the first input: orders as JSON Lines.
//
//   - Order 104 has no customer: the rule has_customer counts it, but
//     keeps it.
//   - Order 105 has a negative amount: the rule amount_is_positive drops it.
const orders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
{"order_id":104,"customer_id":null,"amount":50}
{"order_id":105,"customer_id":2,"amount":-10}
{"order_id":106,"customer_id":3,"amount":40}
`

// customers is the second input: changes to customers as CSV. seq orders
// the changes of one customer; op says whether a change is an upsert or a
// delete.
//
//   - Ada (1), Bo (2) and Cy (3) are created.
//   - Bo moves from us to apac (seq 2).
//   - Cy is deleted (seq 2), so her order 106 has no region.
const customers = `id,name,region,seq,op
1,Ada,eu,1,upsert
2,Bo,us,1,upsert
3,Cy,apac,1,upsert
2,Bo,apac,2,upsert
3,Cy,apac,2,delete
`

// tables lists the tables in the order they are printed.
var tables = []string{
	"orders_raw", "customer_changes", // bronze
	"orders", "customers", // silver
	"spend_per_customer", "revenue_per_region", // gold
}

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

	// 2. Write the input files into landing/orders/ and landing/customers/.
	orderFolder := filepath.Join(dir, "landing", "orders")
	customerFolder := filepath.Join(dir, "landing", "customers")
	if err := writeFile(filepath.Join(orderFolder, "1.jsonl"), orders); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(customerFolder, "1.csv"), customers); err != nil {
		return err
	}

	// 3. Bronze: store every row of both inputs as it arrived. The schemas
	//    come from the data: JSON for orders, CSV (with a header) for the
	//    customer changes.
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("medallion", stream.Storage(lake))
	ordersRaw := pipeline.StreamingTable("orders_raw", pipeline.ReadFiles("order_files", orderFolder, stream.JSON))
	changes := pipeline.StreamingTable("customer_changes", pipeline.ReadFiles("customer_files", customerFolder, stream.CSV))

	// 4. Silver, orders: three named columns and two rules (expectations).
	//    amount_is_positive drops the orders whose amount is not above
	//    zero (Drop). has_customer only counts the orders without a
	//    customer, and keeps them (Warn).
	orders := pipeline.StreamingTable("orders", ordersRaw.Select("order_id", "customer_id", "amount"),
		stream.Expect("amount_is_positive", "amount > 0", stream.Drop),
		stream.Expect("has_customer", "customer_id IS NOT NULL", stream.Warn))

	// 5. Silver, customers: apply the changes to one row per customer
	//    (AUTO CDC, SCD type 1). Keys says which changes are about the same
	//    customer, SequenceBy which change is newer, and DeleteWhen which
	//    changes delete it. Except leaves op and seq out of the table.
	customers := pipeline.AutoCDC("customers", changes,
		stream.Keys("id"),
		stream.SequenceBy("seq"),
		stream.DeleteWhen("op = 'delete'"),
		stream.Except("op", "seq"))

	// 6. Gold, an aggregate: the total amount and the number of orders of
	//    each customer.
	perCustomer := orders.GroupBy("customer_id").Agg(
		stream.Sum("amount").As("spent"),
		stream.Count().As("orders"))
	pipeline.MaterializedView("spend_per_customer", perCustomer)

	// 7. Gold, a join: join each order with its customer, then add up the
	//    revenue of each region. An order without a known customer has no
	//    match, so it is not counted.
	withCustomer := orders.Join(customers, "customer_id = id")
	perRegion := withCustomer.GroupBy("region").Agg(stream.Sum("amount").As("revenue"))
	pipeline.MaterializedView("revenue_per_region", perRegion)

	// 8. Run it once.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 9. Print how many rows passed and failed each rule, then every table.
	fmt.Fprintln(out, "\nRules:")
	for _, table := range pipelineEngine.Status()[0].Tables {
		for _, rule := range table.Expectations {
			fmt.Fprintf(out, "  %s on %s: %d passed, %d failed\n", rule.Name, table.Name, rule.Passed, rule.Failed)
		}
	}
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

// Command table-materialized-views defines materialized views with
// aggregates (count, sum, avg, min, max, count distinct) and joins (inner,
// left, anti). It runs once, prints every view, then adds files, runs
// again, and prints only what changed: the views are kept up to date
// incrementally.
//
//	go run ./examples/table-materialized-views              # a new temporary folder, removed at the end
//	go run ./examples/table-materialized-views -keep        # keep that folder and say where it is
//	go run ./examples/table-materialized-views -dir ./demo  # uses ./demo (must be new or empty)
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

// The first batch: four orders and three customers. Order 104 is from
// customer 9, who does not exist. Customer 3 (Cy) has no order.
const (
	firstOrders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
{"order_id":104,"customer_id":9,"amount":50}
`
	firstCustomers = `id,name,region
1,Ada,eu
2,Bo,us
3,Cy,us
`
)

// The second batch: Cy places her first order, and Ada another one.
const secondOrders = `{"order_id":105,"customer_id":3,"amount":200}
{"order_id":106,"customer_id":1,"amount":10}
`

// views are the materialized views, in the order they are printed.
var views = []string{
	"order_stats",
	"spend_per_customer",
	"revenue_per_region",
	"orders_per_region",
	"customers_without_orders",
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
	landing := filepath.Join(dir, "landing")
	lake := filepath.Join(dir, "lake")

	// 2. Two streaming tables: the orders (JSON) and the customers (CSV).
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orders := pipeline.StreamingTable("orders",
		pipeline.ReadFiles("order_files", filepath.Join(landing, "orders"), stream.JSON))
	customers := pipeline.StreamingTable("customers",
		pipeline.ReadFiles("customer_files", filepath.Join(landing, "customers"), stream.CSV))

	// 3. Aggregates over all orders. GroupBy with no column makes one
	//    group: the view has one row.
	stats := orders.GroupBy().Agg(
		stream.Count().As("orders"),
		stream.CountDistinct("customer_id").As("customers"),
		stream.Sum("amount").As("total"),
		stream.Avg("amount").As("average"),
		stream.Min("amount").As("smallest"),
		stream.Max("amount").As("largest"))
	pipeline.MaterializedView("order_stats", stats)

	// 4. Aggregates per group: the orders and the spend of each customer.
	spend := orders.GroupBy("customer_id").Agg(
		stream.Count().As("orders"),
		stream.Sum("amount").As("spent"))
	pipeline.MaterializedView("spend_per_customer", spend)

	// 5. An inner join: each order with its customer, then the revenue of
	//    each region. Order 104 has no customer, so it is not counted.
	withCustomer := orders.Join(customers, "customer_id = id")
	revenue := withCustomer.GroupBy("region").Agg(stream.Sum("amount").As("revenue"))
	pipeline.MaterializedView("revenue_per_region", revenue)

	// 6. A left join keeps every order, also order 104. Its region is
	//    NULL, which coalesce turns into "unknown".
	allOrders := orders.Join(customers, "customer_id = id", stream.Left).
		WithColumn("region", "coalesce(region, 'unknown')")
	perRegion := allOrders.GroupBy("region").Agg(stream.Count().As("orders"))
	pipeline.MaterializedView("orders_per_region", perRegion)

	// 7. An anti join keeps the customers that match no order.
	withoutOrders := customers.Join(orders, "id = customer_id", stream.Anti)
	pipeline.MaterializedView("customers_without_orders", withoutOrders)

	// 8. Write the first batch, run once, and print every view.
	if err := writeFile(filepath.Join(landing, "orders", "1.jsonl"), firstOrders); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(landing, "customers", "1.csv"), firstCustomers); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	before := map[string]stream.Snapshot{}
	fmt.Fprintln(out, "\nThe views after the first run:")
	for _, name := range views {
		snapshot, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
		if err != nil {
			return err
		}
		before[name] = snapshot
		fmt.Fprintf(out, "\n%s\n", name)
		for _, line := range snapshot.Lines() {
			fmt.Fprintf(out, "  %s\n", line)
		}
	}

	// 9. Write two new orders and run again. Only the new file is read,
	//    and each view applies only the change: a group's old row is
	//    removed (-) and its new row added (+).
	if err := writeFile(filepath.Join(landing, "orders", "2.jsonl"), secondOrders); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	fmt.Fprintln(out, "\nWhat the second run changed (- removed, + added):")
	for _, name := range views {
		after, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
		if err != nil {
			return err
		}
		added, removed := after.Changes(before[name])
		fmt.Fprintf(out, "\n%s\n", name)
		if len(added)+len(removed) == 0 {
			fmt.Fprintln(out, "  (no change)")
		}
		for _, line := range removed {
			fmt.Fprintf(out, "  - %s\n", line)
		}
		for _, line := range added {
			fmt.Fprintf(out, "  + %s\n", line)
		}
	}
	return nil
}

// runOnce runs the pipeline with a new engine until it has read the files
// that are there, as a daily job would.
func runOnce(ctx context.Context, pipeline *stream.Pipeline, lake string) error {
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	return pipelineEngine.Run(ctx)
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

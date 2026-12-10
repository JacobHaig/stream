// Command go-many-pipelines runs three pipelines in one engine. "analytics"
// reads the tables of "ingest", so the engine runs it after "ingest".
// "audit" depends on nothing, so it runs at the same time as "ingest". The
// program prints what the engine did with each pipeline, then every table.
//
//	go run ./examples/go-many-pipelines              # a new temporary folder, removed at the end
//	go run ./examples/go-many-pipelines -keep        # keep that folder and say where it is
//	go run ./examples/go-many-pipelines -dir ./demo  # uses ./demo (must be new or empty)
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
	"strings"
	"text/tabwriter"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// orders is the first input: orders as JSON Lines. Order 104 is from
// customer 9, who does not exist. Order 105 has a negative amount.
const orders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
{"order_id":104,"customer_id":9,"amount":50}
{"order_id":105,"customer_id":2,"amount":-10}
`

// customers is the second input: customer changes as CSV. Bo moves from
// eu to us (seq 2).
const customers = `id,name,region,seq
1,Ada,eu,1
2,Bo,eu,1
3,Cy,apac,1
2,Bo,us,2
`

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

	// 3. Pipeline "ingest" reads the files and stores two tables: the
	//    valid orders, and the latest version of each customer (AUTO CDC).
	//    Each pipeline stores its tables in its own folder of the lake.
	lake := filepath.Join(dir, "lake")
	ingest := stream.NewPipeline("ingest", stream.Storage(filepath.Join(lake, "ingest")))
	ingest.StreamingTable("orders",
		ingest.ReadFiles("order_files", orderFolder, stream.JSON),
		stream.Expect("positive_amount", "amount > 0", stream.Drop))
	ingest.AutoCDC("customers",
		ingest.ReadFiles("customer_files", customerFolder, stream.CSV),
		stream.Keys("id"), stream.SequenceBy("seq"), stream.Except("seq"))

	// 4. Pipeline "analytics" reads the two tables of "ingest" by their
	//    location. ReadTable with a location reads the table's changes,
	//    so each run reads only what is new. Because of this, the engine
	//    runs "analytics" after "ingest", without being told.
	analytics := stream.NewPipeline("analytics", stream.Storage(filepath.Join(lake, "analytics")))
	ingestOrders := analytics.ReadTable(ingest.TableLocation("orders"))
	ingestCustomers := analytics.ReadTable(ingest.TableLocation("customers"))
	analytics.MaterializedView("spend_per_customer",
		ingestOrders.GroupBy("customer_id").Agg(stream.Sum("amount").As("spent")))
	analytics.MaterializedView("revenue_per_region",
		ingestOrders.Join(ingestCustomers, "customer_id = id").
			GroupBy("region").Agg(stream.Sum("amount").As("revenue")))

	// 5. Pipeline "audit" reads the order files itself. It depends on no
	//    other pipeline, so the engine runs it at the same time as
	//    "ingest". Its source keeps its own progress.
	audit := stream.NewPipeline("audit", stream.Storage(filepath.Join(lake, "audit")))
	audit.StreamingTable("large_orders",
		audit.ReadFiles("order_files", orderFolder, stream.JSON).Where("amount >= 100"))

	// 6. Add the three pipelines to one engine, and run it once. Every
	//    pipeline is Triggered: it processes the files that are there,
	//    then stops.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	for _, pipeline := range []*stream.Pipeline{ingest, analytics, audit} {
		if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
			return err
		}
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 7. Print what the engine did with each pipeline. "waited for" lists
	//    the pipelines it found that this one depends on.
	fmt.Fprintln(out)
	writer := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(writer, "pipeline\tstate\twaited for")
	for _, status := range pipelineEngine.Status() {
		waited := strings.Join(status.Upstreams, ", ")
		if waited == "" {
			waited = "-"
		}
		fmt.Fprintf(writer, "%s\t%s\t%s\n", status.Pipeline, status.State, waited)
	}
	writer.Flush()

	// 8. Print every table, as pipeline.table.
	for _, pipeline := range []*stream.Pipeline{ingest, analytics, audit} {
		plan, err := pipeline.Plan()
		if err != nil {
			return err
		}
		for _, table := range plan.Tables {
			snapshot, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(table.Name))
			if err != nil {
				return err
			}
			fmt.Fprintf(out, "\n%s.%s:\n", pipeline.Name(), table.Name)
			for _, line := range snapshot.Lines() {
				fmt.Fprintf(out, "  %s\n", line)
			}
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

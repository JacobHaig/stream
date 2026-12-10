// Command go-with-sql mixes Go and SQL in one pipeline: SQL fragments in
// Where, SelectExpr and WithColumn, and whole queries with pipeline.SQL
// that read the pipeline's tables by name. It runs the pipeline once and
// prints every table.
//
//	go run ./examples/go-with-sql              # a new temporary folder, removed at the end
//	go run ./examples/go-with-sql -keep        # keep that folder and say where it is
//	go run ./examples/go-with-sql -dir ./demo  # uses ./demo (must be new or empty)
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

// orders is the input: five orders. Order 104 has no customer, so the
// silver table leaves it out.
const orders = `{"order_id":101,"customer_id":1,"country":"nl","amount":120}
{"order_id":102,"customer_id":2,"country":"de","amount":80}
{"order_id":103,"customer_id":1,"country":"nl","amount":30}
{"order_id":104,"customer_id":null,"country":"de","amount":50}
{"order_id":105,"customer_id":3,"country":"De","amount":250}
`

// tables lists the tables in the order they are printed.
var tables = []string{"orders", "revenue_per_country", "big_countries"}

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

	// 2. Write the input file into landing/orders/.
	landing := filepath.Join(dir, "landing", "orders")
	if err := writeFile(filepath.Join(landing, "1.jsonl"), orders); err != nil {
		return err
	}

	// 3. Read the files in Go, as usual.
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	raw := pipeline.ReadFiles("order_files", landing, stream.JSON)

	// 4. SQL fragments in Go methods. Where a whole condition or
	//    expression is expected, a string is SQL text:
	//    - Where takes a condition;
	//    - SelectExpr takes select items, with AS for a new name;
	//    - WithColumn adds (or replaces) one column from an expression.
	clean := raw.
		Where("customer_id IS NOT NULL AND amount > 0").
		SelectExpr("order_id", "customer_id", "lower(country) AS country", "amount").
		WithColumn("large", "amount >= 100")
	pipeline.StreamingTable("orders", clean)

	// 5. A whole query in SQL. pipeline.SQL reads the pipeline's tables
	//    by name, here the "orders" table of step 4, and returns a
	//    DataFrame like any other.
	perCountry := pipeline.SQL("revenue_per_country", `
		SELECT country, sum(amount) AS revenue, count(*) AS orders
		FROM orders
		GROUP BY country`)
	pipeline.MaterializedView("revenue_per_country", perCountry)

	// 6. Go and SQL mix both ways: a Go method on the result of a SQL
	//    query.
	big := perCountry.Where(stream.Col("revenue").Gt(200))
	pipeline.MaterializedView("big_countries", big)

	// 7. Run it once.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 8. Print every table.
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

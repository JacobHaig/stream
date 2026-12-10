// Command sql-medallion runs a full medallion pipeline written in SQL:
// bronze tables over JSON and CSV files, silver tables with rules and AUTO
// CDC, and gold materialized views with an aggregate and a join. It runs
// once and prints every table.
//
//	go run ./examples/sql-medallion              # uses a new temporary folder
//	go run ./examples/sql-medallion -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"embed"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// project is this folder's pipeline (the .sql files) and its input files
// (landing/), built into the program.
//
//go:embed *.sql landing
var project embed.FS

// tables are the tables of the pipeline, from raw to refined.
var tables = []string{
	"orders_raw", "customer_changes", // bronze
	"orders", "customers", // silver
	"spend_per_customer", "revenue_per_region", // gold
}

func main() {
	dir := flag.String("dir", "", "project folder (default: a new temporary folder)")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	if err := run(context.Background(), os.Stdout, *dir); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run is the whole example. The test calls it.
func run(ctx context.Context, out io.Writer, dir string) error {
	// 1. Make the project folder: the .sql files and landing/, copied from
	//    this example. The SQL names the input folders with relative paths,
	//    so work inside the project folder.
	dir, err := newFolder(dir, "shop")
	if err != nil {
		return err
	}
	if err := os.CopyFS(dir, project); err != nil {
		return err
	}
	if err := os.Chdir(dir); err != nil {
		return err
	}
	fmt.Fprintf(out, "Project folder: %s\n", dir)

	// 2. Load the four .sql files as one pipeline named "shop":
	//    bronze.sql   orders_raw (JSON) and customer_changes (CSV)
	//    silver.sql   orders, with two rules
	//    customers.sql customers, by AUTO CDC from customer_changes
	//    gold.sql     spend_per_customer and revenue_per_region
	lake := filepath.Join(dir, "_lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	if err := pipeline.LoadSQLDir(dir); err != nil {
		return err
	}

	// 3. Run it once: read the files that are there, write every table,
	//    and stop.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 4. Print what the rules of silver.sql counted. A DROP rule removes
	//    the row; a rule with no ON VIOLATION clause only counts it.
	fmt.Fprintln(out, "\nRules:")
	for _, table := range pipelineEngine.Status()[0].Tables {
		for _, rule := range table.Expectations {
			fmt.Fprintf(out, "  %s on %s: %d passed, %d failed\n", rule.Name, table.Name, rule.Passed, rule.Failed)
		}
	}

	// 5. Read every table back and print it.
	for _, name := range tables {
		snapshot, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "\n%s:\n", name)
		for _, line := range snapshot.Lines() {
			fmt.Fprintf(out, "  %s\n", line)
		}
	}
	return nil
}

// newFolder returns dir, or a new temporary folder named name when dir is
// empty. dir must be new or empty: the files of an earlier run were read
// already, and the example would have nothing to do.
func newFolder(dir, name string) (string, error) {
	if dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			return "", err
		}
		dir = filepath.Join(tmp, name)
	}
	if entries, _ := os.ReadDir(dir); len(entries) > 0 {
		return "", fmt.Errorf("folder %s is not empty: choose a new or empty folder", dir)
	}
	return filepath.Abs(dir)
}

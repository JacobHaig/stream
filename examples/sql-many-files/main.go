// Command sql-many-files runs one pipeline written in three .sql files:
// bronze.sql, silver.sql and gold.sql. Each file reads the tables of the
// one before it by name. It runs once and prints every table.
//
//	go run ./examples/sql-many-files              # uses a new temporary folder
//	go run ./examples/sql-many-files -dir ./demo  # uses ./demo (must be new or empty)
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

// project is this folder's pipeline (the three .sql files) and its input
// files (landing/), built into the program.
//
//go:embed *.sql landing
var project embed.FS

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
	// 1. Make the project folder: the .sql files and landing/orders/,
	//    copied from this example. The SQL names the input folder with a
	//    relative path, so work inside the project folder.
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

	// 2. Load every .sql file of the folder into one pipeline named
	//    "shop". The order of the files does not matter: silver.sql reads
	//    orders_raw by name, and gold.sql reads orders by name. The
	//    pipeline works out the order of the tables from these names.
	lake := filepath.Join(dir, "_lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	if err := pipeline.LoadSQLDir(dir); err != nil {
		return err
	}

	// 3. Run it once: read the files that are there, write the three
	//    tables, and stop.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 4. Print how many rows the rule of silver.sql passed and dropped.
	fmt.Fprintln(out, "\nRules:")
	for _, table := range pipelineEngine.Status()[0].Tables {
		for _, rule := range table.Expectations {
			fmt.Fprintf(out, "  %s on %s: %d passed, %d dropped\n", rule.Name, table.Name, rule.Passed, rule.Failed)
		}
	}

	// 5. Read every table back and print it, from raw to refined.
	for _, name := range []string{"orders_raw", "orders", "spend_per_customer"} {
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

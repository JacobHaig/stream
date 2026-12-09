// Command sql-many-pipelines runs three SQL pipelines in one engine. Each
// pipeline is a folder of .sql files under pipelines/. "reports" reads the
// tables of "ingest", so the engine runs it after "ingest"; "audit" depends
// on nothing, so it runs at the same time as "ingest".
//
//	go run ./examples/sql-many-pipelines              # uses a new temporary folder
//	go run ./examples/sql-many-pipelines -dir ./demo  # uses ./demo (must be new or empty)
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
	"strings"
	"text/tabwriter"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// project is this folder's pipelines (pipelines/*/*.sql) and their input
// files (landing/), built into the program.
//
//go:embed pipelines landing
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
	// 1. Make the project folder: pipelines/ and landing/, copied from this
	//    example. The SQL names the input folders with relative paths, so
	//    work inside the project folder.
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

	// 2. Every pipeline stores its tables in one lake, at _lake/<table>,
	//    so a table name is unique across the pipelines.
	lake := filepath.Join(dir, "_lake")

	// 3. Pipeline "ingest": the .sql files of pipelines/ingest.
	ingest := stream.NewPipeline("ingest", stream.Storage(lake))
	if err := ingest.LoadSQLDir(filepath.Join("pipelines", "ingest")); err != nil {
		return err
	}

	// 4. Pipeline "reports" reads the tables orders and customers of
	//    "ingest" by name. Name them in this pipeline first: a view named
	//    "orders" reads the table stored at _lake/orders. (The stream
	//    command does this by itself for every table of another pipeline.)
	reports := stream.NewPipeline("reports", stream.Storage(lake))
	for _, name := range []string{"orders", "customers"} {
		reports.View(name, reports.ReadTable(stream.TableLocation(lake, name)))
	}
	if err := reports.LoadSQLDir(filepath.Join("pipelines", "reports")); err != nil {
		return err
	}

	// 5. Pipeline "audit" reads the order files itself, so it needs no
	//    other pipeline.
	audit := stream.NewPipeline("audit", stream.Storage(lake))
	if err := audit.LoadSQLDir(filepath.Join("pipelines", "audit")); err != nil {
		return err
	}

	// 6. Add the three pipelines to one engine, in any order. The engine
	//    sees that "reports" reads tables that "ingest" writes, and runs it
	//    after "ingest". "audit" runs at the same time as "ingest".
	e := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	for _, p := range []*stream.Pipeline{reports, audit, ingest} {
		if err := e.Add(p, engine.Triggered()); err != nil {
			return err
		}
	}
	if err := e.Run(ctx); err != nil {
		return err
	}

	// 7. Print what the engine did with each pipeline.
	fmt.Fprintln(out)
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "  pipeline\tstate\twaited for")
	for _, s := range e.Status() {
		waited := strings.Join(s.Upstreams, ", ")
		if waited == "" {
			waited = "-"
		}
		fmt.Fprintf(tw, "  %s\t%s\t%s\n", s.Pipeline, s.State, waited)
	}
	tw.Flush()

	// 8. Read every table back and print it.
	for _, p := range []*stream.Pipeline{ingest, reports, audit} {
		pl, err := p.Plan()
		if err != nil {
			return err
		}
		for _, t := range pl.Tables {
			table, err := stream.ReadSnapshot(ctx, p.TableLocation(t.Name))
			if err != nil {
				return err
			}
			fmt.Fprintf(out, "\n%s.%s:\n", p.Name(), t.Name)
			for _, line := range table.Lines() {
				fmt.Fprintf(out, "  %s\n", line)
			}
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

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
	"github.com/uhstray-io/stream/sqlproject"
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

	// 3. Load the three pipelines: one per folder of .sql files under
	//    pipelines/, named after the folder. "reports" reads the tables
	//    orders and customers of "ingest" by name, and LoadDir does that
	//    wiring, so the SQL needs no locations. This is what the stream
	//    command does, which is why the folder also runs as it is with
	//    `stream run --once`.
	pipelines, err := sqlproject.LoadDir(filepath.Join(dir, "pipelines"), lake)
	if err != nil {
		return err
	}

	// 4. Add the pipelines to one engine, in any order. The engine sees
	//    that "reports" reads tables that "ingest" writes, and runs it
	//    after "ingest". "audit" reads the order files itself, so it runs
	//    at the same time as "ingest".
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	for _, pipeline := range pipelines {
		if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
			return err
		}
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 5. Print what the engine did with each pipeline.
	fmt.Fprintln(out)
	writer := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(writer, "  pipeline\tstate\twaited for")
	for _, status := range pipelineEngine.Status() {
		waited := strings.Join(status.Upstreams, ", ")
		if waited == "" {
			waited = "-"
		}
		fmt.Fprintf(writer, "  %s\t%s\t%s\n", status.Pipeline, status.State, waited)
	}
	writer.Flush()

	// 6. Read every table back and print it.
	for _, pipeline := range pipelines {
		pipelinePlan, err := pipeline.Plan()
		if err != nil {
			return err
		}
		for _, table := range pipelinePlan.Tables {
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

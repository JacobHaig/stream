// Command sql-nested-json reads JSON text into nested values with
// from_json, reads their fields, and turns a list into rows with explode.
// It runs two batches, the second with a changed order, then a full
// refresh, and prints the views after each.
//
//	go run ./examples/sql-nested-json              # a new temporary folder, removed at the end
//	go run ./examples/sql-nested-json -keep        # keep that folder and say where it is
//	go run ./examples/sql-nested-json -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"embed"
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

// project is this folder's pipeline (orders.sql) and the first batch of
// orders (landing/1.json), built into the program. Ada buys 2 pens and 1
// ink, Bo buys 5 pens, and the body of order 3 is not JSON.
//
//go:embed orders.sql landing
var project embed.FS

// secondBatch: Ada changes her order to 3 pens and no ink. Order 3 is
// sent again with a body that is JSON.
const secondBatch = `{"id":1,"seq":2,"body":"{\"customer\":\"Ada\",\"items\":[{\"sku\":\"pen\",\"qty\":3}]}"}
{"id":3,"seq":2,"body":"{\"customer\":\"Cy\",\"items\":[{\"sku\":\"pad\",\"qty\":4}]}"}
`

func main() {
	dir := flag.String("dir", "", "project folder (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	os.Exit(start(os.Stdout, *dir, *keep))
}

// start runs the example in dir, or in a project folder under a new
// temporary folder that it removes at the end, unless keep is given. It
// returns the exit code instead of exiting, so that the removal also runs
// after an error and after Ctrl-C.
func start(out io.Writer, dir string, keep bool) int {
	if dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		dir = filepath.Join(tmp, "shop")
		if keep {
			defer fmt.Fprintln(out, "kept:", dir)
		} else {
			defer os.RemoveAll(tmp)
		}
		// run works inside the project folder, and Windows does not
		// remove the folder a program is in.
		if workDir, err := os.Getwd(); err == nil {
			defer os.Chdir(workDir)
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
	// 1. Make the project folder: orders.sql and landing/1.json, copied
	//    from this example. The SQL names the input folder with a
	//    relative path, so work inside the folder.
	dir, err := newFolder(dir)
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
	lake := filepath.Join(dir, "_lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	if err := pipeline.LoadSQLDir(dir); err != nil {
		return err
	}

	// 2. The first batch. Order 3 has a NULL doc, so it has no items.
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	if err := printTables(ctx, out, pipeline, "after the first batch"); err != nil {
		return err
	}

	// 3. The second batch. Ada's new order takes the place of the old
	//    one: her two old item rows go, and one new row comes. Only the
	//    rows of the orders that changed are computed again.
	if err := writeFile(filepath.Join(dir, "landing", "2.json"), secondBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	if err := printTables(ctx, out, pipeline, "after the second batch"); err != nil {
		return err
	}

	// 4. A full refresh reads both batches again in one update. It gives
	//    the same tables.
	if err := runOnce(ctx, pipeline, lake, engine.FullRefresh()); err != nil {
		return err
	}
	return printTables(ctx, out, pipeline, "after a full refresh")
}

// printTables prints the items and sku_totals views under a title. A
// nested value prints as JSON.
func printTables(ctx context.Context, out io.Writer, pipeline *stream.Pipeline, title string) error {
	for _, name := range []string{"items", "sku_totals"} {
		snapshot, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "\n%s %s:\n", name, title)
		for _, line := range snapshot.Lines() {
			fmt.Fprintf(out, "  %s\n", line)
		}
	}
	return nil
}

// runOnce runs the pipeline with a new engine until it has read the files
// that are there, as a daily job would.
func runOnce(ctx context.Context, pipeline *stream.Pipeline, lake string, options ...engine.PipelineOption) error {
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered(), options...); err != nil {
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

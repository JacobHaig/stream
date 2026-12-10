// Command go-one-table defines one streaming table in Go, over JSON files
// that it writes itself. It runs the pipeline once and prints the table.
//
//	go run ./examples/go-one-table              # uses a new temporary folder
//	go run ./examples/go-one-table -dir ./demo  # uses ./demo (must be new or empty)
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

// orders is the input: three orders, one JSON object per line.
const orders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
`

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

	// 3. Define the pipeline: read the files, and append every row to the
	//    streaming table "orders". There is no Go struct and no declared
	//    column: the schema comes from the data. The name "order_files"
	//    keys the source's progress in the checkpoints.
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orderFiles := pipeline.ReadFiles("order_files", landing, stream.JSON)
	pipeline.StreamingTable("orders", orderFiles)

	// 4. Run it once: read the files that are there, write the table, and
	//    stop.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 5. Read the table back and print it.
	table, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("orders"))
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\norders:")
	for _, line := range table.Lines() {
		fmt.Fprintf(out, "  %s\n", line)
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

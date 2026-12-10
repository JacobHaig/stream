// Command table-append-flow appends two sources into one streaming table:
// web orders that arrive as JSON files, and shop orders that arrive as CSV
// files. Each source is a flow into the table, with its own progress.
//
//	go run ./examples/table-append-flow              # a new temporary folder, removed at the end
//	go run ./examples/table-append-flow -keep        # keep that folder and say where it is
//	go run ./examples/table-append-flow -dir ./demo  # uses ./demo (must be new or empty)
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

// webOrders arrive as JSON Lines files.
const webOrders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
`

// shopOrders arrive as CSV files, from the tills in the shop.
const shopOrders = `order_id,customer_id,amount
201,3,15
202,1,40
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
	// 1. Choose the folder that holds everything, and write one file of
	//    each kind.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	webFolder := filepath.Join(dir, "landing", "web")
	shopFolder := filepath.Join(dir, "landing", "shop")
	if err := writeFile(filepath.Join(webFolder, "1.jsonl"), webOrders); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(shopFolder, "1.csv"), shopOrders); err != nil {
		return err
	}

	// 2. The first flow defines the table: the web orders, with a channel
	//    column that says where they came from.
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	web := pipeline.ReadFiles("web_order_files", webFolder, stream.JSON).
		WithColumn("channel", "'web'")
	pipeline.StreamingTable("orders", web)

	// 3. The second flow appends the shop orders to the same table. Its
	//    columns are matched to the table's by name. Each flow reads its
	//    own files and keeps its own progress, so a new file in either
	//    folder is read once. In SQL this is
	//    CREATE FLOW ... AS INSERT INTO orders BY NAME SELECT ...
	shop := pipeline.ReadFiles("shop_order_files", shopFolder, stream.CSV).
		WithColumn("channel", "'shop'")
	pipeline.AppendFlow("orders", shop)

	// 4. Run it once.
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}

	// 5. Read the table back and print it: the orders of both flows.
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

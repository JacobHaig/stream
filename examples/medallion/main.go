// Command medallion runs the medallion example, written in Go, over four
// days: bronze, silver and gold tables of page views, with no Go structs.
//
//	go run ./examples/medallion              # uses a new temporary folder
//	go run ./examples/medallion -dir ./demo  # uses ./demo (must be new or empty)
//	go run ./examples/medallion -v           # also prints the engine's event log
//
// The pipeline is in examples/pageviews/pipeline.go, the input of each day in
// examples/pageviews/days.go, and the steps of each day in
// examples/pageviews/walk.go.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/uhstray-io/stream/examples/internal/cli"
	"github.com/uhstray-io/stream/examples/pageviews"
)

// config is what the command-line flags set.
type config struct {
	dir     string // the data folder; empty means a new temporary folder
	verbose bool   // print the engine's event log to stderr
}

func main() {
	var cfg config
	flag.StringVar(&cfg.dir, "dir", "", "data folder (default: a new temporary folder)")
	flag.BoolVar(&cfg.verbose, "v", false, "print the engine's event log to stderr")
	flag.Parse()
	if err := run(context.Background(), cfg, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run is the whole program. Tests call it directly.
func run(ctx context.Context, cfg config, out io.Writer) error {
	// 1. Choose the data folder.
	dir, err := cli.DataFolder(cfg.dir, "medallion")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	// 2. Run the four days with the Go version of the pipeline.
	layout := pageviews.Layout{Root: dir}
	return pageviews.Walk(ctx, out, layout, pageviews.GoVersion{}, cli.Logger(cfg.verbose))
}

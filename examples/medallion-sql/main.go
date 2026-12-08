// Command medallion-sql runs the medallion example, written in SQL, over
// four days. It prints the same output as examples/medallion.
//
//	go run ./examples/medallion-sql              # uses a new temporary folder
//	go run ./examples/medallion-sql -dir ./demo  # uses ./demo (must be new or empty)
//
// The pipeline is the .sql files in this folder. _edits/silver.sql is the
// edited silver.sql of day 3. The program copies the .sql files into the data
// folder, which becomes a project that the stream command line tool can run
// too: the .sql files, landing/ with the input files, and _lake/ with the
// tables and checkpoints.
package main

import (
	"context"
	"embed"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/uhstray-io/stream/examples/internal/cli"
	"github.com/uhstray-io/stream/examples/pageviews"
)

// sqlFiles are the .sql files of this folder, built into the program.
//
//go:embed *.sql _edits/*.sql
var sqlFiles embed.FS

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

	// 2. The .sql files name the landing folders with relative paths, such
	//    as 'landing/page_views/'. Work inside the data folder, so that
	//    they point into it.
	if err := os.Chdir(dir); err != nil {
		return err
	}

	// 3. Run the four days with the SQL version of the pipeline.
	layout := pageviews.Layout{Root: dir}
	version := pageviews.SQLVersion{Files: sqlFiles}
	return pageviews.Walk(ctx, out, layout, version, cli.Logger(cfg.verbose))
}

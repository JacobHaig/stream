// Command local runs the example pipelines on the local disk.
//
//	go run ./examples/local              # uses a new temporary folder
//	go run ./examples/local -dir ./demo  # uses ./demo (must be empty or new)
//	go run ./examples/local -v           # also prints the engine's event log
//
// The pipelines are in examples/sales/pipelines.go, and the steps this program
// takes are in examples/sales/walkthrough.go.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/uhstray-io/stream/examples/sales"
)

// config is what the command-line flags set.
type config struct {
	// dir is the folder for the input files, the tables and the
	// checkpoints. Empty means a new temporary folder.
	dir string
	// verbose prints the engine's event log to stderr.
	verbose bool
}

func main() {
	cfg := parseFlags()
	if err := run(context.Background(), cfg, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// parseFlags reads the command-line flags.
func parseFlags() config {
	var cfg config
	flag.StringVar(&cfg.dir, "dir", "", "folder for files, tables and checkpoints (default: a new temporary folder)")
	flag.BoolVar(&cfg.verbose, "v", false, "print the engine's event log to stderr")
	flag.Parse()
	return cfg
}

// run is the whole program. Tests call it directly.
func run(ctx context.Context, cfg config, out io.Writer) error {
	// 1. Choose the folder that holds everything.
	dir, err := chooseFolder(cfg.dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	// 2. Decide where the input files, the tables and the checkpoints go.
	//    All three are folders under dir.
	loc := sales.LocationsUnder(dir)

	// 3. Run the walkthrough.
	if err := sales.Walkthrough(ctx, out, loc, sales.NewLogger(cfg.verbose)); err != nil {
		return err
	}
	fmt.Fprintf(out, "\nThe files, tables and checkpoints are in %s\n", dir)
	return nil
}

// chooseFolder returns the absolute path of the data folder. With an empty
// dir it creates a new temporary folder. Otherwise dir must be new or empty:
// in a folder from an earlier run, the old files were already read, and the
// example would have nothing to do.
func chooseFolder(dir string) (string, error) {
	if dir == "" {
		return os.MkdirTemp("", "stream-example-")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	if len(entries) > 0 {
		return "", fmt.Errorf("folder %s is not empty: choose a new or empty folder", dir)
	}
	return filepath.Abs(dir)
}

// Command cdc-scd2 keeps every version of each customer from a stream of
// change events (AUTO CDC, SCD type 2). It reads two batches of change
// files and prints the history after each one. A late change in the second
// batch is put in its place in the history.
//
//	go run ./examples/cdc-scd2              # a new temporary folder, removed at the end
//	go run ./examples/cdc-scd2 -keep        # keep that folder and say where it is
//	go run ./examples/cdc-scd2 -dir ./demo  # uses ./demo (must be new or empty)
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

// firstBatch: seq orders the changes of one customer; op says what the
// change is.
//
//   - Ada is created with seq 2.
//   - Bo moves from "us" (seq 1) to "apac" (seq 2) and back to "us" (seq 3).
//     The seq 2 change comes last in the file, but the history puts it
//     between seq 1 and seq 3.
//   - Cy is created, then deleted (seq 2): the deletion closes Cy's version.
const firstBatch = `id,name,region,seq,op
1,Ada,eu,2,upsert
2,Bo,us,1,upsert
3,Cy,apac,1,upsert
2,Bo,us,3,upsert
2,Bo,apac,2,upsert
3,Cy,apac,2,delete
`

// secondBatch arrives later, with a late change: Ada with seq 1, before the
// version that is stored. It becomes Ada's first version, and it ends where
// the seq 2 version starts.
const secondBatch = `id,name,region,seq,op
1,Ada,nl,1,upsert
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
	// 1. Choose the folder that holds everything.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	landing := filepath.Join(dir, "landing", "customers")
	lake := filepath.Join(dir, "lake")

	// 2. Define the pipeline. The options are those of SCD type 1, plus
	//    SCD2(): the table keeps every version of each customer, with two
	//    more columns. __START_AT is the seq where the version starts, and
	//    __END_AT the seq where the next version starts. The current version
	//    has __END_AT NULL. A deleted customer has no current version.
	pipeline := stream.NewPipeline("crm", stream.Storage(lake))
	changes := pipeline.ReadFiles("customer_files", landing, stream.CSV)
	pipeline.AutoCDC("customer_history", changes,
		stream.Keys("id"),
		stream.SequenceBy("seq"),
		stream.DeleteWhen("op = 'delete'"),
		stream.Except("op", "seq"),
		stream.SCD2())

	// 3. Write the first batch, run the pipeline once, and print the
	//    history.
	if err := writeFile(filepath.Join(landing, "1.csv"), firstBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	if err := printTable(ctx, out, "customer_history after the first batch:", pipeline.TableLocation("customer_history")); err != nil {
		return err
	}

	// 4. Write the second batch, with Ada's late change, run again, and
	//    print the history. Ada now has two versions: nl from seq 1 to 2,
	//    then eu from seq 2 on.
	if err := writeFile(filepath.Join(landing, "2.csv"), secondBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	return printTable(ctx, out, "customer_history after the second batch:", pipeline.TableLocation("customer_history"))
}

// printTable prints the rows of the table at location under a title.
func printTable(ctx context.Context, out io.Writer, title, location string) error {
	table, err := stream.ReadSnapshot(ctx, location)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "\n%s\n", title)
	for _, line := range table.Lines() {
		fmt.Fprintf(out, "  %s\n", line)
	}
	return nil
}

// runOnce runs the pipeline with a new engine until it has read the files
// that are there, as a daily job would.
func runOnce(ctx context.Context, pipeline *stream.Pipeline, lake string) error {
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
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

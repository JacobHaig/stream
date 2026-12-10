// Command cdc-scd1 keeps the latest version of each customer from a stream
// of change events (AUTO CDC, SCD type 1). It reads two batches of change
// files, and prints the table after the first and what the second changed.
//
//	go run ./examples/cdc-scd1              # a new temporary folder, removed at the end
//	go run ./examples/cdc-scd1 -keep        # keep that folder and say where it is
//	go run ./examples/cdc-scd1 -dir ./demo  # uses ./demo (must be new or empty)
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

// firstBatch creates four customers and changes two of them. seq orders the
// changes of one customer; op says what the change is.
//
//   - Bo moves from "us" (seq 1) to "apac" (seq 2) and back to "us" (seq 3).
//     The seq 2 change comes last in the file: it is out of order. The table
//     ignores it, because seq 3 is newer.
//   - Di is created, then deleted (seq 2).
const firstBatch = `id,name,region,seq,op
1,Ada,eu,2,upsert
2,Bo,us,1,upsert
3,Cy,apac,1,upsert
4,Di,eu,1,upsert
2,Bo,us,3,upsert
2,Bo,apac,2,upsert
4,Di,eu,2,delete
`

// secondBatch arrives later.
//
//   - Cy moves from "apac" to "us" (seq 2).
//   - A late change for Ada with seq 1 arrives. The table already has seq 2
//     for Ada, which is newer, so nothing changes.
//   - Eve is created.
const secondBatch = `id,name,region,seq,op
3,Cy,us,2,upsert
1,Ada,nl,1,upsert
5,Eve,apac,1,upsert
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

	// 2. Define the pipeline. AutoCDC applies change events to one row per
	//    key:
	//
	//    - Keys("id") says which changes are about the same customer.
	//    - SequenceBy("seq") says which change is newer. An older change
	//      that arrives late is ignored.
	//    - DeleteWhen("op = 'delete'") says which changes delete the row.
	//    - Except("op", "seq") leaves those columns out of the table.
	pipeline := stream.NewPipeline("crm", stream.Storage(lake))
	changes := pipeline.ReadFiles("customer_files", landing, stream.CSV)
	pipeline.AutoCDC("customers", changes,
		stream.Keys("id"),
		stream.SequenceBy("seq"),
		stream.DeleteWhen("op = 'delete'"),
		stream.Except("op", "seq"))

	// 3. Write the first batch and run the pipeline once.
	if err := writeFile(filepath.Join(landing, "1.csv"), firstBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}

	// 4. Print the table: Bo is in "us" (seq 3 won over the late seq 2),
	//    and Di is gone.
	before, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("customers"))
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\ncustomers after the first batch:")
	for _, line := range before.Lines() {
		fmt.Fprintf(out, "  %s\n", line)
	}

	// 5. Write the second batch and run again. The checkpoints say that
	//    1.csv was read, so only 2.csv is read.
	if err := writeFile(filepath.Join(landing, "2.csv"), secondBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}

	// 6. Print what changed. An update is a row removed (-) and a row
	//    added (+). Ada's late change changed nothing.
	after, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("customers"))
	if err != nil {
		return err
	}
	added, removed := after.Changes(before)
	fmt.Fprintln(out, "\nWhat the second batch changed (- removed, + added):")
	for _, line := range removed {
		fmt.Fprintf(out, "  - %s\n", line)
	}
	for _, line := range added {
		fmt.Fprintf(out, "  + %s\n", line)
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

// Command table-read-back reads a stored table back with the public API:
// its rows, its schema, a preview, its version history, its schema history
// and its change feed. It first builds the table in two runs, so that there
// is some history to read.
//
//	go run ./examples/table-read-back              # a new temporary folder, removed at the end
//	go run ./examples/table-read-back -keep        # keep that folder and say where it is
//	go run ./examples/table-read-back -dir ./demo  # uses ./demo (must be new or empty)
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
	"github.com/uhstray-io/stream/table"
)

// firstBatch creates three customers.
const firstBatch = `id,name,region,seq
1,Ada,eu,1
2,Bo,us,1
3,Cy,apac,1
`

// secondBatch moves Bo to "eu", and has a new field, email.
const secondBatch = `id,name,region,seq,email
2,Bo,eu,2,bo@example.com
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
	// 1. Choose the folder, and define a pipeline with one table,
	//    "customers": the latest version of each customer (AUTO CDC).
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	landing := filepath.Join(dir, "landing", "customers")
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("crm", stream.Storage(lake))
	pipeline.AutoCDC("customers", pipeline.ReadFiles("customer_files", landing, stream.CSV),
		stream.Keys("id"), stream.SequenceBy("seq"), stream.Except("seq"))

	// 2. A table is a folder (or an s3:// URL). Its location is
	//    <storage>/<table name>; Pipeline.TableLocation returns it. Every
	//    function below takes only the location, so any program can read
	//    the table, not only the pipeline that writes it.
	location := pipeline.TableLocation("customers")
	fmt.Fprintf(out, "\nTable location: %s\n", location)

	// 3. Build the table from the first batch. Then open its change feed
	//    and remember where it ends now: an offset. A reader keeps such an
	//    offset to read, later, only what changed since.
	if err := writeFile(filepath.Join(landing, "1.csv"), firstBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	feed := table.Rows("customers_feed", location)
	mark, err := feed.Latest(ctx, nil)
	if err != nil {
		return err
	}

	// 4. Change the table with the second batch.
	if err := writeFile(filepath.Join(landing, "2.csv"), secondBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}

	// 5. The rows and the schema, as they are now.
	now, err := stream.ReadSnapshot(ctx, location)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "\nSchema: %s\n", now.Schema)
	fmt.Fprintln(out, "Rows (stream.ReadSnapshot):")
	for _, line := range now.Lines() {
		fmt.Fprintf(out, "  %s\n", line)
	}

	// 6. A preview: the first rows only, with the total. On an append-only table
	//    this reads only as many files as it needs.
	snapshot, err := table.Read(ctx, location, table.Limit(2))
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "\nPreview (table.Read, 2 rows of %d, version %d):\n", snapshot.Total, snapshot.Version)
	for value, copies := range snapshot.Rows.Rows() {
		for range copies {
			fmt.Fprintf(out, "  %s\n", stream.Record{Row: value, Schema: snapshot.Schema})
		}
	}

	// 7. The version history: one commit per run that changed the table.
	//    An update counts as one row removed and one row added.
	commits, err := table.Log(ctx, location)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\nVersions (table.Log):")
	for _, commit := range commits {
		writer := "compaction"
		if commit.Writer != nil {
			writer = fmt.Sprintf("pipeline %s, epoch %d", commit.Writer.Pipeline, commit.Epoch)
		}
		fmt.Fprintf(out, "  version %d: +%d -%d rows, %d rows in all (%s)\n",
			commit.Version, commit.RowsAdded, commit.RowsRemoved, *commit.Rows, writer)
	}

	// 8. The schema history: each schema, and the version it started at.
	history, err := table.SchemaHistory(ctx, location)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\nSchemas (table.SchemaHistory):")
	for _, schemaEntry := range history {
		fmt.Fprintf(out, "  from version %d: %s\n", schemaEntry.Version, schemaEntry.Schema)
	}

	// 9. The change feed since the offset of step 3: the rows the second
	//    batch added (+) and removed (-). An update is one of each. This is
	//    what another pipeline reads with pipeline.ReadTable(location), keeping
	//    its offset in its checkpoints.
	latest, err := feed.Latest(ctx, mark)
	if err != nil {
		return err
	}
	changes, err := feed.Read(ctx, mark, latest)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\nChanges since the first batch (table.Rows):")
	for record, weight := range stream.Records(changes) {
		sign := "+"
		if weight < 0 {
			sign = "-"
		}
		fmt.Fprintf(out, "  %s %s\n", sign, record)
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

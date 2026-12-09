// Command table-schema-evolution shows what happens when the input files
// gain a new field. A table that selects "*" gains the column; a table
// that names its columns does not; stored rows are not rewritten and read
// the new column as NULL.
//
//	go run ./examples/table-schema-evolution              # uses a new temporary folder
//	go run ./examples/table-schema-evolution -dir ./demo  # uses ./demo (must be new or empty)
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
	"github.com/uhstray-io/stream/table"
)

// day1 has three fields per page view.
const day1 = `{"user_id":1,"page":"/home","day":"2026-12-01"}
{"user_id":2,"page":"/cart","day":"2026-12-01"}
`

// day2 has a new field, "seq".
const day2 = `{"user_id":1,"page":"/pay","day":"2026-12-02","seq":1}
{"user_id":2,"page":"/home","day":"2026-12-02","seq":2}
`

// tables are the tables, in the order they are printed.
var tables = []string{"page_views_raw", "page_views", "page_views_slim"}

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
	landing := filepath.Join(dir, "landing", "page_views")
	lake := filepath.Join(dir, "lake")

	// 2. Bronze: read the files and store every row. The schema comes
	//    from the data. With AddNewColumns (the default, written out
	//    here), a new field in the files becomes a new column. The other
	//    modes are Rescue, FailOnNewColumns and NoEvolution.
	p := stream.NewPipeline("web", stream.Storage(lake))
	files := p.ReadFiles("page_view_files", landing, stream.JSON,
		stream.Evolve(stream.AddNewColumns))
	raw := p.StreamingTable("page_views_raw", files)

	// 3. Two silver tables. "*" follows the columns of bronze, so a new
	//    column appears here too. Named columns stay as they are.
	p.StreamingTable("page_views", raw.Select("*"))
	p.StreamingTable("page_views_slim", raw.Select("user_id", "page", "day"))

	// 4. Day 1: write the first file, run once, and print each table.
	if err := writeFile(filepath.Join(landing, "day1.jsonl"), day1); err != nil {
		return err
	}
	if err := runOnce(ctx, p, lake); err != nil {
		return err
	}
	fmt.Fprintln(out, "\n== Day 1: three fields ==")
	if err := printTables(ctx, out, p); err != nil {
		return err
	}

	// 5. Day 2: the new file has a "seq" field. Nothing in the pipeline
	//    changes. Run again and print each table: the day 1 rows are not
	//    rewritten, and read seq as NULL.
	if err := writeFile(filepath.Join(landing, "day2.jsonl"), day2); err != nil {
		return err
	}
	if err := runOnce(ctx, p, lake); err != nil {
		return err
	}
	fmt.Fprintln(out, "\n== Day 2: a new field, seq ==")
	if err := printTables(ctx, out, p); err != nil {
		return err
	}

	// 6. Every table keeps the history of its schema: the table version
	//    where each schema started, and how it changed.
	fmt.Fprintln(out, "\n== Schema history of page_views ==")
	history, err := table.SchemaHistory(ctx, p.TableLocation("page_views"))
	if err != nil {
		return err
	}
	for _, h := range history {
		fmt.Fprintf(out, "  schema %d, from table version %d: %s\n", h.SchemaVersion, h.Version, h.Schema)
		if h.SchemaVersion > 1 {
			for _, c := range h.Changes {
				fmt.Fprintf(out, "    %s\n", c)
			}
		}
	}
	return nil
}

// printTables prints the schema and the rows of each table.
func printTables(ctx context.Context, out io.Writer, p *stream.Pipeline) error {
	for _, name := range tables {
		s, err := stream.ReadSnapshot(ctx, p.TableLocation(name))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "\n%s (%s)\n", name, s.Schema)
		for _, line := range s.Lines() {
			fmt.Fprintf(out, "  %s\n", line)
		}
	}
	return nil
}

// runOnce runs the pipeline with a new engine until it has read the files
// that are there, as a daily job would.
func runOnce(ctx context.Context, p *stream.Pipeline, lake string) error {
	e := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := e.Add(p, engine.Triggered()); err != nil {
		return err
	}
	return e.Run(ctx)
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

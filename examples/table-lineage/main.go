// Command table-lineage shows where a table's columns and rows come from.
//
// It prints column lineage before any data exists, then runs the pipeline
// twice and prints, for one committed version, the exact files behind it.
//
//	go run ./examples/table-lineage              # a new temporary folder, removed at the end
//	go run ./examples/table-lineage -keep        # keep that folder and say where it is
//	go run ./examples/table-lineage -dir ./demo  # uses ./demo (must be new or empty)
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
	"strings"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/observe"
)

// Two days of orders. Each lands as one file.
const (
	dayOne = `{"id":1,"region":"eu","amount":10,"status":"paid"}
{"id":2,"region":"us","amount":20,"status":"void"}
`
	dayTwo = `{"id":3,"region":"eu","amount":30,"status":"paid"}
`
)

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
	// 1. A pipeline with two tables: paid orders, and a total per region.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	landing := filepath.Join(dir, "landing", "orders")
	lake := filepath.Join(dir, "lake")
	checkpoints := filepath.Join(dir, "checkpoints")
	pipeline := stream.NewPipeline("sales", stream.Storage(lake))
	orders := pipeline.ReadFiles("order_files", landing, stream.JSON)
	paid := pipeline.StreamingTable("paid",
		orders.Filter(stream.Col("status").Eq(stream.Lit("paid"))).
			Select(stream.Col("id"), stream.Col("region"), stream.Col("amount")))
	pipeline.MaterializedView("by_region",
		paid.GroupBy("region").Agg(stream.Sum("amount").As("total")))

	// 2. Column lineage needs no run. Day one's file is there so the
	//    source has a schema to bind against, but nothing has run: the
	//    lake is empty, there is no catalog, and no epoch has happened.
	//    The lineage below comes from the bound plan, so it answers now
	//    and it changes the moment the definition does.
	if err := writeFile(filepath.Join(landing, "day-001.json"), dayOne); err != nil {
		return err
	}
	info, err := observe.Describe(ctx, pipeline)
	if err != nil {
		return err
	}
	if info.CompileError != "" {
		return fmt.Errorf("compile: %s", info.CompileError)
	}
	graph := &lineage.Graph{}
	fmt.Fprintln(out, "\nColumn lineage, with no data yet:")
	for _, table := range info.Tables {
		graph.Add(*table.Lineage)
		fmt.Fprintf(out, "  %s (%s)\n", table.Name, short(table.Fingerprint))
		for _, column := range table.Lineage.Columns {
			fmt.Fprintf(out, "    %-8s %s\n", column.Name, describeColumn(column))
		}
	}

	// 3. Trace one column to its ends, through every hop. total is a sum
	//    of paid.amount, which is a copy of the source's amount; region
	//    and status are there too, because they chose which rows are in
	//    the sum.
	fmt.Fprintln(out, "\nby_region.total rests on:")
	for _, step := range graph.Sources(lineage.TableRef("sales", "by_region"), "total") {
		fmt.Fprintf(out, "  %s.%s (%s)\n", step.Ref, step.Column, step.Derivation)
	}

	// 4. The other direction, which is the question to ask before changing
	//    a column: what depends on the source's amount?
	fmt.Fprintln(out, "\nColumns that depend on order_files.amount:")
	for _, column := range graph.Impact(lineage.SourceRef("order_files"), "amount") {
		fmt.Fprintf(out, "  %s.%s\n", column.Ref, column.Column)
	}

	// 5. Now run it twice: day one, then day two.
	if err := runOnce(ctx, pipeline, checkpoints); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(landing, "day-002.json"), dayTwo); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, checkpoints); err != nil {
		return err
	}

	// 6. The runtime half: for each committed version of paid, the epochs
	//    that produced it and the files each of them read. It takes the
	//    table's location and nothing else -- no pipeline, no checkpoints
	//    and no service -- because each epoch leaves a small record of
	//    what it read beside the table, before anything commits.
	versions, err := lineage.Versions(ctx, pipeline.TableLocation("paid"), lineage.VersionOptions{})
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\nWhat each version of paid read:")
	for _, version := range versions {
		fmt.Fprintf(out, "  version %d (%s)\n", version.Version, short(version.DefinitionFingerprint))
		for _, epoch := range version.Epochs {
			fmt.Fprintf(out, "    epoch %d\n", epoch.Epoch)
			for _, read := range epoch.Reads {
				for _, file := range read.Files {
					fmt.Fprintf(out, "      %s: %s (%d bytes)\n", read.Source, filepath.Base(file.Key), file.Size)
				}
			}
		}
	}

	// 7. A static snapshot per table, under the lake, keyed by the definition
	//    fingerprint. It is a plain file: no service has to be running to
	//    read it, and an older definition's snapshot stays readable.
	store := lineage.Open(lake)
	for _, table := range info.Tables {
		if _, err := store.Write(ctx, *table.Lineage); err != nil {
			return err
		}
	}
	stored, err := store.Graph(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "\nRead back from %s:\n", filepath.Join("lake", "_catalog", "_lineage"))
	for _, table := range stored.Tables {
		reads := make([]string, 0, len(table.Inputs))
		for _, ref := range table.TableEdges() {
			reads = append(reads, ref.String())
		}
		fmt.Fprintf(out, "  %s.%s reads %s\n", table.Schema, table.Name, strings.Join(reads, ", "))
	}
	return nil
}

// describeColumn says in one line where a column comes from.
func describeColumn(column lineage.Column) string {
	if len(column.Edges) == 0 {
		return string(column.Origin)
	}
	parts := make([]string, 0, len(column.Edges))
	for _, edge := range column.Edges {
		parts = append(parts, fmt.Sprintf("%s.%s (%s)", edge.From, edge.Column, edge.Derivation))
	}
	return strings.Join(parts, ", ")
}

// short shortens a fingerprint for printing.
func short(fingerprint string) string {
	if len(fingerprint) > 8 {
		return fingerprint[:8]
	}
	return fingerprint
}

// runOnce runs the pipeline with a new engine until it has read the files
// that are there, as a daily job would.
func runOnce(ctx context.Context, pipeline *stream.Pipeline, checkpoints string) error {
	// CaptureLineage makes each epoch record what it read for each table.
	// It is off by default: it is the one part of lineage that costs an
	// epoch anything, one small object per table.
	pipelineEngine := engine.New(engine.Checkpoints(checkpoints), engine.CaptureLineage())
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

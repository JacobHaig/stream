// Command contracts shows data contracts: a table states the columns it
// promises, the keys its rows are unique by, and what it needs from its
// inputs. The engine checks the promise when it plans the pipeline and
// again before every epoch commits.
//
// It runs four pipelines over the same input, and prints what each one
// does:
//
//  1. a contract that the data meets, so everything commits;
//
//  2. a consumer whose declared requirement the producer no longer meets,
//     caught before anything is written;
//
//  3. a row that breaks the promise at run time, which commits nothing;
//
//  4. the same row under ON VIOLATION DROP, which keeps the good rows;
//
//  5. the same row under ON VIOLATION QUARANTINE, which keeps the good
//     rows and files the bad one with the rule it broke.
//
//     go run ./examples/contracts              # a new temporary folder, removed at the end
//     go run ./examples/contracts -keep        # keep that folder and say where it is
//     go run ./examples/contracts -dir ./demo  # uses ./demo (must be new or empty)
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

// goodOrders meets the contract below: every order has an id, and no two
// orders share one.
const goodOrders = `{"order_id":101,"customer":"ada","amount":120}
{"order_id":102,"customer":"bo","amount":80}
{"order_id":103,"customer":"ada","amount":30}
`

// badOrders adds a row with no order_id, which the contract promises is
// never NULL.
const badOrders = `{"order_id":104,"customer":"cy","amount":40}
{"customer":"dee","amount":50}
`

func main() {
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelError) // the example prints the failures itself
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
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	landing := filepath.Join(dir, "landing")
	if err := writeFile(filepath.Join(landing, "1.jsonl"), goodOrders); err != nil {
		return err
	}

	// 1. A contract the data meets.
	//
	// orders promises three columns. order_id is never NULL and no two
	// rows share one; the engine checks that against everything the table
	// already holds, so a duplicate a later file creates is caught too.
	//
	// per_customer declares what it needs from orders. That requirement is
	// checked when the pipeline is planned, so a change to orders that
	// breaks this view fails before any data moves.
	lake := filepath.Join(dir, "lake")
	sound := func() *stream.Pipeline {
		pipeline := stream.NewPipeline("shop", stream.Storage(lake))
		pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON),
			stream.Contract(
				stream.Column("order_id", stream.Int).NotNull(),
				stream.Column("customer", stream.String),
				stream.Column("amount", stream.Int),
			),
			stream.ContractKeys("order_id"),
			stream.ContractVersion("1.0"))
		pipeline.MaterializedView("per_customer",
			pipeline.ReadTable("orders").GroupBy("customer").Agg(stream.Sum("amount").As("spent")),
			stream.Contract(
				stream.Column("customer", stream.String),
				stream.Column("spent", stream.Int),
			),
			stream.Requires("orders",
				stream.Column("order_id", stream.Int).NotNull(),
				stream.Column("amount", stream.Int)))
		return pipeline
	}
	fmt.Fprintln(out, "\n1. A contract the data meets")
	if err := once(ctx, lake, sound()); err != nil {
		return fmt.Errorf("the sound pipeline should have run: %w", err)
	}
	if err := show(ctx, out, sound(), "orders", "per_customer"); err != nil {
		return err
	}

	// 2. A producer change that breaks a consumer's requirement. orders
	//    now promises amount as text. per_customer still needs a number,
	//    so planning fails and nothing is written.
	fmt.Fprintln(out, "\n2. A producer change that breaks a consumer")
	broken := stream.NewPipeline("shop", stream.Storage(lake))
	broken.StreamingTable("orders",
		broken.ReadFiles("order_files", landing, stream.JSON).
			SelectExpr("order_id", "customer", "cast(amount AS STRING) AS amount"),
		stream.Contract(
			stream.Column("order_id", stream.Int).NotNull(),
			stream.Column("customer", stream.String),
			stream.Column("amount", stream.String),
		),
		stream.ContractVersion("2.0"))
	broken.MaterializedView("per_customer",
		broken.ReadTable("orders").GroupBy("customer").Agg(stream.Count().As("orders")),
		stream.Contract(stream.Column("customer", stream.String), stream.Column("orders", stream.Int)),
		stream.Requires("orders", stream.Column("amount", stream.Int)))
	report(out, once(ctx, lake, broken))

	// 3. A row that breaks the promise at run time. The epoch commits
	//    nothing: the tables are exactly as step 1 left them.
	fmt.Fprintln(out, "\n3. A row that breaks the promise at run time")
	if err := writeFile(filepath.Join(landing, "2.jsonl"), badOrders); err != nil {
		return err
	}
	report(out, once(ctx, lake, sound()))
	if err := show(ctx, out, sound(), "orders"); err != nil {
		return err
	}

	// 4. The same row under ON VIOLATION DROP, in a lake of its own. The
	//    row with no order_id is dropped and the rest commits.
	fmt.Fprintln(out, "\n4. The same row under ON VIOLATION DROP")
	dropLake := filepath.Join(dir, "drop-lake")
	dropping := func() *stream.Pipeline {
		pipeline := stream.NewPipeline("shop", stream.Storage(dropLake))
		pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON),
			stream.Contract(
				stream.Column("order_id", stream.Int).NotNull(),
				stream.Column("customer", stream.String),
				stream.Column("amount", stream.Int),
			),
			stream.OnViolation(stream.ContractDrop))
		return pipeline
	}
	if err := once(ctx, dropLake, dropping()); err != nil {
		return fmt.Errorf("ON VIOLATION DROP should have run: %w", err)
	}
	if err := show(ctx, out, dropping(), "orders"); err != nil {
		return err
	}

	// 5. The same row under ON VIOLATION QUARANTINE. The good rows commit
	//    and the bad one goes to the table's quarantine table in the same
	//    epoch, saying which part of the promise it broke.
	fmt.Fprintln(out, "\n5. The same row under ON VIOLATION QUARANTINE")
	heldLake := filepath.Join(dir, "quarantine-lake")
	holding := func() *stream.Pipeline {
		pipeline := stream.NewPipeline("shop", stream.Storage(heldLake))
		pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON),
			stream.Contract(
				stream.Column("order_id", stream.Int).NotNull(),
				stream.Column("customer", stream.String),
				stream.Column("amount", stream.Int),
			),
			stream.OnViolation(stream.ContractQuarantine))
		return pipeline
	}
	if err := once(ctx, heldLake, holding()); err != nil {
		return fmt.Errorf("ON VIOLATION QUARANTINE should have run: %w", err)
	}
	if err := show(ctx, out, holding(), "orders"); err != nil {
		return err
	}
	return showQuarantine(ctx, out, holding(), "orders")
}

// showQuarantine prints the rows a table held back. The quarantine table is
// a sibling of the table. In front of the row's own columns it has _rules,
// naming the rules the row broke, and the source, the file and the byte the
// row was read from.
func showQuarantine(ctx context.Context, out io.Writer, pipeline *stream.Pipeline, name string) error {
	rows, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name)+"_quarantine")
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "  %s_quarantine:\n", name)
	for _, line := range rows.Lines() {
		fmt.Fprintf(out, "    %s\n", line)
	}
	return nil
}

// once runs a pipeline for one pass and returns what it did.
func once(ctx context.Context, lake string, pipeline *stream.Pipeline) error {
	pipelineEngine := engine.New(
		engine.Checkpoints(filepath.Join(lake, "_checkpoints")),
		engine.Logger(slog.New(slog.DiscardHandler)))
	if err := pipelineEngine.Add(pipeline, engine.Triggered()); err != nil {
		return err
	}
	return pipelineEngine.Run(ctx)
}

// report prints what a run did: the contract failure it found, or that it
// committed.
func report(out io.Writer, err error) {
	if err == nil {
		fmt.Fprintln(out, "  committed")
		return
	}
	fmt.Fprintf(out, "  refused: %v\n", err)
}

// show prints the named tables of a pipeline.
func show(ctx context.Context, out io.Writer, pipeline *stream.Pipeline, names ...string) error {
	for _, name := range names {
		rows, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "  %s:\n", name)
		for _, line := range rows.Lines() {
			fmt.Fprintf(out, "    %s\n", line)
		}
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

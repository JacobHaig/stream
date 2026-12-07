package pageviews

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"strings"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/examples/internal/tables"
	"github.com/uhstray-io/stream/storage"
	_ "github.com/uhstray-io/stream/storage/s3" // lets storage.Open open s3:// URLs
)

// Version is one way to write the pipeline: GoVersion or SQLVersion. It
// returns the pipeline as it is defined on a given day.
type Version interface {
	Pipeline(layout Layout, day Day) (*stream.Pipeline, error)
}

// GoVersion is the pipeline written in Go (pipeline.go).
type GoVersion struct{}

// Pipeline implements Version.
func (GoVersion) Pipeline(layout Layout, day Day) (*stream.Pipeline, error) {
	return GoPipeline(layout, day.SilverSkipsHealthChecks), nil
}

// SQLVersion is the pipeline written in SQL. Files holds the .sql files
// (the folder examples/medallion-sql). See SQLPipeline for the working
// folder it needs.
type SQLVersion struct {
	Files fs.FS
}

// Pipeline implements Version.
func (v SQLVersion) Pipeline(layout Layout, day Day) (*stream.Pipeline, error) {
	return SQLPipeline(layout, v.Files, day.SilverSkipsHealthChecks)
}

// Walk runs the four days one after the other, and prints what changed after
// each one.
func Walk(ctx context.Context, out io.Writer, layout Layout, version Version, logger *slog.Logger) error {
	for _, day := range Days {
		if _, err := RunDay(ctx, out, layout, version, day, logger); err != nil {
			return fmt.Errorf("day %d: %w", day.Number, err)
		}
	}
	return nil
}

// RunDay runs one day: drop the day's files, run the pipeline once, and
// print what changed. It returns the engine's status of the pipeline.
func RunDay(ctx context.Context, out io.Writer, layout Layout, version Version, day Day, logger *slog.Logger) (engine.Status, error) {
	fmt.Fprintf(out, "\n=== Day %d: %s ===\n", day.Number, day.Title)

	// 1. Read every table now, to compare with after the run.
	before, err := ReadTables(ctx, layout)
	if err != nil {
		return engine.Status{}, err
	}

	// 2. Drop the day's files into the landing folder.
	if err := writeFiles(ctx, layout, day.Files); err != nil {
		return engine.Status{}, err
	}
	printNewFiles(out, day.Files)

	// 3. Define the pipeline as it is today. On day 3 the silver
	//    definition is edited.
	p, err := version.Pipeline(layout, day)
	if err != nil {
		return engine.Status{}, err
	}

	// 4. Run it once, as a daily job would: a new engine that processes
	//    what is new and stops. Remember how many events the log had, so
	//    that step 5 can print only today's.
	oldEvents, err := engine.ReadEvents(ctx, layout.Checkpoints(), p.Name())
	if err != nil {
		return engine.Status{}, err
	}
	status, err := runOnce(ctx, layout, p, logger)
	if err != nil {
		return engine.Status{}, err
	}
	events, err := engine.ReadEvents(ctx, layout.Checkpoints(), p.Name())
	if err != nil {
		return engine.Status{}, err
	}
	today := events[len(oldEvents):]

	// 5. Print what changed.
	after, err := ReadTables(ctx, layout)
	if err != nil {
		return engine.Status{}, err
	}
	printSchemaChanges(out, today)
	printDecisions(out, status)
	printRules(out, status)
	printRowChanges(out, before, after, status, today)
	return status, nil
}

// ReadTables reads every table of the pipeline, by name.
func ReadTables(ctx context.Context, layout Layout) (map[string]tables.Snapshot, error) {
	snapshots := map[string]tables.Snapshot{}
	for _, name := range Tables {
		s, err := tables.Read(ctx, layout.Table(name))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		snapshots[name] = s
	}
	return snapshots, nil
}

// runOnce runs the pipeline with a new engine until it has processed the
// data that is there, and returns its status.
func runOnce(ctx context.Context, layout Layout, p *stream.Pipeline, logger *slog.Logger) (engine.Status, error) {
	e := engine.New(engine.Checkpoints(layout.Checkpoints()), engine.Logger(logger))
	if err := e.Add(p, engine.Triggered()); err != nil {
		return engine.Status{}, err
	}
	if err := e.Run(ctx); err != nil {
		return engine.Status{}, err
	}
	return e.Status()[0], nil
}

// writeFiles writes files into the landing folder. Each file is written in
// one step, so the pipeline never sees half a file.
func writeFiles(ctx context.Context, layout Layout, files []File) error {
	if len(files) == 0 {
		return nil
	}
	landing, err := storage.Open(ctx, layout.Landing())
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := landing.Put(ctx, f.Name, strings.NewReader(f.Content)); err != nil {
			return fmt.Errorf("write %s: %w", f.Name, err)
		}
	}
	return nil
}

package sales

import (
	"context"
	"fmt"
	"io"
	"log/slog"
)

// Walkthrough is the whole example, step by step. Both examples call it; they
// only differ in where the data lives (loc).
//
// It writes the first batch of files, runs the three pipelines, and prints
// every table. Then it writes the second batch, runs the pipelines again, and
// prints only what changed: the second run reads only the new files.
func Walkthrough(ctx context.Context, out io.Writer, loc Locations, logger *slog.Logger) error {
	// 1. Drop the first batch of files into the landing area.
	heading(out, "1. Write the first batch of files")
	if err := WriteFiles(ctx, loc.Landing, FirstBatch); err != nil {
		return err
	}
	printFileNames(out, FirstBatch)

	// 2. Run the three pipelines. They read every file that is there.
	heading(out, "2. Run the pipelines")
	if err := RunPipelines(ctx, out, loc, logger); err != nil {
		return err
	}

	// 3. Print every table. Keep the contents, so that step 6 can show
	//    what the second run changed.
	heading(out, "3. The tables after the first run")
	before, err := ReadTables(ctx, loc)
	if err != nil {
		return err
	}
	PrintTables(out, before)

	// 4. Drop the second batch of files.
	heading(out, "4. Write the second batch of files")
	if err := WriteFiles(ctx, loc.Landing, SecondBatch); err != nil {
		return err
	}
	printFileNames(out, SecondBatch)

	// 5. Run the pipelines again, with a new engine, as if the program had
	//    been restarted. The checkpoints say which files were already read,
	//    so only the new files are read.
	heading(out, "5. Run the pipelines again")
	if err := RunPipelines(ctx, out, loc, logger); err != nil {
		return err
	}

	// 6. Print what changed in each table.
	heading(out, "6. What the second run changed (+ added, - removed)")
	after, err := ReadTables(ctx, loc)
	if err != nil {
		return err
	}
	PrintChanges(out, before, after)
	return nil
}

// RunPipelines creates an engine with the three pipelines, runs it until
// every pipeline has processed the data that is there, and prints the status
// of each pipeline.
func RunPipelines(ctx context.Context, out io.Writer, loc Locations, logger *slog.Logger) error {
	e, err := NewEngine(loc, logger)
	if err != nil {
		return err
	}
	runErr := e.Run(ctx)
	PrintStatus(out, e.Status())
	return runErr
}

// heading prints a section title.
func heading(out io.Writer, title string) {
	fmt.Fprintf(out, "\n== %s ==\n\n", title)
}

// printFileNames prints the names of files that were written.
func printFileNames(out io.Writer, files []File) {
	for _, f := range files {
		fmt.Fprintf(out, "  wrote %s\n", f.Name)
	}
}

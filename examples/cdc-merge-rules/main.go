// Command cdc-merge-rules keeps one row per player from a feed of game
// events, with a merge rule per column (AUTO CDC ... ON UPDATE SET): keep
// the first value, take the highest, count, and ignore NULLs. It runs two
// batches, the second with a late event, then a full refresh, and prints
// the table after each.
//
//	go run ./examples/cdc-merge-rules              # a new temporary folder, removed at the end
//	go run ./examples/cdc-merge-rules -keep        # keep that folder and say where it is
//	go run ./examples/cdc-merge-rules -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"embed"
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

// project is this folder's pipeline, built into the program.
//
//go:embed players.sql
var project embed.FS

// firstBatch: Ada plays twice (seq 1 and 3; the seq 3 event has no
// email). Bo plays once. Cy plays once and is then deleted.
const firstBatch = `{"id":1,"seq":1,"name":"Ada","joined":"2026-01","best":10,"games":1,"email":"ada@old","op":"upsert"}
{"id":1,"seq":3,"name":"Ada","joined":"2026-03","best":7,"games":1,"email":null,"op":"upsert"}
{"id":2,"seq":1,"name":"Bo","joined":"2026-02","best":5,"games":1,"email":"bo@mail","op":"upsert"}
{"id":3,"seq":1,"name":"Cy","joined":"2026-02","best":3,"games":1,"email":"cy@mail","op":"upsert"}
{"id":3,"seq":2,"name":"Cy","joined":"2026-02","best":0,"games":0,"email":null,"op":"delete"}
`

// secondBatch: Ada's game with seq 2 arrives late, with her best score
// and a new email. Cy comes back after the delete.
const secondBatch = `{"id":1,"seq":2,"name":"Ada","joined":"2026-02","best":40,"games":1,"email":"ada@new","op":"upsert"}
{"id":3,"seq":3,"name":"Cy","joined":"2026-04","best":1,"games":1,"email":null,"op":"upsert"}
`

func main() {
	dir := flag.String("dir", "", "project folder (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	os.Exit(start(os.Stdout, *dir, *keep))
}

// start runs the example in dir, or in a project folder under a new
// temporary folder that it removes at the end, unless keep is given. It
// returns the exit code instead of exiting, so that the removal also runs
// after an error and after Ctrl-C.
func start(out io.Writer, dir string, keep bool) int {
	if dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		dir = filepath.Join(tmp, "league")
		if keep {
			defer fmt.Fprintln(out, "kept:", dir)
		} else {
			defer os.RemoveAll(tmp)
		}
		// run works inside the project folder, and Windows does not
		// remove the folder a program is in.
		if workDir, err := os.Getwd(); err == nil {
			defer os.Chdir(workDir)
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
	// 1. Make the project folder with players.sql. The SQL names the
	//    input folder with a relative path, so work inside the folder.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	if err := os.CopyFS(dir, project); err != nil {
		return err
	}
	if err := os.Chdir(dir); err != nil {
		return err
	}
	fmt.Fprintf(out, "Project folder: %s\n", dir)
	lake := filepath.Join(dir, "_lake")
	pipeline := stream.NewPipeline("league", stream.Storage(lake))
	if err := pipeline.LoadSQLDir(dir); err != nil {
		return err
	}

	// 2. The first batch. Ada: joined stays 2026-01, best is 10, games
	//    is 2, and the email of seq 1 stays, since seq 3 has none. Cy is
	//    deleted.
	if err := writeFile(filepath.Join(dir, "landing", "1.json"), firstBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	if err := printTable(ctx, out, pipeline, "players after the first batch:"); err != nil {
		return err
	}

	// 3. The second batch. The rules run in the order of seq, not in the
	//    order the events arrive: Ada's late seq 2 event goes between seq
	//    1 and seq 3, and her row is computed again from there. Cy's row
	//    after the delete starts again from its event, with no rule.
	if err := writeFile(filepath.Join(dir, "landing", "2.json"), secondBatch); err != nil {
		return err
	}
	if err := runOnce(ctx, pipeline, lake); err != nil {
		return err
	}
	if err := printTable(ctx, out, pipeline, "players after the second batch:"); err != nil {
		return err
	}

	// 4. A full refresh reads both batches again in one update. It gives
	//    the same table: the late event did not change the result.
	if err := runOnce(ctx, pipeline, lake, engine.FullRefresh()); err != nil {
		return err
	}
	return printTable(ctx, out, pipeline, "players after a full refresh:")
}

// printTable prints the players table under a title.
func printTable(ctx context.Context, out io.Writer, pipeline *stream.Pipeline, title string) error {
	players, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("players"))
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "\n"+title)
	for _, line := range players.Lines() {
		fmt.Fprintf(out, "  %s\n", line)
	}
	return nil
}

// runOnce runs the pipeline with a new engine until it has read the files
// that are there, as a daily job would.
func runOnce(ctx context.Context, pipeline *stream.Pipeline, lake string, options ...engine.PipelineOption) error {
	pipelineEngine := engine.New(engine.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := pipelineEngine.Add(pipeline, engine.Triggered(), options...); err != nil {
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

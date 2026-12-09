// Command run-continuous runs a pipeline continuously while new files
// arrive. The engine checks the folder every 200ms and processes each new
// file in an epoch, as it comes. The run stops by itself after -for.
//
//	go run ./examples/run-continuous              # runs for 3 seconds
//	go run ./examples/run-continuous -for 10s     # runs longer
//	go run ./examples/run-continuous -dir ./demo  # uses ./demo (must be new or empty)
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
)

// batches are the files that arrive while the pipeline runs, one after the
// other.
var batches = []string{
	`{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
`,
	`{"order_id":103,"customer_id":1,"amount":30}
`,
	`{"order_id":104,"customer_id":3,"amount":150}
{"order_id":105,"customer_id":2,"amount":20}
`,
}

func main() {
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder)")
	runFor := flag.Duration("for", 3*time.Second, "how long the pipeline runs before it stops")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	if err := run(context.Background(), os.Stdout, *dir, *runFor); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run is the whole example. The test calls it with a short runFor.
func run(ctx context.Context, out io.Writer, dir string, runFor time.Duration) error {
	// 1. Choose the folder that holds everything. The program prints from
	//    two goroutines (the file writer and the engine), so the output is
	//    shared under a lock.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	out = &lockedWriter{w: out}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	// 2. Define the pipeline: every order, and the spend of each customer.
	landing := filepath.Join(dir, "landing", "orders")
	if err := os.MkdirAll(landing, 0o755); err != nil {
		return err
	}
	lake := filepath.Join(dir, "lake")
	p := stream.NewPipeline("shop", stream.Storage(lake))
	orders := p.StreamingTable("orders", p.ReadFiles("order_files", landing, stream.JSON))
	spend := orders.GroupBy("customer_id").Agg(stream.Sum("amount").As("spent"))
	p.MaterializedView("spend_per_customer", spend)

	// 3. Make the engine. OnEvent prints each epoch as it is committed:
	//    which tables changed, and by how many rows.
	printEpoch := func(ev engine.Event) {
		if ev.Type != engine.EventEpochCommitted {
			return
		}
		for _, t := range ev.Tables {
			if t.Committed {
				fmt.Fprintf(out, "  epoch %d: %s +%d -%d\n", ev.Epoch, t.Name, t.Added, t.Removed)
			}
		}
	}
	e := engine.New(
		engine.Checkpoints(filepath.Join(lake, "_checkpoints")),
		engine.OnEvent(printEpoch),
	)

	// 4. Add the pipeline as Continuous: it processes what is there, waits
	//    200ms, and checks again, until the context ends.
	if err := e.Add(p, engine.Continuous(200*time.Millisecond)); err != nil {
		return err
	}

	// 5. Write the files while the pipeline runs: one batch at a time, a
	//    little apart. Each file is written under a temporary name, then
	//    renamed, so the engine never reads half a file.
	ctx, stop := context.WithTimeout(ctx, runFor)
	defer stop()
	go func() {
		pause := runFor / time.Duration(2*len(batches))
		for i, batch := range batches {
			time.Sleep(pause)
			name := fmt.Sprintf("batch-%d.jsonl", i+1)
			if err := writeFileAtomic(filepath.Join(landing, name), batch); err != nil {
				fmt.Fprintf(out, "write %s: %v\n", name, err)
				return
			}
			fmt.Fprintf(out, "wrote %s\n", name)
		}
	}()

	// 6. Run until the time is up. Canceling the context is the normal way
	//    to stop a continuous pipeline, so it is not an error.
	fmt.Fprintf(out, "\nRunning for %s; new files are processed as they arrive:\n", runFor)
	if err := e.Run(ctx); err != nil {
		return err
	}

	// 7. Print the tables as they are at the end.
	ctx = context.WithoutCancel(ctx)
	for _, name := range []string{"orders", "spend_per_customer"} {
		table, err := stream.ReadSnapshot(ctx, p.TableLocation(name))
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "\n%s:\n", name)
		for _, line := range table.Lines() {
			fmt.Fprintf(out, "  %s\n", line)
		}
	}
	return nil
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

// writeFileAtomic writes a file under a temporary name that starts with
// "_" (the source skips such names), then renames it.
func writeFileAtomic(path, content string) error {
	tmp := filepath.Join(filepath.Dir(path), "_"+filepath.Base(path))
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// lockedWriter lets two goroutines print without mixing their lines.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (l *lockedWriter) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(b)
}

// Command run-continuous runs a pipeline continuously while new files
// arrive. The engine checks the folder every 200ms and processes each new
// file in an epoch, as it comes. The run stops by itself after -for.
//
//	go run ./examples/run-continuous              # runs for 3 seconds
//	go run ./examples/run-continuous -for 10s     # runs longer
//	go run ./examples/run-continuous -keep        # keep the temporary folder and say where it is
//	go run ./examples/run-continuous -dir ./demo  # uses ./demo (must be new or empty)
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
	"sync"
	"sync/atomic"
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
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	runFor := flag.Duration("for", 30*time.Second, "the longest the pipeline runs; it stops as soon as every file is in")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only the engine's warnings and errors
	os.Exit(start(os.Stdout, *dir, *keep, *runFor))
}

// start runs the example in dir, or in a new temporary folder that it
// removes at the end, unless keep is given. It returns the exit code
// instead of exiting, so that the removal also runs after an error and
// after Ctrl-C.
func start(out io.Writer, dir string, keep bool, runFor time.Duration) int {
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
	if err := run(ctx, out, dir, runFor); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

// run is the whole example. The test calls it.
func run(ctx context.Context, out io.Writer, dir string, runFor time.Duration) error {
	// 1. Choose the folder that holds everything. The program prints from
	//    two goroutines (the file writer and the engine), so the output is
	//    shared under a lock.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	out = &lockedWriter{out: out}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	// 2. Define the pipeline: every order, and the spend of each customer.
	landing := filepath.Join(dir, "landing", "orders")
	if err := os.MkdirAll(landing, 0o755); err != nil {
		return err
	}
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orders := pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON))
	spend := orders.GroupBy("customer_id").Agg(stream.Sum("amount").As("spent"))
	pipeline.MaterializedView("spend_per_customer", spend)

	// 3. Make the engine. OnEvent prints each epoch as it is committed:
	//    which tables changed, and by how many rows. It also counts the
	//    orders, so the run ends as soon as every file is in; runFor is
	//    only the longest it waits.
	ctx, stop := context.WithTimeout(ctx, runFor)
	defer stop()
	var want int64
	for _, batch := range batches {
		want += int64(strings.Count(batch, "\n"))
	}
	var orderRows atomic.Int64
	printEpoch := func(event engine.Event) {
		if event.Type != engine.EventEpochCommitted {
			return
		}
		for _, table := range event.Tables {
			if table.Committed {
				fmt.Fprintf(out, "  epoch %d: %s +%d -%d\n", event.Epoch, table.Name, table.Added, table.Removed)
			}
			if table.Name == "orders" && orderRows.Add(table.Added) >= want {
				stop() // every order is in: end the run
			}
		}
	}
	pipelineEngine := engine.New(
		engine.Checkpoints(filepath.Join(lake, "_checkpoints")),
		engine.OnEvent(printEpoch),
	)

	// 4. Add the pipeline as Continuous: it processes what is there, waits
	//    200ms, and checks again, until the context ends.
	if err := pipelineEngine.Add(pipeline, engine.Continuous(200*time.Millisecond)); err != nil {
		return err
	}

	// 5. Write the files while the pipeline runs: one batch at a time, a
	//    little apart. Each file is written under a temporary name, then
	//    renamed, so the engine never reads half a file. The run waits for
	//    this goroutine (step 6), so nothing prints after it returns.
	var writer sync.WaitGroup
	writer.Go(func() {
		const pause = 300 * time.Millisecond
		for i, batch := range batches {
			select {
			case <-ctx.Done(): // the run ended: stop writing and printing
				return
			case <-time.After(pause):
			}
			name := fmt.Sprintf("batch-%d.jsonl", i+1)
			if err := writeFileAtomic(filepath.Join(landing, name), batch); err != nil {
				fmt.Fprintf(out, "write %s: %v\n", name, err)
				return
			}
			fmt.Fprintf(out, "wrote %s\n", name)
		}
	})

	// 6. Run until every order is in, or the time is up. Canceling the
	//    context is the normal way to stop a continuous pipeline, so it is
	//    not an error.
	fmt.Fprintf(out, "\nRunning (at most %s); new files are processed as they arrive:\n", runFor)
	if err := pipelineEngine.Run(ctx); err != nil {
		return err
	}
	writer.Wait() // the writer prints too, so let it finish before the tables

	// 7. Print the tables as they are at the end.
	ctx = context.WithoutCancel(ctx)
	for _, name := range []string{"orders", "spend_per_customer"} {
		table, err := stream.ReadSnapshot(ctx, pipeline.TableLocation(name))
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

// newFolder returns the absolute path of dir. dir must be new or empty:
// the files of an earlier run were read already, and the example would
// have nothing to do.
func newFolder(dir string) (string, error) {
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
	lock sync.Mutex
	out  io.Writer
}

func (writer *lockedWriter) Write(data []byte) (int, error) {
	writer.lock.Lock()
	defer writer.lock.Unlock()
	return writer.out.Write(data)
}

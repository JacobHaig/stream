// Command run-on-arrival runs a pipeline that starts an epoch soon after a
// file lands in its folder, instead of waiting for the next poll. The
// service looks at the folder four times a second, which costs about one
// stat while nothing arrives, and starts the epoch once the new input has
// stopped changing.
//
//	go run ./examples/run-on-arrival              # stops when every file is in
//	go run ./examples/run-on-arrival -for 30s     # wait longer
//	go run ./examples/run-on-arrival -keep        # keep the temporary folder and say where it is
//	go run ./examples/run-on-arrival -dir ./demo  # uses ./demo (must be new or empty)
//
// The program writes four files while the pipeline runs. The first three
// are renamed into place, the way the file source asks for. The fourth is
// written in pieces under its final name, which a writer that cannot
// rename does; the source's settle window (stream.SettleFor) leaves that
// file alone until it stops growing, so the whole file is read and no row
// is lost.
//
// The two settle windows are not the same thing. The trigger's window
// (schedule.OnArrival) decides when an update starts, and gathers a burst
// of files into few epochs. An update then runs epochs back to back until
// its input is consumed, and those later epochs ask the source for the
// files directly, so only the source's own window keeps a file that is
// still being written out of them.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// renamed are the files written under a temporary name and renamed into
// place, which makes them appear complete or not at all.
var renamed = []string{
	`{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
`,
	`{"order_id":103,"customer_id":1,"amount":30}
`,
	`{"order_id":104,"customer_id":3,"amount":150}
`,
}

// appended is written line by line under its final name, with a pause
// between the lines, by a writer that cannot rename a finished file into
// place.
var appended = []string{
	`{"order_id":105,"customer_id":2,"amount":20}
`,
	`{"order_id":106,"customer_id":3,"amount":60}
`,
}

// wantRows is how many orders the program writes in all.
var wantRows = countRows(renamed) + countRows(appended)

func main() {
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	runFor := flag.Duration("for", 30*time.Second, "the longest the pipeline runs; it stops as soon as every file is in")
	check := flag.Duration("check", 250*time.Millisecond, "how often the service looks at the folder")
	settle := flag.Duration("settle", 500*time.Millisecond, "how long the new input must stop changing before an epoch starts")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelWarn) // show only warnings and errors
	os.Exit(start(os.Stdout, *dir, *keep, *runFor, *check, *settle))
}

// start runs the example in dir, or in a new temporary folder that it
// removes at the end, unless keep is given. It returns the exit code
// instead of exiting, so that the removal also runs after an error and
// after Ctrl-C.
func start(out io.Writer, dir string, keep bool, runFor time.Duration, check time.Duration, settle time.Duration) int {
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
	if err := run(ctx, out, dir, runFor, check, settle); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

// run is the whole example. The test calls it.
func run(ctx context.Context, out io.Writer, dir string, runFor, check, settle time.Duration) error {
	// 1. Choose the folder that holds everything. The program prints from
	//    three goroutines, so the output is shared under a lock.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	out = &lockedWriter{out: out}
	fmt.Fprintf(out, "Data folder: %s\n", dir)

	// 2. Define the pipeline: every order, and the spend of each customer.
	//    SettleFor leaves a file alone until it has not been modified for
	//    settle, which is what the file written in pieces needs: every
	//    epoch asks the source for its files, so this is the only window
	//    that holds for all of them.
	landing := filepath.Join(dir, "landing", "orders")
	if err := os.MkdirAll(landing, 0o755); err != nil {
		return err
	}
	lake := filepath.Join(dir, "lake")
	pipeline := stream.NewPipeline("shop", stream.Storage(lake))
	orders := pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON, stream.SettleFor(settle)))
	spend := orders.GroupBy("customer_id").Agg(stream.Sum("amount").As("spent"))
	pipeline.MaterializedView("spend_per_customer", spend)

	// 3. Build the service and add the pipeline on the arrival trigger.
	//    OnArrival(check, settle) looks at the folder every check and
	//    starts an epoch once the new input has held still for settle.
	//    OnArrival(0, 0) takes the defaults, 250ms and 1s.
	ctx, stop := context.WithTimeout(ctx, runFor)
	defer stop()
	rec := observe.NewRecorder()
	svc := schedule.New(rec, nil, schedule.Checkpoints(filepath.Join(lake, "_checkpoints")))
	if err := svc.Add(ctx, pipeline, schedule.OnArrival(check, settle)); err != nil {
		return err
	}

	// 4. Print each update as it finishes, and end the run once every
	//    order is in. runFor is only the longest it waits.
	start := time.Now()
	seen := updatesSeen{}
	var waitGroup sync.WaitGroup
	waitGroup.Add(2)
	go func() {
		defer waitGroup.Done()
		watch(ctx, out, rec, start, stop, seen)
	}()

	// 5. Write the files while the pipeline runs.
	go func() {
		defer waitGroup.Done()
		write(ctx, out, landing, start, settle)
	}()

	// 6. Run until every order is in, or the time is up. Canceling the
	//    context is the normal way to stop a service, so it is not an
	//    error.
	fmt.Fprintf(out, "\nTrigger: %s. Files are processed as they land:\n", schedule.OnArrival(check, settle))
	err = svc.Run(ctx)
	waitGroup.Wait()
	seen.print(out, rec, start) // the update that ended the run finishes last
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}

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

// updatesSeen remembers the updates already printed, so each is printed
// once however often print is called.
type updatesSeen map[int64]bool

// print writes a line for every update of the pipeline that has finished
// since the last call.
func (seen updatesSeen) print(out io.Writer, rec *observe.Recorder, start time.Time) {
	for _, update := range rec.History("shop") {
		if seen[update.ID] || update.State == observe.UpdateRunning {
			continue
		}
		seen[update.ID] = true
		if update.Cause == observe.CauseStartup && update.Rows == 0 {
			continue // nothing was there when the service started
		}
		fmt.Fprintf(out, "  t+%4dms  update %d (%s): %d rows\n",
			time.Since(start).Milliseconds(), update.ID, update.Cause, update.Rows)
	}
}

// watch prints each update of the pipeline as it finishes and stops the run
// once every order is in.
func watch(ctx context.Context, out io.Writer, rec *observe.Recorder, start time.Time, stop context.CancelFunc, seen updatesSeen) {
	for {
		seen.print(out, rec, start)
		if rec.TableRows("shop")["orders"] >= wantRows {
			stop() // every order is in: end the run
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// write drops the files into the landing folder while the pipeline runs.
// The last file is written in pieces, leaving gaps well inside the settle
// window, so the source leaves it alone until the writer is done.
func write(ctx context.Context, out io.Writer, landing string, start time.Time, settle time.Duration) {
	pause := func(delay time.Duration) bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(delay):
			return true
		}
	}
	for i, body := range renamed {
		if !pause(2 * settle) { // far enough apart to get an epoch each
			return
		}
		name := fmt.Sprintf("batch-%d.jsonl", i+1)
		if err := writeRenamed(filepath.Join(landing, name), body); err != nil {
			fmt.Fprintf(out, "write %s: %v\n", name, err)
			return
		}
		fmt.Fprintf(out, "  t+%4dms  wrote %s (renamed into place)\n", time.Since(start).Milliseconds(), name)
	}

	// The last file is appended to under its final name, a line at a
	// time. The settle window holds the epoch back until it is done.
	if !pause(2 * settle) {
		return
	}
	name := "batch-slow.jsonl"
	file, err := os.Create(filepath.Join(landing, name))
	if err != nil {
		fmt.Fprintf(out, "create %s: %v\n", name, err)
		return
	}
	defer file.Close()
	for i, line := range appended {
		if _, err := io.WriteString(file, line); err != nil {
			fmt.Fprintf(out, "write %s: %v\n", name, err)
			return
		}
		fmt.Fprintf(out, "  t+%4dms  wrote line %d of %s (still open)\n", time.Since(start).Milliseconds(), i+1, name)
		if !pause(settle / 4) { // well inside the window, so the file is held
			return
		}
	}
	fmt.Fprintf(out, "  t+%4dms  closed %s\n", time.Since(start).Milliseconds(), name)
}

// writeRenamed writes a file under a temporary name that starts with "_"
// (the source skips such names), then renames it. A renamed file appears
// complete or not at all, so it can be read as soon as it is seen.
func writeRenamed(path, content string) error {
	tmp := filepath.Join(filepath.Dir(path), "_"+filepath.Base(path))
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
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

func countRows(batches []string) int64 {
	var rows int64
	for _, batch := range batches {
		rows += int64(strings.Count(batch, "\n"))
	}
	return rows
}

// lockedWriter lets several goroutines print without mixing their lines.
type lockedWriter struct {
	lock sync.Mutex
	out  io.Writer
}

func (writer *lockedWriter) Write(data []byte) (int, error) {
	writer.lock.Lock()
	defer writer.lock.Unlock()
	return writer.out.Write(data)
}

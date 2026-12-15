// Command run-budgets shows a cost budget stopping a pipeline that costs
// more than it was allowed, and what happens on either side of that line.
//
//	go run ./examples/run-budgets                 # the whole run
//	go run ./examples/run-budgets -keep           # keep the temporary folder and say where it is
//	go run ./examples/run-budgets -dir ./demo     # uses ./demo (must be new or empty)
//
// The program runs the same input through two pipelines. One declares no
// budget and reads every file. The other declares a limit of two rows an
// epoch with the pause action, and stops after the epoch that passes it.
//
// Three things the run makes visible:
//
//   - The epoch that passes the limit commits whole. A budget never stops
//     a pipeline in the middle of an epoch, because that is what keeps the
//     output exactly-once. The limit is therefore passed by at most one
//     epoch's usage, and the program prints by how much.
//   - The pause is durable. It is written to the pipeline's event log, so
//     the second service in this program — a new one, over the same
//     checkpoints — finds the pipeline still paused without being told.
//   - Resuming it finishes the work, and the two pipelines end with
//     exactly the same rows. A budget decides when work runs, never what
//     it produces.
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
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// batches are the files the program drops, one per line of input.
var batches = []string{
	`{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
`,
	`{"order_id":104,"customer_id":3,"amount":150}
{"order_id":105,"customer_id":2,"amount":20}
{"order_id":106,"customer_id":3,"amount":60}
`,
}

// rowLimit is the budget: two rows an epoch. rows_per_epoch counts the
// rows an epoch reads from the pipeline's sources, each once however many
// tables it reaches, so the single epoch that reads both files above reads
// six and passes the limit comfortably.
const rowLimit = 2

func main() {
	dir := flag.String("dir", "", "folder for the input files, tables and checkpoints (default: a new temporary folder, removed at the end)")
	keep := flag.Bool("keep", false, "keep the temporary folder instead of removing it")
	flag.Parse()
	slog.SetLogLoggerLevel(slog.LevelError) // a budget pause logs a warning; the program prints its own
	os.Exit(start(os.Stdout, *dir, *keep))
}

// start runs the example in dir, or in a new temporary folder that it
// removes at the end, unless keep is given. It returns the exit code
// instead of exiting, so the removal also runs after an error.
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
	// 1. Two landing folders with the same files, so the two pipelines
	//    read the same input and can be compared at the end.
	dir, err := newFolder(dir)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Data folder: %s\n", dir)
	plainLanding, budgetedLanding := filepath.Join(dir, "plain-in"), filepath.Join(dir, "budgeted-in")
	for _, landing := range []string{plainLanding, budgetedLanding} {
		if err := drop(landing); err != nil {
			return err
		}
	}

	// 2. The same pipeline twice. The only difference is the budget: two
	//    rows an epoch, and pause when that is passed. A limit is a
	//    dimension, a number in its unit, a window and what to do.
	lake := filepath.Join(dir, "lake")
	checkpoints := filepath.Join(lake, "_checkpoints")
	plain := orders("plain", lake, plainLanding)
	budgeted := orders("budgeted", lake, budgetedLanding,
		budget.RowsPerEpochLimit(rowLimit, budget.Pause))

	fmt.Fprintf(out, "\nBudget on 'budgeted': %s\n", budget.RowsPerEpochLimit(rowLimit, budget.Pause))
	fmt.Fprintf(out, "'plain' declares none, so nothing about it is measured.\n")

	// 3. First service. Both pipelines run on demand, so the program
	//    decides when an update happens and nothing is a race.
	first := schedule.New(observe.NewRecorder(), nil, schedule.Checkpoints(checkpoints))
	if err := first.Add(ctx, plain, schedule.Manual()); err != nil {
		return err
	}
	if err := first.Add(ctx, budgeted, schedule.Manual()); err != nil {
		return err
	}
	stopFirst, firstDone := serve(ctx, first)

	fmt.Fprintf(out, "\nFirst run\n")
	if err := update(ctx, first, "plain"); err != nil {
		return err
	}
	if err := update(ctx, first, "budgeted"); err != nil {
		return err
	}
	report(out, first, "plain")
	report(out, first, "budgeted")

	// 4. The epoch that passed the limit committed whole: that is the
	//    overshoot, and it is bounded by one epoch's worth of rows.
	used := usedRows(first, "budgeted")
	fmt.Fprintf(out, "\n  The limit is %d rows an epoch and the epoch that passed it read %.0f\n", rowLimit, used)
	fmt.Fprintf(out, "  (each order once, though it reached a table and a materialized view).\n")
	fmt.Fprintf(out, "  It committed whole, which is the one-epoch overshoot a budget allows:\n")
	fmt.Fprintf(out, "  a pipeline is never stopped part way through an epoch.\n")

	// 5. Stop the service and start another one over the same
	//    checkpoints, with no memory of the first. The pause is in the
	//    pipeline's event log, so the new service finds it.
	stopFirst()
	if err := wait(firstDone); err != nil {
		return err
	}
	fmt.Fprintf(out, "\nRestart\n  The service stopped. Starting a new one over the same checkpoints.\n")

	second := schedule.New(observe.NewRecorder(), nil, schedule.Checkpoints(checkpoints))
	if err := second.Add(ctx, plain, schedule.Manual()); err != nil {
		return err
	}
	if err := second.Add(ctx, budgeted, schedule.Manual()); err != nil {
		return err
	}
	stopSecond, secondDone := serve(ctx, second)
	defer func() {
		stopSecond()
		_ = wait(secondDone)
	}()
	report(out, second, "budgeted")

	// 6. Asking it to run changes nothing while it is held.
	if err := update(ctx, second, "budgeted"); err != nil {
		return err
	}
	rows, err := countRows(ctx, budgeted)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "  Asked it to run anyway: nothing ran, and it still holds the %d orders\n", rows)
	fmt.Fprintf(out, "  the epoch before the pause committed.\n")

	// 7. Resume it and let it finish. Raising the limit in stream.yaml
	//    would do the same; the pause is measured against the
	//    declaration, not stored as a verdict.
	fmt.Fprintf(out, "\nResume\n")
	for range len(batches) + 1 {
		if err := second.Resume("budgeted"); err != nil {
			return err
		}
		if err := update(ctx, second, "budgeted"); err != nil {
			return err
		}
		done, err := countRows(ctx, budgeted)
		if err != nil {
			return err
		}
		if done >= rowsIn(batches) {
			break
		}
	}
	report(out, second, "budgeted")

	// 8. The two pipelines end with the same rows. A budget decides when
	//    work runs, never what it produces.
	fmt.Fprintf(out, "\nResult\n")
	same, err := compare(ctx, out, plain, budgeted)
	if err != nil {
		return err
	}
	if !same {
		return errors.New("the budgeted pipeline committed different rows from the plain one")
	}
	fmt.Fprintf(out, "  The budgeted pipeline committed exactly what the plain one did.\n")
	return nil
}

// orders builds the pipeline: every order, and the spend of each customer.
func orders(name, lake, landing string, limits ...budget.Limit) *stream.Pipeline {
	pipeline := stream.NewPipeline(name, stream.Storage(filepath.Join(lake, name)), stream.Budget(limits...))
	rows := pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON))
	pipeline.MaterializedView("spend_per_customer", rows.GroupBy("customer_id").Agg(stream.Sum("amount").As("spent")))
	return pipeline
}

// serve starts a service in the background and returns how to stop it and
// where its result arrives.
func serve(ctx context.Context, service *schedule.Service) (context.CancelFunc, chan error) {
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- service.Run(runCtx) }()
	for !service.Healthy() {
		time.Sleep(5 * time.Millisecond)
	}
	for ready, _ := service.Ready(); !ready; ready, _ = service.Ready() {
		time.Sleep(5 * time.Millisecond)
	}
	return stop, done
}

// wait takes the result of a stopped service. A canceled context is how a
// service is stopped, so it is not an error.
func wait(done chan error) error {
	err := <-done
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	return err
}

// update runs one update of a pipeline and waits for it. A paused
// pipeline is left alone, which is what being paused means.
func update(ctx context.Context, service *schedule.Service, name string) error {
	if err := service.RunNow(name); err != nil {
		return err
	}
	for {
		snapshot, known := service.Snapshot(name)
		if !known {
			return fmt.Errorf("pipeline %s is not registered", name)
		}
		if snapshot.CurrentUpdate == nil && snapshot.Queued == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// report prints where a pipeline stands, and its budget when it has one.
func report(out io.Writer, service *schedule.Service, name string) {
	snapshot, known := service.Snapshot(name)
	if !known {
		return
	}
	fmt.Fprintf(out, "  %-9s %-8s", name, snapshot.State)
	if snapshot.Budget == nil {
		fmt.Fprintf(out, " no budget\n")
		return
	}
	for _, limit := range snapshot.Budget.Limits {
		fmt.Fprintf(out, " %s %.0f/%.0f %s", limit.Dimension, limit.Used, limit.Limit, limit.State)
	}
	if snapshot.Budget.Held {
		fmt.Fprintf(out, " (held by %s)", snapshot.Budget.HeldBy)
	}
	fmt.Fprintln(out)
}

// usedRows is what the pipeline's rows_per_epoch limit has measured.
func usedRows(service *schedule.Service, name string) float64 {
	status, known := service.BudgetStatus(name)
	if !known {
		return 0
	}
	for _, one := range status {
		if one.Dimension == budget.RowsPerEpoch {
			return one.Used
		}
	}
	return 0
}

// compare prints both pipelines' spend tables and reports whether they
// match.
func compare(ctx context.Context, out io.Writer, plain, budgeted *stream.Pipeline) (bool, error) {
	var lines [2][]string
	for i, pipeline := range []*stream.Pipeline{plain, budgeted} {
		table, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("spend_per_customer"))
		if err != nil {
			return false, err
		}
		lines[i] = table.Lines()
		fmt.Fprintf(out, "  %s spend_per_customer:\n", pipeline.Name())
		for _, line := range lines[i] {
			fmt.Fprintf(out, "    %s\n", line)
		}
	}
	return strings.Join(lines[0], "\n") == strings.Join(lines[1], "\n"), nil
}

// countRows is how many rows a pipeline's orders table holds.
func countRows(ctx context.Context, pipeline *stream.Pipeline) (int64, error) {
	table, err := stream.ReadSnapshot(ctx, pipeline.TableLocation("orders"))
	if err != nil {
		return 0, err
	}
	return int64(len(table.Lines())), nil
}

// rowsIn is how many rows the program writes in all.
func rowsIn(files []string) int64 {
	var rows int64
	for _, file := range files {
		rows += int64(strings.Count(file, "\n"))
	}
	return rows
}

// drop writes every batch into a new landing folder.
func drop(landing string) error {
	if err := os.MkdirAll(landing, 0o755); err != nil {
		return err
	}
	for i, body := range batches {
		name := filepath.Join(landing, fmt.Sprintf("batch-%d.jsonl", i+1))
		temporary := filepath.Join(landing, fmt.Sprintf("_batch-%d.jsonl", i+1))
		if err := os.WriteFile(temporary, []byte(body), 0o644); err != nil {
			return err
		}
		if err := os.Rename(temporary, name); err != nil {
			return err
		}
	}
	return nil
}

// newFolder returns the absolute path of dir. dir must be new or empty.
func newFolder(dir string) (string, error) {
	if entries, _ := os.ReadDir(dir); len(entries) > 0 {
		return "", fmt.Errorf("folder %s is not empty: choose a new or empty folder", dir)
	}
	return filepath.Abs(dir)
}

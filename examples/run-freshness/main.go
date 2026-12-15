// Command run-freshness declares how far behind its source a table may
// fall, lets it fall behind, and prints what the service says about it.
//
//	go run ./examples/run-freshness              # about ten seconds
//	go run ./examples/run-freshness -keep        # keep the temporary folder and say where it is
//	go run ./examples/run-freshness -dir ./demo  # uses ./demo (must be new or empty)
//
// The pipeline has a short bound (warn after 1s, breach after 2s) and a
// manual trigger, so nothing reads the file that lands: the backlog ages
// until the service says the table is stale. The program then asks for an
// update, the backlog clears, and the service says the table is fresh
// again.
//
// Freshness is measured on the service's own wall-clock timer, not when an
// update runs, so a pipeline that is stalled, paused or failing is still
// checked. The measure here is the default, backlog age: now minus the
// landing time of the oldest input that is available and not yet
// committed, and 0 when nothing waits. A quiet source therefore never
// looks stale, however long ago the table last committed.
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
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

func main() { os.Exit(start(os.Stdout, flags())) }

// options are the command's flags.
type options struct {
	dir  string
	keep bool
	wait time.Duration
}

func flags() options {
	var opts options
	flag.StringVar(&opts.dir, "dir", "", "folder to work in (default: a new temporary folder)")
	flag.BoolVar(&opts.keep, "keep", false, "keep the folder and print where it is")
	flag.DurationVar(&opts.wait, "for", 20*time.Second, "give up after this long")
	flag.Parse()
	return opts
}

// start prepares the folder and runs the example.
func start(out io.Writer, opts options) int {
	dir := opts.dir
	if dir == "" {
		made, err := os.MkdirTemp("", "stream-freshness-")
		if err != nil {
			fmt.Fprintln(out, "error:", err)
			return 1
		}
		dir = made
		if opts.keep {
			fmt.Fprintln(out, "working in", dir)
		} else {
			defer os.RemoveAll(dir)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, out, dir, opts.wait); err != nil {
		fmt.Fprintln(out, "error:", err)
		return 1
	}
	return 0
}

// bound is the freshness the table declares: a warning after a second,
// a breach after two. Real bounds are minutes; these are short so that the
// example finishes while you watch it.
var bound = freshness.Declaration{
	Measure:    freshness.BacklogAge,
	WarnAfter:  time.Second,
	ErrorAfter: 2 * time.Second,
}

// run starts the service, lets the backlog age past the bound, then reads
// the waiting file and watches the table recover.
func run(ctx context.Context, out io.Writer, dir string, wait time.Duration) error {
	landing := filepath.Join(dir, "landing")
	if err := os.MkdirAll(landing, 0o755); err != nil {
		return err
	}
	pipeline := stream.NewPipeline("orders", stream.Storage(filepath.Join(dir, "lake")))
	raw := pipeline.ReadFiles("order_files", landing+"/", stream.JSON)
	pipeline.StreamingTable("orders", raw, stream.Freshness(bound))

	recorder := observe.NewRecorder()
	service := schedule.New(recorder, observe.NewMetrics(),
		schedule.Checkpoints(filepath.Join(dir, "checkpoints")),
		schedule.Logger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		schedule.FreshnessCheck(200*time.Millisecond))
	// A manual trigger: nothing reads the file until the program asks, so
	// the backlog ages and the bound is missed.
	if err := service.Add(ctx, pipeline, schedule.Manual(), schedule.Freshness(bound)); err != nil {
		return err
	}

	runCtx, stop := context.WithTimeout(ctx, wait)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- service.Run(runCtx) }()

	fmt.Fprintf(out, "Table orders declares: warn after %s, breach after %s, measured as %s.\n",
		bound.WarnAfter, bound.ErrorAfter, bound.Of())
	started := time.Now()
	say := func(format string, args ...any) {
		fmt.Fprintf(out, "  t+%-6s %s\n", time.Since(started).Round(100*time.Millisecond), fmt.Sprintf(format, args...))
	}

	if err := drop(landing, "part-001.json"); err != nil {
		return err
	}
	say("a file landed; nothing reads it yet")
	if err := awaitLevel(runCtx, service, "breach"); err != nil {
		return err
	}
	status := service.Freshness("orders")[0]
	say("the service says: %s (%s behind, caused by %s)", status.Level,
		time.Duration(status.AgeSeconds*float64(time.Second)).Round(100*time.Millisecond), status.Cause)

	if err := service.RunNow("orders"); err != nil {
		return err
	}
	say("asked for an update")
	if err := awaitLevel(runCtx, service, "ok"); err != nil {
		return err
	}
	say("the service says: fresh again, nothing is waiting")

	fmt.Fprintln(out, "\nEvents the service recorded:")
	for _, event := range recorder.Events(observe.EventFilter{Pipeline: "orders"}) {
		if len(event.Type) > 10 && event.Type[:10] == "freshness_" {
			fmt.Fprintf(out, "  %s: %s\n", event.Type, event.Message)
		}
	}
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

// drop writes one JSON Lines file into the landing folder, under a
// temporary name that is renamed into place so the file is never half seen.
func drop(landing, name string) error {
	temp := filepath.Join(landing, "."+name)
	if err := os.WriteFile(temp, []byte(`{"order_id":101,"amount":120}`+"\n"), 0o644); err != nil {
		return err
	}
	return os.Rename(temp, filepath.Join(landing, name))
}

// awaitLevel waits until the table reaches a freshness level.
func awaitLevel(ctx context.Context, service *schedule.Service, level string) error {
	for {
		for _, status := range service.Freshness("orders") {
			if status.Level == level {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the table never reached %q", level)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

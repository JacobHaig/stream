// Command run-serve runs a SQL project as a service, with the dashboard, an
// HTTP API and metrics, as `stream serve` does. While it runs, the program
// drops an input file and watches the update arrive through the API.
//
//	go run ./examples/run-serve              # stops by itself after a few seconds
//	go run ./examples/run-serve -wait        # stays up until Ctrl-C: open the dashboard
//	go run ./examples/run-serve -keep        # keep the temporary folder and say where it is
//	go run ./examples/run-serve -dir ./demo  # uses ./demo (must be new or empty)
//
// The temporary folder is removed when the program ends, unless -keep is
// given.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/server"
)

// project is the project folder: stream.yaml and the .sql files of the two
// pipelines, built into the program.
//
//go:embed project
var project embed.FS

// orders is the input file the program drops while the service runs.
const orders = `{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
`

// options are what the command-line flags set.
type options struct {
	dir     string        // the project folder; empty means a new temporary folder
	keep    bool          // keep the temporary folder
	addr    string        // the listen address
	runFor  time.Duration // how long the service stays up after the demo
	wait    bool          // stay up until Ctrl-C instead
	verbose bool          // print the service's log
}

func main() {
	var opts options
	flag.StringVar(&opts.dir, "dir", "", "project folder (default: a new temporary folder, removed at the end)")
	flag.BoolVar(&opts.keep, "keep", false, "keep the temporary folder instead of removing it")
	flag.StringVar(&opts.addr, "addr", "127.0.0.1:8081", "listen address of the dashboard and API")
	flag.DurationVar(&opts.runFor, "for", 5*time.Second, "how long the service stays up after the demo")
	flag.BoolVar(&opts.wait, "wait", false, "stay up until Ctrl-C, to look at the dashboard")
	flag.BoolVar(&opts.verbose, "v", false, "print the service's log (every engine event) to stderr")
	flag.Parse()
	os.Exit(start(os.Stdout, opts))
}

// start runs the example in opts.dir, or in a project folder under a new
// temporary folder that it removes at the end, unless -keep is given. It
// returns the exit code instead of exiting, so that the removal also runs
// after an error and after Ctrl-C.
func start(out io.Writer, opts options) int {
	if opts.dir == "" {
		tmp, err := os.MkdirTemp("", "stream-example-")
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			return 1
		}
		opts.dir = filepath.Join(tmp, "shop")
		if opts.keep {
			defer fmt.Fprintln(out, "kept:", opts.dir)
		} else {
			defer os.RemoveAll(tmp)
		}
		// run works inside the project folder, and Windows does not
		// remove the folder a program is in.
		if workingDir, err := os.Getwd(); err == nil {
			defer os.Chdir(workingDir)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, out, opts); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

// run is the whole example. The test calls it with the address
// 127.0.0.1:0 (any free port) and no time to stay up.
func run(ctx context.Context, out io.Writer, opts options) error {
	// 1. Make the project folder from this example's project/ folder. The
	//    SQL names the input folder with a relative path, so work inside
	//    the project folder, as `stream serve` does.
	dir, err := newFolder(opts.dir)
	if err != nil {
		return err
	}
	files, err := fs.Sub(project, "project")
	if err != nil {
		return err
	}
	if err := os.CopyFS(dir, files); err != nil {
		return err
	}
	landing := filepath.Join(dir, "landing", "orders")
	if err := os.MkdirAll(landing, 0o755); err != nil {
		return err
	}
	if err := os.Chdir(dir); err != nil {
		return err
	}
	fmt.Fprintf(out, "Project folder: %s\n", dir)

	// 2. Load stream.yaml: the pipelines, their triggers and the server
	//    settings. Build the server from it. Options given here override
	//    the config: the address, and a quieter log unless -v.
	cfg, err := config.Load(filepath.Join(dir, "stream.yaml"))
	if err != nil {
		return err
	}
	level := slog.LevelWarn
	if opts.verbose {
		level = slog.LevelInfo
	}
	listening := make(chan string, 1)
	srv, err := server.FromConfig(cfg,
		server.Address(opts.addr),
		server.Logger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))),
		server.OnListen(func(addr string) { listening <- addr }))
	if err != nil {
		return err
	}

	// 3. Start the service. It runs until ctx is canceled, or until Ctrl-C.
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()
	var api string
	select {
	case addr := <-listening:
		api = "http://" + addr
	case err := <-done:
		return fmt.Errorf("the server did not start (if the port is taken, choose another with -addr): %w", err)
	}
	fmt.Fprintf(out, "\nDashboard: %s/\nAPI:       %s/api/pipelines\nMetrics:   %s/metrics\n", api, api, api)

	// 4. Wait for the update the service runs when it starts. There are no
	//    files yet, so it finds nothing to do.
	if _, err := waitForUpdate(ctx, api, "ingest", 1); err != nil {
		return err
	}
	fmt.Fprintln(out, "\nThe service is running. landing/orders/ is empty.")

	// 5. Drop an input file into landing/orders/. Write it under a name
	//    that starts with "_" (the source skips such names), then rename
	//    it, so it is never read half written.
	tmp := filepath.Join(landing, "_1.jsonl")
	if err := os.WriteFile(tmp, []byte(orders), 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(landing, "1.jsonl")); err != nil {
		return err
	}
	fmt.Fprintln(out, "Dropped landing/orders/1.jsonl.")

	// 6. The next check of ingest finds the file and runs an update. Then
	//    reports runs, because it reads a table of ingest. Ask the API for
	//    both updates, and for the rows of reports.spend_per_customer.
	for _, pipeline := range []string{"ingest", "reports"} {
		finishedUpdate, err := waitForUpdate(ctx, api, pipeline, 2)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "  %s: update %s, cause %s, %s\n", pipeline, finishedUpdate.UpdateID, finishedUpdate.Cause, finishedUpdate.State)
	}
	var tablePreview preview
	if err := getJSON(api+"/api/tables/reports/spend_per_customer/preview", &tablePreview); err != nil {
		return err
	}
	fmt.Fprintf(out, "\nGET /api/tables/reports/spend_per_customer/preview (version %d):\n", tablePreview.Version)
	for _, row := range tablePreview.Rows {
		var parts []string
		for i, column := range tablePreview.Columns {
			parts = append(parts, fmt.Sprintf("%s=%v", column.Name, row[i]))
		}
		fmt.Fprintf(out, "  %s\n", strings.Join(parts, " "))
	}

	// 7. Stay up for a while (or until Ctrl-C with -wait), then stop
	//    cleanly: canceling the context stops the service.
	if opts.wait {
		fmt.Fprintf(out, "\nOpen %s/ to see the pipelines. Ctrl-C to stop.\n", api)
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		fmt.Fprintln(out, "Stopped.")
		return nil
	}
	fmt.Fprintf(out, "\nThe service stops in %s (use -wait to keep it up).\n", opts.runFor)
	select {
	case <-time.After(opts.runFor):
	case err := <-done:
		return err
	}
	stop()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	fmt.Fprintln(out, "Stopped.")
	return nil
}

// update is the part of an update summary that the example prints.
type update struct {
	UpdateID string `json:"id"`
	Cause    string `json:"cause"`
	State    string `json:"state"`
}

// preview is the part of a table preview that the example prints.
type preview struct {
	Version int64 `json:"version"`
	Columns []struct {
		Name string `json:"name"`
	} `json:"columns"`
	Rows [][]any `json:"rows"`
}

// waitForUpdate asks the API every 100ms for the updates of pipeline, until
// the update with that number has finished, and returns it. It gives up
// after 30s.
func waitForUpdate(ctx context.Context, api, pipeline string, updateNumber int) (update, error) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		var list struct{ Updates []update }
		if err := getJSON(api+"/api/pipelines/"+pipeline+"/updates", &list); err == nil {
			// Updates come newest first.
			if len(list.Updates) >= updateNumber {
				wanted := list.Updates[len(list.Updates)-updateNumber]
				if wanted.State == "completed" || wanted.State == "failed" || wanted.State == "waiting" {
					return wanted, nil
				}
			}
		}
		if time.Now().After(deadline) {
			return update{}, fmt.Errorf("pipeline %s has no update %d after 30s", pipeline, updateNumber)
		}
		select {
		case <-ctx.Done():
			return update{}, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// getJSON reads the JSON at url into result.
func getJSON(url string, result any) error {
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(result)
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

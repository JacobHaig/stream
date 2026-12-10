// Command idlepoll measures what one idle source check costs.
//
// Between updates the service checks every source on the pipeline's
// trigger: it asks the source for its latest offset and for its backlog.
// When no file has landed since the last check, both calls must report
// "nothing new". This program fills a folder with files, reads them all
// once, and then times those two calls on the unchanged folder.
//
//	go run ./bench/cmd/idlepoll                  # 10000 files, 20 polls
//	go run ./bench/cmd/idlepoll -files 1000
//	go run ./bench/cmd/idlepoll -dir ./scratch   # keep the folder
//
// The numbers are wall-clock medians over -polls calls, printed with the
// slowest and fastest call, so a single run says how noisy it was.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
)

type order struct {
	ID     int    `json:"order_id"`
	Who    string `json:"customer_id"`
	Amount int    `json:"amount"`
}

// backlogger is the optional source method the service calls each check to
// show how much input waits.
type backlogger interface {
	Backlog(ctx context.Context, from []byte) (files int, bytes int64, err error)
}

func main() {
	n := flag.Int("files", 10000, "how many files to put in the folder")
	polls := flag.Int("polls", 20, "how many idle checks to time")
	dir := flag.String("dir", "", "folder to use (default: a new temporary folder, removed at the end)")
	flag.Parse()
	if err := run(*n, *polls, *dir); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(n, polls int, dir string) error {
	if dir == "" {
		d, err := os.MkdirTemp("", "idlepoll-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(d)
		dir = d
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	fmt.Printf("folder %s with %d files\n", dir, n)
	if err := fill(dir, n); err != nil {
		return err
	}

	ctx := context.Background()
	src := files.Source[order]("orders", dir, format.JSONLines[order]())
	bl, _ := src.(backlogger)
	if bl == nil {
		return fmt.Errorf("the files source no longer has a Backlog method")
	}

	// Catch up once: after this the offset holds every file, which is the
	// state the service is in while it waits for the next file.
	caughtUp, err := src.Latest(ctx, nil)
	if err != nil {
		return err
	}
	if len(caughtUp) == 0 {
		return fmt.Errorf("the source found no files in %s", dir)
	}

	latest := make([]time.Duration, polls)
	backlog := make([]time.Duration, polls)
	for i := range polls {
		t0 := time.Now()
		got, err := src.Latest(ctx, caughtUp)
		latest[i] = time.Since(t0)
		if err != nil {
			return err
		}
		if string(got) != string(caughtUp) {
			return fmt.Errorf("poll %d found new input in a folder that did not change", i)
		}
		t0 = time.Now()
		files, _, err := bl.Backlog(ctx, caughtUp)
		backlog[i] = time.Since(t0)
		if err != nil {
			return err
		}
		if files != 0 {
			return fmt.Errorf("poll %d reports a backlog of %d files in a folder that did not change", i, files)
		}
	}
	report("Latest ", latest)
	report("Backlog", backlog)
	report("both   ", sum(latest, backlog))
	return nil
}

// fill writes n one-row JSON Lines files into dir.
func fill(dir string, n int) error {
	for i := range n {
		line := fmt.Sprintf("{\"order_id\":%d,\"customer_id\":\"c%d\",\"amount\":%d}\n", i, i%100, i%997)
		name := filepath.Join(dir, fmt.Sprintf("part-%06d.jsonl", i))
		if err := os.WriteFile(name, []byte(line), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func sum(a, b []time.Duration) []time.Duration {
	out := make([]time.Duration, len(a))
	for i := range a {
		out[i] = a[i] + b[i]
	}
	return out
}

func report(name string, d []time.Duration) {
	s := slices.Clone(d)
	slices.Sort(s)
	fmt.Printf("%s per idle check: median %v  (fastest %v, slowest %v, %d calls)\n",
		name, s[len(s)/2], s[0], s[len(s)-1], len(s))
}

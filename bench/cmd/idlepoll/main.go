// Command idlepoll measures what one idle source check costs.
//
// Between updates the service checks every source on the pipeline's
// trigger: it asks the source for its latest offset and for its backlog.
// When no file has landed since the last check, both calls must report
// "nothing new". This program fills a folder with files, reads them all
// once, lets the folder settle, and then times those two calls on the
// unchanged folder.
//
//	go run ./bench/cmd/idlepoll                  # 10000 files
//	go run ./bench/cmd/idlepoll -files 1000
//	go run ./bench/cmd/idlepoll -dir ./scratch   # keep the folder
//
// A cheap check can be faster than the clock can measure, so the checks
// are timed in a block that is doubled until it lasts long enough to time,
// and the printed cost is the block divided by the number of checks. The
// block count is printed with it.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
)

// minBlock is how long a timed block must last to be worth dividing. The
// clock behind time.Since is coarse on Windows (about a millisecond), so a
// shorter block would mostly measure the clock.
const minBlock = 200 * time.Millisecond

type order struct {
	ID     int    `json:"order_id"`
	Who    string `json:"customer_id"`
	Amount int    `json:"amount"`
}

// backlogger is the optional source method the service calls each check to
// show how much input waits.
type backlogger interface {
	Backlog(ctx context.Context, from []byte) (files int, bytes int64, oldest time.Time, err error)
}

func main() {
	n := flag.Int("files", 10000, "how many files to put in the folder")
	settle := flag.Duration("settle", 3*time.Second, "how long to leave the folder alone before timing, so a check that watches the folder's modification time can trust it")
	dir := flag.String("dir", "", "folder to use (default: a new temporary folder, removed at the end)")
	flag.Parse()
	if err := run(*n, *settle, *dir); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(n int, settle time.Duration, dir string) error {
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
	// state the service is in while it waits for the next one.
	caughtUp, err := src.Latest(ctx, nil)
	if err != nil {
		return err
	}
	if len(caughtUp) == 0 {
		return fmt.Errorf("the source found no files in %s", dir)
	}
	time.Sleep(settle)

	latest := func() error {
		got, err := src.Latest(ctx, caughtUp)
		if err != nil {
			return err
		}
		if string(got) != string(caughtUp) {
			return fmt.Errorf("a folder that did not change reports new input")
		}
		return nil
	}
	backlog := func() error {
		files, _, _, err := bl.Backlog(ctx, caughtUp)
		if err != nil {
			return err
		}
		if files != 0 {
			return fmt.Errorf("a folder that did not change reports a backlog of %d files", files)
		}
		return nil
	}
	if err := report("Latest ", latest); err != nil {
		return err
	}
	if err := report("Backlog", backlog); err != nil {
		return err
	}
	return report("both   ", func() error {
		if err := latest(); err != nil {
			return err
		}
		return backlog()
	})
}

// report times call in blocks, doubling the block until it lasts minBlock,
// and prints what one call cost. The first call is not timed: a source
// that remembers the folder has nothing to remember yet.
func report(name string, call func() error) error {
	if err := call(); err != nil {
		return err
	}
	for checks := 1; ; checks *= 2 {
		start := time.Now()
		for range checks {
			if err := call(); err != nil {
				return err
			}
		}
		if d := time.Since(start); d >= minBlock || checks >= 1<<22 {
			fmt.Printf("%s per idle check: %v  (%d checks in %v)\n", name, d/time.Duration(checks), checks, d)
			return nil
		}
	}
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

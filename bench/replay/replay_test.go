package replay

import (
	"context"
	"flag"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/storage"
)

var update = flag.Bool("update", false, "rewrite the golden files of the sizes the tests run")

// runSmall runs a small replay in a temporary folder and fails the test if
// it could not finish. onEvent, if not nil, sees every engine event.
func runSmall(t *testing.T, cfg Config, onEvent func(engine.Event)) *Result {
	t.Helper()
	if cfg.Dir == "" {
		cfg.Dir = t.TempDir()
	}
	cfg.OnEvent = onEvent
	res, err := Run(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// TestSmall runs the small replay: every check after every batch, and the
// final numbers against the golden file.
func TestSmall(t *testing.T) {
	smallAgainstGolden(t, Small, 0)
}

// TestSmallMoney runs the small replay with a decimal measure: every view
// has an exact price, read as a DECIMAL(10, 2) from its digits, and a gold
// view sums and averages them per page while corrections and resent files
// update the events. Its golden file is its own, so the others hold.
func TestSmallMoney(t *testing.T) {
	smallAgainstGolden(t, SmallMoney, 0)
}

// spineMemoryLimit is the memory limit of a spine-backed replay, of which a
// third goes to the state. It is small on purpose: a share the small
// replay's join does not fit in is what makes the run write and merge runs
// and read keys back from disk, which is the path under test.
const spineMemoryLimit = 48 << 20

// TestSmallOnTheSpine runs the same small replay with the join's state on
// local disk. It is held to the same golden file as TestSmall: the golden
// is a row count and a weighted checksum of each table, and both are sums
// over the table's rows, so neither depends on the order the rows were
// written in. The two backends differ in that order and in nothing the
// golden records.
func TestSmallOnTheSpine(t *testing.T) {
	smallAgainstGolden(t, Small, spineMemoryLimit)
}

func smallAgainstGolden(t *testing.T, size Size, limit int64) {
	t.Helper()
	res, err := Run(context.Background(), Config{Size: size, Seed: 1, Dir: t.TempDir(), MemoryLimit: limit})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range res.Failures {
		t.Error(f)
	}
	path := GoldenPath(".", size.Name)
	if *update {
		if limit > 0 {
			return // the in-memory run writes the golden
		}
		if err := WriteGolden(path, res.Summary); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, ok, err := ReadGolden(path)
	if err != nil || !ok {
		t.Fatalf("read %s: %v (exists %v); run with -update to write it", path, err, ok)
	}
	if d := DiffGolden(res.Summary, want); d != "" {
		t.Errorf("summary differs from %s (GOMAXPROCS=%d, memory limit %d):\n%s", path, runtime.GOMAXPROCS(0), limit, d)
	}
	w := res.Worst()
	t.Logf("%d batches in %s, worst ratio %.3f at batch %d (%s)", len(res.Batches), res.Wall, w.Ratio(), w.Batch, w.MaxNode)
}

// TestChecksCatchUnknownFile slips a file into the landing folder that the
// oracle does not know about, and expects the checks to say so.
func TestChecksCatchUnknownFile(t *testing.T) {
	dir := t.TempDir()
	g := NewGen(Small, 1)
	res, err := Run(context.Background(), Config{Size: Small, Seed: 1, Dir: dir, Batches: 3, Log: func(s BatchStat) {
		if s.Batch != 0 {
			return
		}
		// Slot 5's views, under a name the schedule never uses.
		land, err := storage.Open(t.Context(), filepath.Join(dir, "landing"))
		if err != nil {
			t.Error(err)
			return
		}
		if _, _, err := g.WriteTo(t.Context(), land, Delivery{Views, 5, 9}, nil); err != nil {
			t.Error(err)
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(res.Failures, "\n")
	for _, want := range []string{
		"batch 1: source \"source events_raw_files\" read 2050 rows, the batch delivered 50",
		"batch 1: table events_raw committed +2050 -0, the oracle's difference is +50 -0",
		"batch 1: table views_per_page:",
		"batch 1: table events has",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("failures do not contain %q:\n%s", want, all)
		}
	}
}

// TestContinuous writes the first batches back to back while a continuous
// engine reads them, then checks the final tables.
func TestContinuous(t *testing.T) {
	res, err := Run(context.Background(), Config{Size: Small, Seed: 1, Dir: t.TempDir(), Batches: 12, Continuous: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range res.Failures {
		t.Error(f)
	}
}

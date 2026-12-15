package engine

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// epochCost is what one epoch of the medallion pipeline costs in objects
// and sync calls on local disk. Where fsync is the durability point
// (everything but macOS) each object costs two: the file and its
// directory. The budget is a regression guard: it is the measured cost
// plus a little room, and a change that needs more has to say why.
//
// The test runs one epoch per Run, so the budget also pays for what a Run
// costs once: taking and letting go of the checkpoint lease (ADR-0024),
// two objects and four sync calls. It pays for the file source's read set
// as well: one segment an epoch, and a second in the epoch that merges
// four of them.
type epochCost struct {
	objects int64
	syncs   int64
}

const (
	maxEpochObjects = 21
	maxEpochSyncs   = 34

	// arrivalGap is the time between the landing files. It is more than the
	// two seconds after which a file source settles what it has read, so
	// every epoch pays for that: one segment of the read set. Files that
	// arrived as fast as the test runs would settle only on a slow machine.
	arrivalGap = 10 * time.Second
)

// measureEpochs runs n epochs of the medallion pipeline on local disk and
// returns what each one wrote. The counts are process-wide, so this test
// does not run in parallel with others.
func measureEpochs(t *testing.T, epochs int) []epochCost {
	t.Helper()
	dir := t.TempDir()
	list := &lake{t: t, landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"), ckpt: filepath.Join(dir, "ckpt")}
	arrived := time.Now().Add(-time.Hour)
	arrive := func(rows string) {
		t.Helper()
		list.drop(rows)
		entries, err := os.ReadDir(list.landing)
		if err != nil {
			t.Fatal(err)
		}
		arrived = arrived.Add(arrivalGap)
		newest := filepath.Join(list.landing, entries[len(entries)-1].Name())
		if err := os.Chtimes(newest, arrived, arrived); err != nil {
			t.Fatal(err)
		}
	}
	arrive(`{"id":0,"user":"a","amount":10}`)
	list.mustRun(medallion(list, "")) // creates the tables and the folders
	out := make([]epochCost, 0, epochs)
	for i := range epochs {
		arrive(`{"id":` + string(rune('1'+i)) + `,"user":"b","amount":4}`)
		before := storage.LocalSyncStats()
		list.mustRun(medallion(list, ""))
		got := storage.LocalSyncStats().Sub(before)
		out = append(out, epochCost{objects: got.Writes, syncs: got.FullSyncs + got.Barriers + got.PlainSyncs})
		t.Logf("epoch %d: %+v", i+2, got)
	}
	return out
}

func TestEpochSyncBudget(t *testing.T) {
	for i, cost := range measureEpochs(t, 4) {
		if cost.objects > maxEpochObjects {
			t.Errorf("epoch %d wrote %d objects, budget %d", i+2, cost.objects, maxEpochObjects)
		}
		if cost.syncs > maxEpochSyncs {
			t.Errorf("epoch %d made %d sync calls, budget %d", i+2, cost.syncs, maxEpochSyncs)
		}
	}
	if runtime.GOOS == "darwin" {
		t.Log("macOS: the sync calls above are mostly barriers; one full flush per epoch is checked by TestEpochSyncs")
	}
}

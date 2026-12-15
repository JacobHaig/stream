package engine

import (
	"path/filepath"
	"runtime"
	"testing"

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
// two objects and four sync calls.
type epochCost struct {
	objects int64
	syncs   int64
}

const (
	maxEpochObjects = 19
	maxEpochSyncs   = 30
)

// measureEpochs runs n epochs of the medallion pipeline on local disk and
// returns what each one wrote. The counts are process-wide, so this test
// does not run in parallel with others.
func measureEpochs(t *testing.T, epochs int) []epochCost {
	t.Helper()
	dir := t.TempDir()
	list := &lake{t: t, landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"), ckpt: filepath.Join(dir, "ckpt")}
	list.drop(`{"id":0,"user":"a","amount":10}`)
	list.mustRun(medallion(list, "")) // creates the tables and the folders
	out := make([]epochCost, 0, epochs)
	for i := range epochs {
		list.drop(`{"id":` + string(rune('1'+i)) + `,"user":"b","amount":4}`)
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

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
type epochCost struct {
	objects int64
	syncs   int64
}

const (
	maxEpochObjects = 20
	maxEpochSyncs   = 42
)

// measureEpochs runs n epochs of the medallion pipeline on local disk and
// returns what each one wrote. The counts are process-wide, so this test
// does not run in parallel with others.
func measureEpochs(t *testing.T, n int) []epochCost {
	t.Helper()
	dir := t.TempDir()
	l := &lake{t: t, landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"), ckpt: filepath.Join(dir, "ckpt")}
	l.drop(`{"id":0,"user":"a","amount":10}`)
	l.mustRun(medallion(l, "")) // creates the tables and the folders
	out := make([]epochCost, 0, n)
	for i := range n {
		l.drop(`{"id":` + string(rune('1'+i)) + `,"user":"b","amount":4}`)
		before := storage.LocalSyncStats()
		l.mustRun(medallion(l, ""))
		got := storage.LocalSyncStats().Sub(before)
		out = append(out, epochCost{objects: got.Writes, syncs: got.FullSyncs + got.Barriers + got.PlainSyncs})
		t.Logf("epoch %d: %+v", i+2, got)
	}
	return out
}

func TestEpochSyncBudget(t *testing.T) {
	for i, c := range measureEpochs(t, 4) {
		if c.objects > maxEpochObjects {
			t.Errorf("epoch %d wrote %d objects, budget %d", i+2, c.objects, maxEpochObjects)
		}
		if c.syncs > maxEpochSyncs {
			t.Errorf("epoch %d made %d sync calls, budget %d", i+2, c.syncs, maxEpochSyncs)
		}
	}
	if runtime.GOOS == "darwin" {
		t.Log("macOS: the sync calls above are mostly barriers; one full flush per epoch is checked by TestEpochSyncs")
	}
}

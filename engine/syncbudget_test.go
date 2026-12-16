package engine

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// An epoch pays for the file and directory syncs for each durable object.
// The budget includes two lease writes per Run (ADR-0024), one read set
// segment per epoch and another in the epoch that merges four segments.
const (
	maxEpochObjects = 21
	maxEpochSyncs   = 34

	// On macOS the group orders writes with barriers and flushes once
	// (ADR-0011). Concurrent writes can share a barrier. With GOMAXPROCS=1
	// we measured ten barriers plus one when read set segments merge.
	maxEpochBarriers = 11
	leaseSyncs       = 4 // file and directory at both acquisition and release

	// arrivalGap is the time between the landing files. It is more than the
	// two seconds after which a file source settles what it has read, so
	// every epoch pays for that: one segment of the read set. Files that
	// arrived as fast as the test runs would settle only on a slow machine.
	arrivalGap = 10 * time.Second
)

// measureEpochs runs n epochs of the medallion pipeline on local disk and
// returns what each one wrote. The counts are process-wide, so this test
// does not run in parallel with others.
func measureEpochs(t *testing.T, epochs int) []storage.SyncStats {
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
	out := make([]storage.SyncStats, 0, epochs)
	for i := range epochs {
		arrive(`{"id":` + string(rune('1'+i)) + `,"user":"b","amount":4}`)
		before := storage.LocalSyncStats()
		list.mustRun(medallion(list, ""))
		got := storage.LocalSyncStats().Sub(before)
		out = append(out, got)
		t.Logf("epoch %d: %+v", i+2, got)
	}
	return out
}

func TestEpochSyncBudget(t *testing.T) {
	for i, cost := range measureEpochs(t, 4) {
		if cost.Writes > maxEpochObjects {
			t.Errorf("epoch %d wrote %d objects, budget %d", i+2, cost.Writes, maxEpochObjects)
		}
		syncs := cost.FullSyncs + cost.PlainSyncs
		if runtime.GOOS == "darwin" {
			if cost.FullSyncs != leaseSyncs+1 {
				t.Errorf("epoch %d made %d full syncs, want four for the lease and one for the epoch", i+2, cost.FullSyncs)
			}
			if cost.Barriers > maxEpochBarriers {
				t.Errorf("epoch %d made %d barriers, budget %d", i+2, cost.Barriers, maxEpochBarriers)
			}
			syncs-- // the group flush is separate from file and directory syncs
		}
		if syncs > maxEpochSyncs {
			t.Errorf("epoch %d made %d file and directory syncs, budget %d", i+2, syncs, maxEpochSyncs)
		}
	}
}

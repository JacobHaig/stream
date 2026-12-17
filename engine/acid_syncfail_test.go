package engine

import (
	"errors"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/crashfs"
	"github.com/uhstray-io/stream/storage"
)

// TestFailedSyncStopsTheEpoch: a write that fails the way a failed device
// sync does must stop the run, not be retried.
//
// A failed fsync is not a transient error. On Linux and macOS the kernel
// drops the data it could not write and reports the error once, so a retry
// that succeeds says nothing about the writes of the attempt that failed.
// Retrying would commit the epoch on the strength of a sync that only
// looked successful, which is the one way an epoch can be reported durable
// when it is not. storage.ErrSyncFailed is sticky in the device and
// permanent to the engine, so the run stops with the error, and the next
// process recovers from what is really on disk.
func TestFailedSyncStopsTheEpoch(t *testing.T) {
	testCase := acidCases()[0] // medallion
	store := crashfs.New()
	lake := crashLake(t, store, 0)
	lake.drop(testCase.days[0]...)
	testCase.mustRun(t, lake, 0)

	// The reference: the same days with nothing failing.
	refStore := crashfs.New()
	ref := crashLake(t, refStore, 0)
	ref.drop(testCase.days[0]...)
	ref.drop(testCase.days[1]...)
	testCase.mustRun(t, ref, 1)
	want := snap(t, ref, testCase.tables)

	// The epoch's commit record fails as a lost sync would.
	lake.drop(testCase.days[1]...)
	failed := false
	store.FailWrites(func(key string) error {
		if !failed && isCommitKey(key) {
			failed = true
			return storage.ErrSyncFailed
		}
		return nil
	})

	engine := New(testOpts(lake.ckpt)...)
	if err := engine.Add(testCase.def(lake, 1), Triggered()); err != nil {
		t.Fatal(err)
	}
	err := engine.Run(t.Context())
	if !errors.Is(err, storage.ErrSyncFailed) {
		t.Fatalf("run = %v, want %v", err, storage.ErrSyncFailed)
	}
	if !failed {
		t.Fatal("the commit record was never written, so nothing was tested")
	}
	if status := statusOf(t, engine, testCase.def(lake, 1).Name()); status.Retries != 0 {
		t.Errorf("%d retries, want none: a failed sync must not be retried", status.Retries)
	}

	// A new process recovers from what is on disk.
	store.FailWrites(nil)
	if _, err := testCase.run(lake, 1); err != nil {
		t.Fatalf("the run after the failed sync: %v", err)
	}
	if got := snap(t, lake, testCase.tables); !sameTables(got, want) {
		t.Errorf("after recovery the tables do not equal a clean run:%s\nwant:%s",
			showTables(got), showTables(want))
	}
}

// isCommitKey reports whether key is a commit record. The store's keys
// carry the bucket path too, so match the directory anywhere in them.
func isCommitKey(key string) bool { return strings.Contains(key, "/"+commitsDir) }

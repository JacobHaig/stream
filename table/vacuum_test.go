package table_test

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// settle waits long enough that every file written so far is older than a
// cutoff taken now, whatever the clock resolution of the backend.
func settle() { time.Sleep(10 * time.Millisecond) }

// dataKeys lists the data files that really exist under loc.
func dataKeys(t *testing.T, loc string) []string {
	t.Helper()
	bucket, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(t.Context(), "data/") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	return keys
}

// putOrphan writes a data file that no commit names, as an interrupted
// writer leaves behind.
func putOrphan(t *testing.T, loc, name string) string {
	t.Helper()
	bucket, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	key := "data/" + name
	if err := bucket.Put(t.Context(), key, strings.NewReader(`{"w":1,"r":{"k":1,"v":"orphan"}}`+"\n")); err != nil {
		t.Fatal(err)
	}
	return key
}

func TestVacuumDeletesWhatNoRetainedVersionNeeds(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2), manyRows(6, 2))
		if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20)); err != nil {
			t.Fatal(err)
		}
		before := snapshotMap(t, loc)
		if got := len(dataKeys(t, loc)); got != 5 {
			t.Fatalf("data files after optimize = %d, want 5 (four replaced plus the merged one)", got)
		}

		settle()
		result, err := table.Vacuum(t.Context(), loc, table.Retention(0), table.AllowShortRetention())
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesDeleted != 4 || result.FilesKept != 1 {
			t.Fatalf("vacuum deleted %d files and kept %d, want 4 and 1", result.FilesDeleted, result.FilesKept)
		}
		if result.BytesFreed <= 0 {
			t.Fatalf("vacuum freed %d bytes", result.BytesFreed)
		}
		if got := len(dataKeys(t, loc)); got != 1 {
			t.Fatalf("data files after vacuum = %d, want 1", got)
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, before) {
			t.Fatalf("vacuum changed the contents:\n got %v\nwant %v", got, before)
		}
	})
}

// Every file a version inside the retention window reads stays, so the
// change feed of those versions still reads.
func TestVacuumKeepsTheRetentionWindow(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2), manyRows(4, 2))
		if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20)); err != nil {
			t.Fatal(err)
		}
		beforeFeed := feed(t, loc)
		beforeKeys := dataKeys(t, loc)

		settle()
		result, err := table.Vacuum(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesDeleted != 0 {
			t.Fatalf("vacuum deleted %d files inside the default retention window", result.FilesDeleted)
		}
		if got := dataKeys(t, loc); !slices.Equal(got, beforeKeys) {
			t.Fatalf("data files changed:\n got %v\nwant %v", got, beforeKeys)
		}
		if got := feed(t, loc); !slices.EqualFunc(got, beforeFeed, maps.Equal) {
			t.Fatalf("vacuum changed the change feed:\n got %v\nwant %v", got, beforeFeed)
		}
	})
}

func TestVacuumRefusesAShortRetention(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2))
		_, err := table.Vacuum(t.Context(), loc, table.Retention(time.Minute))
		if !errors.Is(err, table.ErrRetentionTooShort) {
			t.Fatalf("vacuum with a one-minute retention: %v, want ErrRetentionTooShort", err)
		}
		if _, err := table.Vacuum(t.Context(), loc, table.Retention(time.Minute), table.AllowShortRetention()); err != nil {
			t.Fatalf("vacuum with AllowShortRetention: %v", err)
		}
	})
}

func TestVacuumCollectsOrphans(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2))
		before := snapshotMap(t, loc)
		orphan := putOrphan(t, loc, "00000000000000000002-orphan.jsonl")
		if !slices.Contains(dataKeys(t, loc), orphan) {
			t.Fatal("the orphan was not written")
		}

		settle()
		result, err := table.Vacuum(t.Context(), loc, table.Retention(0), table.AllowShortRetention())
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesDeleted != 1 {
			t.Fatalf("vacuum deleted %d files, want 1 (the orphan)", result.FilesDeleted)
		}
		if slices.Contains(dataKeys(t, loc), orphan) {
			t.Fatal("the orphan is still there")
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, before) {
			t.Fatalf("vacuum changed the contents:\n got %v\nwant %v", got, before)
		}
	})
}

// A young orphan is kept: it looks exactly like the data file of a writer
// that has not committed yet.
func TestVacuumKeepsYoungOrphans(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2))
		orphan := putOrphan(t, loc, "00000000000000000002-orphan.jsonl")
		result, err := table.Vacuum(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesDeleted != 0 {
			t.Fatalf("vacuum deleted %d files, want none", result.FilesDeleted)
		}
		if !slices.Contains(dataKeys(t, loc), orphan) {
			t.Fatal("vacuum deleted an orphan younger than the retention period")
		}
	})
}

func TestVacuumDryRun(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		commitEach(t, loc, manyRows(0, 2), manyRows(2, 2))
		if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(1<<20)); err != nil {
			t.Fatal(err)
		}
		keys := dataKeys(t, loc)

		settle()
		result, err := table.Vacuum(t.Context(), loc, table.Retention(0), table.AllowShortRetention(), table.DryRun())
		if err != nil {
			t.Fatal(err)
		}
		if !result.DryRun || result.FilesDeleted != 2 {
			t.Fatalf("dry run reported %d files to delete, want 2", result.FilesDeleted)
		}
		if got := dataKeys(t, loc); !slices.Equal(got, keys) {
			t.Fatalf("a dry run deleted files: %v, want %v", got, keys)
		}
	})
}

func TestVacuumEmptyTable(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		result, err := table.Vacuum(t.Context(), loc, table.Retention(0), table.AllowShortRetention())
		if err != nil {
			t.Fatal(err)
		}
		if result.FilesDeleted != 0 || result.FilesKept != 0 {
			t.Fatalf("vacuum of a table with no commits: %+v", result)
		}
	})
}

// Vacuum runs beside a writer and a reader: the writer's commits all land,
// the reader never sees a file that went missing, and the contents at the
// end are everything the writer wrote.
func TestVacuumBesideAWriterAndAReader(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := commitEach(t, loc, manyRows(0, 2))
		var wait sync.WaitGroup
		wait.Go(func() {
			for epoch := uint64(2); epoch <= 20; epoch++ {
				if _, _, err := writer.Commit(t.Context(), epoch, changes(manyRows(int(epoch)*10, 2))); err != nil {
					t.Errorf("commit epoch %d: %v", epoch, err)
					return
				}
			}
		})
		wait.Go(func() {
			for range 20 {
				if _, err := table.SnapshotBatch[rec](t.Context(), loc); err != nil {
					t.Errorf("snapshot beside vacuum: %v", err)
					return
				}
			}
		})
		wait.Go(func() {
			for range 5 {
				if _, err := table.Optimize(t.Context(), loc, table.TargetFileSize(200)); err != nil {
					t.Errorf("optimize beside vacuum: %v", err)
					return
				}
				// A full retention window, so nothing a reader or the
				// writer still needs can go.
				if _, err := table.Vacuum(t.Context(), loc); err != nil {
					t.Errorf("vacuum: %v", err)
					return
				}
			}
		})
		wait.Wait()

		want := zset.ToMap(manyRows(0, 2))
		for epoch := 2; epoch <= 20; epoch++ {
			for stored, weight := range zset.ToMap(manyRows(epoch*10, 2)) {
				want[stored] += weight
			}
		}
		if got := snapshotMap(t, loc); !maps.Equal(got, want) {
			t.Fatalf("contents after vacuum beside a writer:\n got %v\nwant %v", got, want)
		}
	})
}

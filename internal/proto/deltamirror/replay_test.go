package deltamirror

import (
	"context"
	"iter"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/internal/proto/parquet"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// lateList is a bucket whose listing does not yet show the log entries
// from Delta version hideFrom on. It stands for a run that listed the log
// before another run's commit landed, so it tries to write a Delta
// version that is already taken.
type lateList struct {
	storage.Bucket
	hideFrom int64
}

func (bucket lateList) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		for info, err := range bucket.Bucket.List(ctx, prefix) {
			if version, isLog := parseLogKey(info.Key); err == nil && isLog && version >= bucket.hideFrom {
				continue
			}
			if !yield(info, err) {
				return
			}
		}
	}
}

func openMirror(t *testing.T, dir string) storage.Bucket {
	t.Helper()
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

// A replay of a commit that was already accepted (the same table
// version, the same file) succeeds as that commit, and adds no version.
func TestAReplayOfAnAcceptedCommitSucceeds(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{{Row: mkRow(1, "a"), Weight: 1}, {Row: mkRow(2, "b"), Weight: 2}})
	dir := filepath.Join(t.TempDir(), "mirror")
	first, err := Mirror(t.Context(), loc, dir, Weights, parquet.GZIP)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := mirrorInto(t.Context(), loc, lateList{Bucket: openMirror(t, dir), hideFrom: 0}, Weights, parquet.GZIP)
	if err != nil {
		t.Fatalf("the replay of an accepted commit failed: %v", err)
	}
	if replay.Skipped || replay.DeltaVersion != first.DeltaVersion || replay.TableVersion != first.TableVersion ||
		replay.Rows != first.Rows || replay.Weight != first.Weight {
		t.Fatalf("the replay reports %+v; the first run %+v", replay, first)
	}
	if count := len(logEntries(t, dir)); count != 1 {
		t.Fatalf("the log has %d entries, want 1", count)
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.parquet"))
	if err != nil || len(files) != 1 {
		t.Fatalf("data files %v, %v; want the one file of the commit", files, err)
	}
	if added := parseActions(t, dir, 0).adds; len(added) != 1 || added[0] != filepath.Base(files[0]) {
		t.Fatalf("the commit adds %v; the folder holds %v", added, files)
	}
}

// A commit of another table version at the Delta version a run wants is
// not a replay: the run fails and changes nothing.
func TestAnotherCommitAtTheSameVersionStillFails(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{{Row: mkRow(1, "a"), Weight: 1}})
	dir := filepath.Join(t.TempDir(), "mirror")
	if _, err := Mirror(t.Context(), loc, dir, Weights, parquet.None); err != nil {
		t.Fatal(err)
	}
	commit(t, loc, 2, zset.Batch[row.Row]{{Row: mkRow(2, "b"), Weight: 1}})
	_, err := mirrorInto(t.Context(), loc, lateList{Bucket: openMirror(t, dir), hideFrom: 0}, Weights, parquet.None)
	if err == nil || !strings.Contains(err.Error(), "another writer took Delta version 0") {
		t.Fatalf("err = %v; want a conflict at Delta version 0", err)
	}
	if count := len(logEntries(t, dir)); count != 1 {
		t.Fatalf("the log has %d entries, want 1", count)
	}
	if got := parseActions(t, dir, 0).txn; got != 1 {
		t.Fatalf("Delta version 0 holds table version %d, want 1", got)
	}
}

// A run of another mode at the same version writes another file: it is
// not the same commit either.
func TestAnotherFileAtTheSameVersionStillFails(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{{Row: mkRow(1, "a"), Weight: 3}})
	dir := filepath.Join(t.TempDir(), "mirror")
	if _, err := Mirror(t.Context(), loc, dir, Weights, parquet.None); err != nil {
		t.Fatal(err)
	}
	_, err := mirrorInto(t.Context(), loc, lateList{Bucket: openMirror(t, dir), hideFrom: 0}, Explode, parquet.None)
	if err == nil || !strings.Contains(err.Error(), "another writer") {
		t.Fatalf("err = %v; want a conflict", err)
	}
}

// Runs of the same table version at once all succeed, and the log holds
// one commit for it.
func TestRunsAtOnceWriteOneCommit(t *testing.T) {
	loc := newTable(t, zset.Batch[row.Row]{{Row: mkRow(1, "a"), Weight: 1}})
	dir := filepath.Join(t.TempDir(), "mirror")
	const runs = 8
	results := make([]Stats, runs)
	failures := make([]error, runs)
	var group sync.WaitGroup
	for index := range runs {
		group.Go(func() {
			results[index], failures[index] = Mirror(t.Context(), loc, dir, Weights, parquet.None)
		})
	}
	group.Wait()
	for index, err := range failures {
		if err != nil {
			t.Fatalf("run %d: %v", index, err)
		}
		if results[index].DeltaVersion != 0 || results[index].TableVersion != 1 {
			t.Fatalf("run %d: %+v", index, results[index])
		}
	}
	if count := len(logEntries(t, dir)); count != 1 {
		t.Fatalf("the log has %d entries, want 1", count)
	}
}

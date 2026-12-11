package table_test

import (
	"context"
	"io"
	"iter"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// blindBucket is a bucket whose List finds nothing, whatever it holds. A
// backend can do that for real: a reply that is not a listing, a 404 that
// carries no reason, a root that was removed. Everything else works.
type blindBucket struct{ storage.Bucket }

func (blind blindBucket) List(context.Context, string) iter.Seq2[storage.ObjectInfo, error] {
	return func(func(storage.ObjectInfo, error) bool) {}
}

// TestDropFailsWhenItDeletedNothing: Drop finds what to delete by listing,
// so a listing that finds nothing makes it delete nothing and report
// success. A full refresh then replays every source onto rows that are
// still there, and counts them twice. Drop checks instead.
func TestDropFailsWhenItDeletedNothing(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := mustOpen(t, loc, writerA)
		mustCommit(t, writer, 1, zset.Insert(rec{1, "a"}, rec{2, "b"}))
		if got := snapshotMap(t, loc); len(got) != 2 {
			t.Fatalf("snapshot = %v, want 2 rows", got)
		}
		ctx := storage.WithOpener(t.Context(), func(ctx context.Context, url string) (storage.Bucket, error) {
			bucket, err := storage.Open(ctx, url)
			if err != nil {
				return nil, err
			}
			return blindBucket{bucket}, nil
		})
		if err := table.Drop(ctx, loc); err == nil {
			t.Fatal("Drop reported success without deleting anything: a full refresh would write its rows again")
		}
		// What it could not delete is still there, which is the point: the
		// caller must not act as though the table were gone.
		if got := snapshotMap(t, loc); len(got) != 2 {
			t.Fatalf("snapshot after the failed drop = %v, want the 2 rows still there", got)
		}
	})
}

// TestDropLeavesNothingBehind: the ordinary case still works, and the
// table really is gone.
func TestDropLeavesNothingBehind(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		writer := mustOpen(t, loc, writerA)
		mustCommit(t, writer, 1, zset.Insert(rec{1, "a"}))
		mustCommit(t, writer, 2, zset.Insert(rec{2, "b"}))
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		if latestVersion, err := table.LatestVersion(ctx, loc); err != nil || latestVersion != 0 {
			t.Fatalf("version after the drop = (%d, %v), want 0", latestVersion, err)
		}
		// Dropping a table that is not there is still not an error.
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatalf("drop of a table that is gone: %v", err)
		}
		// Other objects under the location are left alone.
		bucket, err := storage.Open(ctx, loc)
		if err != nil {
			t.Fatal(err)
		}
		if err := bucket.Put(ctx, "notes.txt", strings.NewReader("keep me")); err != nil {
			t.Fatal(err)
		}
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		notes, err := bucket.Open(ctx, "notes.txt")
		if err != nil {
			t.Fatalf("drop removed an object that is not the table's: %v", err)
		}
		data, _ := io.ReadAll(notes)
		notes.Close()
		if string(data) != "keep me" {
			t.Fatalf("notes.txt = %q", data)
		}
	})
}

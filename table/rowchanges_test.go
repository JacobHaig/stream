package table_test

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

func TestRowChangesAtEpoch(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		writer := mustOpen(t, loc, writerA)
		first := row.MustSchema(col("id", row.KindInt))
		held := row.Make(row.Int(1))
		added := zset.Batch[row.Row]{{Row: held, Weight: 2}}
		staged := mustStage(t, writer, 2)
		mustAddRows(t, staged, first, added)
		more := zset.Insert(row.Make(row.Int(9)))
		mustAddRows(t, staged, first, more)
		start := mustFinish(t, staged)
		other := mustOpen(t, loc, table.WriterID{Pipeline: "other", Table: "a"})
		commitRows(t, other, 99, stagedSchema, zset.Insert(stagedRow(2, 10)))
		if err := table.Compact(ctx, loc); err != nil {
			t.Fatal(err)
		}
		commitRows(t, writer, 3, stagedSchema, nil)
		const last = math.MaxUint64 - 2
		removed := zset.Batch[row.Row]{{Row: held, Weight: -1}}
		end := commitRows(t, writer, last, stagedSchema, removed)
		if _, err := table.Checkpoint(ctx, loc); err != nil {
			t.Fatal(err)
		}
		// A crash left a table write ahead of the pipeline's checkpoint.
		commitRows(t, writer, last+2, stagedSchema, zset.Insert(stagedRow(4, 20)))

		for change, err := range table.RowChangesAtEpoch(ctx, loc, writerA, 1) {
			t.Fatalf("before first write: %+v, %v", change, err)
		}
		var got []table.RowChangeSet
		for change, err := range table.RowChangesAtEpoch(ctx, loc, writerA, last+1) {
			if err != nil {
				t.Fatal(err)
			}
			if change.Commit.Writer == nil || *change.Commit.Writer != writerA {
				t.Fatalf("wrong writer: %+v", change.Commit)
			}
			got = append(got, change)
		}
		if len(got) != 2 {
			t.Fatalf("got %d commits, want 2", len(got))
		}
		if got[0].Commit.Version != start || got[0].Commit.Epoch != 2 || !first.Equal(got[0].Schema) || !slices.Equal(got[0].Delta, slices.Concat(added, more)) {
			t.Fatalf("first change = %+v", got[0])
		}
		if got[1].Commit.Version != end || got[1].Commit.Epoch != last || !stagedSchema.Equal(got[1].Schema) || !slices.Equal(got[1].Delta, removed) {
			t.Fatalf("last change = %+v", got[1])
		}
	})
}

func TestRowChangesExpired(t *testing.T) {
	for _, cleanup := range []string{"Vacuum", "CleanLog"} {
		t.Run(cleanup, func(t *testing.T) {
			ctx, loc := t.Context(), t.TempDir()
			writer := mustOpen(t, loc, writerA)
			commitRows(t, writer, 1, stagedSchema, zset.Insert(stagedRow(1, 5)))
			commitRows(t, writer, 2, stagedSchema, zset.Insert(stagedRow(2, 5)))
			if err := table.Compact(ctx, loc); err != nil {
				t.Fatal(err)
			}
			settle()
			var err error
			if cleanup == "Vacuum" {
				_, err = table.Vacuum(ctx, loc, table.Retention(0), table.AllowShortRetention())
			} else {
				_, err = table.CleanLog(ctx, loc, table.Retention(0), table.AllowShortRetention())
			}
			if err != nil {
				t.Fatal(err)
			}
			wantRowHistoryError(t, loc, cleanup)
		})
	}
}

func TestRowChangesRejectTyped(t *testing.T) {
	loc := t.TempDir()
	mustCommit(t, mustOpen(t, loc, writerA), 1, manyRows(0, 2))
	wantRowHistoryError(t, loc, "typed")
}

func wantRowHistoryError(t *testing.T, loc, message string) {
	t.Helper()
	count := 0
	for change, err := range table.RowChangesAtEpoch(t.Context(), loc, writerA, 2) {
		count++
		if err == nil || !strings.Contains(err.Error(), message) || change.Commit.Version != 0 || change.Schema != nil || change.Delta != nil {
			t.Fatalf("got %+v, %v, want only an error mentioning %q", change, err, message)
		}
	}
	if count != 1 {
		t.Fatalf("got %d results, want 1", count)
	}
}

func TestRowChangesPinTableAndVersion(t *testing.T) {
	ctx, loc := t.Context(), t.TempDir()
	writePair := func() *table.Writer {
		writer := mustOpen(t, loc, writerA)
		commitRows(t, writer, 1, stagedSchema, zset.Insert(stagedRow(1, 1)))
		commitRows(t, writer, 2, stagedSchema, zset.Insert(stagedRow(2, 2)))
		return writer
	}
	writer := writePair()
	count := 0
	for _, err := range table.RowChangesAtEpoch(ctx, loc, writerA, 3) {
		if err != nil {
			t.Fatal(err)
		}
		count++
		if count == 1 {
			commitRows(t, writer, 3, stagedSchema, zset.Insert(stagedRow(3, 3)))
		}
	}
	if count != 2 {
		t.Fatalf("got %d commits, want only the original 2", count)
	}
	for change, err := range table.RowChangesAtEpoch(ctx, loc, writerA, 2) {
		if err != nil {
			if !strings.Contains(err.Error(), "recreated") {
				t.Fatal(err)
			}
			return
		}
		if change.Commit.Version != 1 {
			t.Fatal("read a change from a different table")
		}
		if err := table.Drop(ctx, loc); err != nil {
			t.Fatal(err)
		}
		writePair()
	}
	t.Fatal("expected error after drop and recreation")
}

func TestHistoryDoesNotCreateMissingTable(t *testing.T) {
	location := filepath.Join(t.TempDir(), "missing")
	for _, err := range table.RowChangesAtEpoch(t.Context(), location, writerA, 1) {
		t.Fatalf("unexpected history for missing table: %v", err)
	}
	if _, err := os.Stat(location); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reading missing history should leave the path absent, got %v", err)
	}
}

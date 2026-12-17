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

func TestTypedChangesResumeAtEpoch(t *testing.T) {
	ctx, location := t.Context(), t.TempDir()
	writer := mustOpen(t, location, writerA)
	other := mustOpen(t, location, table.WriterID{Pipeline: "other", Table: writerA.Table})
	order := rec{1, "order"}
	start, _ := mustCommit(t, writer, 1, zset.Batch[rec]{{Row: order, Weight: 3}})
	mustCommit(t, other, 1, zset.Insert(order))
	optimizeAndCheckpoint(t, location)
	removed := zset.Batch[rec]{{Row: order, Weight: -2}}
	end, _ := mustCommit(t, writer, 2, removed)
	mustCommit(t, writer, 3, nil)
	if _, err := table.Checkpoint(ctx, location); err != nil {
		t.Fatal(err)
	}
	// The table has advanced beyond the pipeline's last committed epoch.
	mustCommit(t, writer, 4, zset.Insert(order))

	count := 0
	for change, err := range table.Changes[rec](ctx, location, start, table.AtEpoch(writerA, 3)) {
		if err != nil {
			t.Fatal(err)
		}
		if change.Commit.Version != end || change.Schema != nil || !slices.Equal(change.Delta, removed) {
			t.Fatalf("got %+v, want only the retraction at version %d", change, end)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("got %d changes, want one", count)
	}
	rows, err := table.ReadTyped[rec](ctx, location)
	if err != nil || !slices.Equal(rows, zset.Batch[rec]{{Row: order, Weight: 3}}) {
		t.Fatalf("latest snapshot = %v, %v, want three copies across both writers", rows, err)
	}
}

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
		optimizeAndCheckpoint(t, loc)
		commitRows(t, writer, 3, stagedSchema, nil)
		const last = math.MaxUint64 - 2
		removed := zset.Batch[row.Row]{{Row: held, Weight: -1}}
		end := commitRows(t, writer, last, stagedSchema, removed)
		if _, err := table.Checkpoint(ctx, loc); err != nil {
			t.Fatal(err)
		}
		// A crash left a table write ahead of the pipeline's checkpoint.
		commitRows(t, writer, last+2, stagedSchema, zset.Insert(stagedRow(4, 20)))

		for change, err := range table.Changes[row.Row](ctx, loc, 0, table.AtEpoch(writerA, 1)) {
			t.Fatalf("before first write: %+v, %v", change, err)
		}
		var got []table.ChangeSet[row.Row]
		for change, err := range table.Changes[row.Row](ctx, loc, 0, table.AtEpoch(writerA, last+1)) {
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
			optimizeAndCheckpoint(t, loc)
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
			if _, err := table.Read(ctx, loc, table.AtEpoch(writerA, 1)); err == nil {
				t.Fatalf("expired epoch read succeeded after %s", cleanup)
			}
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
	for change, err := range table.Changes[row.Row](t.Context(), loc, 0, table.AtEpoch(writerA, 2)) {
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
	for _, err := range table.Changes[row.Row](ctx, loc, 0, table.AtEpoch(writerA, 3)) {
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
	for change, err := range table.Changes[row.Row](ctx, loc, 0, table.AtEpoch(writerA, 2)) {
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
	for _, err := range table.Changes[row.Row](t.Context(), location, 0, table.AtEpoch(writerA, 1)) {
		t.Fatalf("unexpected history for missing table: %v", err)
	}
	if _, err := os.Stat(location); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reading missing history should leave the path absent, got %v", err)
	}
}

func TestReadAtEpochWithLimit(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ctx := t.Context()
		writer := mustOpen(t, loc, writerA)
		other := mustOpen(t, loc, table.WriterID{Pipeline: "other", Table: "a"})
		first := row.MustSchema(col("id", row.KindInt))
		held := row.Make(row.Int(1))
		second := row.Make(row.Int(2))
		commitRows(t, writer, 2, first, zset.Batch[row.Row]{{Row: held, Weight: 3}})
		commitRows(t, other, 10, first, zset.Insert(second))
		version := commitRows(t, writer, 4, first, zset.Delete(held))
		optimizeAndCheckpoint(t, loc)
		commitRows(t, writer, 6, stagedSchema, zset.Insert(stagedRow(3, 12)))

		before, err := table.Read(ctx, loc, table.AtEpoch(writerA, 1))
		if err != nil || before.Version != 0 || before.Schema != nil || before.Total != 0 || len(before.Rows) != 0 {
			t.Fatalf("before first epoch = %+v, %v", before, err)
		}
		fence := table.AtEpoch(writerA, 5)
		full, err := table.Read(ctx, loc, fence)
		want := zset.Batch[row.Row]{{Row: held, Weight: 2}, {Row: second, Weight: 1}}
		if err != nil || full.Version != version || !first.Equal(full.Schema) || full.Total != 3 || !slices.Equal(full.Rows, want) {
			t.Fatalf("full = %+v, %v", full, err)
		}
		for _, limit := range []int{-1, 0, 1, 2, 3, 4} {
			preview, err := table.Read(ctx, loc, table.Limit(limit), fence)
			copies := max(0, min(limit, 3))
			expected := zset.Consolidate(zset.Insert([]row.Row{held, held, second}[:copies]...))
			if err != nil || preview.Version != version || !first.Equal(preview.Schema) || preview.Total != 3 || !slices.Equal(preview.Rows, expected) {
				t.Fatalf("limit %d = %+v, %v", limit, preview, err)
			}
		}
		// Resuming between schema changes must recover the historical schema,
		// skip the other writer and preserve the sign of the retraction.
		count := 0
		for change, err := range table.Changes[row.Row](ctx, loc, 1, fence) {
			if err != nil || change.Commit.Version != version || !first.Equal(change.Schema) || !slices.Equal(change.Delta, zset.Delete(held)) {
				t.Fatalf("resumed feed = %+v, %v", change, err)
			}
			count++
		}
		if count != 1 {
			t.Fatalf("resumed feed has %d commits, want 1", count)
		}
	})
}

func TestReadLimitStopsWithinRepeatedRow(t *testing.T) {
	ctx, loc := t.Context(), t.TempDir()
	writer := mustOpen(t, loc, writerA)
	first, second := stagedRow(1, 5), stagedRow(2, 6)
	commitRows(t, writer, 1, stagedSchema, zset.Insert(first, second))
	commitRows(t, writer, 2, stagedSchema, zset.Batch[row.Row]{{Row: first, Weight: 5}})
	version := commitRows(t, writer, 3, stagedSchema, zset.Insert(second))
	log, err := table.Log(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(loc, log[2].Adds[0].Path)); err != nil {
		t.Fatal(err)
	}
	preview, err := table.Read(ctx, loc, table.AtEpoch(writerA, 3), table.Limit(4))
	want := zset.Batch[row.Row]{{Row: first, Weight: 3}, {Row: second, Weight: 1}}
	if err != nil || preview.Total != 8 || preview.Version != version || !slices.Equal(preview.Rows, want) {
		t.Fatalf("preview = %+v, %v", preview, err)
	}
	if _, err := table.Read(ctx, loc); err == nil {
		t.Fatal("full read missed the missing file")
	}
}

// A release can cancel a held row entirely during Optimize. Both original
// changes must still carry the same file coordinates in retained history.
func TestChangesKeepQuarantineOffsets(t *testing.T) {
	ctx, location := t.Context(), t.TempDir()
	writer := mustOpen(t, location, writerA)
	schema := row.MustSchema(col("_rules", row.KindString), col("_source", row.KindString),
		col("_source_file", row.KindString), col("_source_offset", row.KindInt))
	first := row.Make(row.String("positive"), row.String("orders"), row.String("orders.json"), row.Int(0))
	later := row.Make(row.String("positive"), row.String("orders"), row.String("orders.json"), row.Int(1<<33))
	unknown := row.Make(row.String("positive"), row.Null(), row.Null(), row.Null())
	held := zset.Insert(first, later, unknown)
	released := zset.Delete(first, later)
	commitRows(t, writer, 1, schema, held)
	commitRows(t, writer, 2, schema, released)
	optimizeAndCheckpoint(t, location)
	commitRows(t, writer, 3, schema, zset.Delete(unknown))

	fence := table.AtEpoch(writerA, 2)
	snapshot, err := table.Read(ctx, location, fence)
	if err != nil || snapshot.Total != 1 || !slices.Equal(snapshot.Rows, zset.Insert(unknown)) {
		t.Fatalf("held at epoch 2 = %+v, %v", snapshot, err)
	}
	want := []zset.Batch[row.Row]{held, released}
	count := 0
	for batch, err := range table.Changes[row.Row](ctx, location, 0, fence) {
		if err != nil || count >= len(want) || batch.Commit.Epoch != uint64(count+1) || !schema.Equal(batch.Schema) || !slices.Equal(batch.Delta, want[count]) {
			t.Fatalf("change %d = %+v, %v", count, batch, err)
		}
		count++
	}
	if count != len(want) {
		t.Fatalf("got %d commits, want %d", count, len(want))
	}
}

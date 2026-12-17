package table_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

var stagedSchema = row.MustSchema(col("id", row.KindInt), col("amount", row.KindFloat))

func stagedRow(key int64, amount float64) row.Row { return row.Make(row.Int(key), row.Float(amount)) }

func mustStage(t *testing.T, writer *table.Writer, epoch uint64) *table.Staged {
	t.Helper()
	staged, isNew, err := writer.Stage(t.Context(), epoch)
	if err != nil || !isNew {
		t.Fatalf("Stage(%d) = %v, %v", epoch, isNew, err)
	}
	return staged
}

func mustAddRows(t *testing.T, staged *table.Staged, schema *row.Schema, changes zset.Batch[row.Row]) {
	t.Helper()
	if err := staged.AddRows(t.Context(), schema, changes); err != nil {
		t.Fatal(err)
	}
}

func mustFinish(t *testing.T, staged *table.Staged) int64 {
	t.Helper()
	version, committed, err := staged.Commit(t.Context())
	if err != nil || !committed {
		t.Fatalf("Commit = %d, %v, %v", version, committed, err)
	}
	return version
}

// stagingKeys lists the staging markers in the table.
func stagingKeys(t *testing.T, loc string) []string {
	t.Helper()
	return slices.DeleteFunc(allKeys(t, loc), func(key string) bool { return !strings.HasPrefix(key, "_staging/") })
}

func allKeys(t *testing.T, loc string) []string {
	t.Helper()
	bucket, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range bucket.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	return keys
}

// Two stages, one commit: both files are named in one version, every row of
// both is readable, and nothing is before the commit.
func TestStagedCommitsOnce(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := mustOpen(t, loc, writerA)
		commitRows(t, writer, 1, stagedSchema, zset.Insert(stagedRow(0, 0)))
		staged := mustStage(t, writer, 2)
		defer staged.Discard(t.Context())
		mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(1, 1), stagedRow(2, 2)))
		mustAddRows(t, staged, stagedSchema, nil) // an empty piece
		mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(3, 3)))
		if staged.Files() != 2 {
			t.Fatalf("staged %d files, want 2", staged.Files())
		}
		if _, got := rowSnapshot(t, loc); len(got) != 1 {
			t.Fatalf("a reader saw a staged row: %v", got)
		}
		if epoch, _, err := writer.LastEpoch(t.Context()); err != nil || epoch != 1 {
			t.Fatalf("LastEpoch while staging = %d, want 1", epoch)
		}
		if version := mustFinish(t, staged); version != 2 {
			t.Fatalf("committed version %d, want 2", version)
		}
		want := map[row.Row]int64{stagedRow(0, 0): 1, stagedRow(1, 1): 1, stagedRow(2, 2): 1, stagedRow(3, 3): 1}
		if _, got := rowSnapshot(t, loc); !maps.Equal(got, want) {
			t.Fatalf("snapshot = %v, want %v", got, want)
		}
		log, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		if last := log[len(log)-1]; len(log) != 2 || len(last.Adds) != 2 || last.Adds[0].Path == last.Adds[1].Path {
			t.Fatalf("log = %+v, want one commit naming two files", log)
		}
		if keys := stagingKeys(t, loc); len(keys) != 0 {
			t.Fatalf("markers left after the commit: %v", keys)
		}
		// The same epoch again: whatever is staged for it is thrown away.
		again, isNew, err := writer.Stage(t.Context(), 2)
		if isNew || err != nil {
			t.Fatalf("Stage of a committed epoch = %v, %v", isNew, err)
		}
		mustAddRows(t, again, stagedSchema, zset.Insert(stagedRow(1, 1)))
		if version, committed, err := again.Commit(t.Context()); version != 2 || committed || err != nil {
			t.Fatalf("Commit of a committed epoch = %d, %v, %v", version, committed, err)
		}
		again.Discard(t.Context())
		if _, got := rowSnapshot(t, loc); !maps.Equal(got, want) || len(dataKeys(t, loc)) != 3 {
			t.Fatalf("after committing the epoch again: %v in %d files, want %v in 3", got, len(dataKeys(t, loc)), want)
		}
	})
}

// Property: however a delta is cut into pieces, the files a staged epoch
// commits hold exactly what one Commit of the whole delta holds: each row
// once, with its net weight.
func TestStagedHoldsTheConsolidatedDelta(t *testing.T) {
	random := rand.New(rand.NewPCG(7, 11))
	for round := range 60 {
		var base, whole zset.Batch[row.Row]
		for id := range int64(8) {
			base = append(base, zset.Change[row.Row]{Row: stagedRow(id, 0), Weight: 3})
		}
		for range random.IntN(120) {
			change := zset.Change[row.Row]{Row: stagedRow(random.Int64N(30), 0), Weight: 1}
			if random.IntN(3) == 0 && change.Row.Get(0).Int() < 8 {
				change.Weight = -1
			}
			whole = append(whole, change)
		}
		// Keep the table from going negative: what is taken out is in base.
		for _, change := range zset.Consolidate(whole) {
			if change.Weight < -3 {
				whole = append(whole, zset.Change[row.Row]{Row: change.Row, Weight: -change.Weight})
			}
		}
		net := zset.ToMap(whole)
		mixed := slices.ContainsFunc(whole, func(change zset.Change[row.Row]) bool { return change.Weight < 0 })

		loc := t.TempDir()
		writer := mustOpen(t, loc, writerA)
		commitRows(t, writer, 1, stagedSchema, base)
		staged := mustStage(t, writer, 2)
		for left := whole; len(left) > 0; {
			size := 1 + random.IntN(len(left))
			mustAddRows(t, staged, stagedSchema, left[:size])
			left = left[size:]
		}
		mustFinish(t, staged)

		log, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		got := map[row.Row]int64{}
		var added, removed int64
		for _, file := range log[len(log)-1].Adds {
			for _, change := range readDataFile(t, loc, file) {
				if change.Weight < 0 {
					removed -= change.Weight
				} else {
					added += change.Weight
				}
				if _, twice := got[change.Row]; twice && mixed {
					t.Fatalf("round %d: %v is in the commit twice", round, change.Row)
				}
				got[change.Row] += change.Weight
			}
		}
		if !maps.Equal(got, net) {
			t.Fatalf("round %d: committed delta = %v, want %v", round, got, net)
		}
		last := log[len(log)-1]
		if last.RowsAdded != added || last.RowsRemoved != removed {
			t.Fatalf("round %d: commit counts %d added, %d removed; its files hold %d and %d", round, last.RowsAdded, last.RowsRemoved, added, removed)
		}
		if leftover := len(dataKeys(t, loc)); leftover != 1+len(last.Adds) {
			t.Fatalf("round %d: %d data files, want %d: the merged originals were not deleted", round, leftover, 1+len(last.Adds))
		}
	}
}

func readDataFile(t *testing.T, loc string, file table.AddFile) zset.Batch[row.Row] {
	t.Helper()
	rows, err := table.ReadDataFile(t.Context(), loc, file)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// A column that widens between two pieces: 5 in the first and 5.0 in the
// second are one row, and the removal of one cancels the other.
func TestStagedWidens(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		ints := row.MustSchema(col("id", row.KindInt), col("amount", row.KindInt))
		writer := mustOpen(t, loc, writerA)
		staged := mustStage(t, writer, 1)
		mustAddRows(t, staged, ints, zset.Insert(row.Make(row.Int(1), row.Int(5)), row.Make(row.Int(2), row.Int(7))))
		mustAddRows(t, staged, stagedSchema, zset.Batch[row.Row]{
			{Row: stagedRow(1, 5), Weight: 1}, {Row: stagedRow(2, 7), Weight: -1}, {Row: stagedRow(3, 1.5), Weight: 1}})
		mustFinish(t, staged)
		want := map[row.Row]int64{stagedRow(1, 5): 2, stagedRow(3, 1.5): 1}
		schema, got := rowSnapshot(t, loc)
		if !maps.Equal(got, want) || schema.Column(1).Kind != row.KindFloat {
			t.Fatalf("snapshot = %v %v, want %v", schema, got, want)
		}
		log, err := table.Log(t.Context(), loc)
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range log[0].Adds {
			for _, change := range readDataFile(t, loc, file) {
				if change.Row.Get(1).Kind() != row.KindFloat {
					t.Fatalf("stored %v, with an Int in the Float column", change.Row)
				}
			}
		}
	})
}

// A schema the table cannot take fails before the piece is written.
func TestStagedChecksEachSchema(t *testing.T) {
	loc := t.TempDir()
	writer := mustOpen(t, loc, writerA)
	commitRows(t, writer, 1, stagedSchema, zset.Insert(stagedRow(0, 0)))
	staged := mustStage(t, writer, 2)
	mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(1, 1)))
	renamed := row.MustSchema(col("id", row.KindInt), col("total", row.KindFloat))
	before := len(dataKeys(t, loc))
	if err := staged.AddRows(t.Context(), renamed, zset.Insert(stagedRow(2, 2))); err == nil {
		t.Fatal("a renamed column was staged")
	}
	if after := len(dataKeys(t, loc)); after != before {
		t.Fatalf("the refused piece wrote a file: %d data files, then %d", before, after)
	}
	staged.Discard(t.Context())
	if keys := dataKeys(t, loc); len(keys) != 1 || len(stagingKeys(t, loc)) != 0 {
		t.Fatalf("after Discard: data %v, markers %v", keys, stagingKeys(t, loc))
	}
	commitRows(t, writer, 2, stagedSchema, zset.Insert(stagedRow(3, 3)))
}

// A typed table stages too.
func TestStagedTyped(t *testing.T) {
	loc := t.TempDir()
	writer := mustOpen(t, loc, writerA)
	staged := mustStage(t, writer, 1)
	for _, piece := range []zset.Batch[rec]{zset.Insert(rec{1, "a"}, rec{2, "b"}), {{Row: rec{1, "a"}, Weight: -1}, {Row: rec{3, "c"}, Weight: 1}}} {
		if err := staged.Add(t.Context(), changes(piece)); err != nil {
			t.Fatal(err)
		}
	}
	mustFinish(t, staged)
	if got, want := snapshotMap(t, loc), map[rec]int64{{2, "b"}: 1, {3, "c"}: 1}; !maps.Equal(got, want) {
		t.Fatalf("snapshot = %v, want %v", got, want)
	}
}

// Review reads the staged rows back and keeps what it is told to.
func TestStagedReview(t *testing.T) {
	loc := t.TempDir()
	writer := mustOpen(t, loc, writerA)
	staged := mustStage(t, writer, 1)
	for id := range int64(4) {
		mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(id, 1), stagedRow(id, 2)))
	}
	visits := 0
	err := staged.Review(t.Context(), func(changes zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
		visits++
		return slices.DeleteFunc(slices.Clone(changes), func(change zset.Change[row.Row]) bool {
			number := change.Row.Get(0).Int()
			return number == 1 || number == 2 && change.Row.Get(1).Float() == 2
		}), nil
	})
	if err != nil || visits != 4 {
		t.Fatalf("Review visited %d files, %v", visits, err)
	}
	mustFinish(t, staged)
	want := map[row.Row]int64{stagedRow(0, 1): 1, stagedRow(0, 2): 1, stagedRow(2, 1): 1, stagedRow(3, 1): 1, stagedRow(3, 2): 1}
	if _, got := rowSnapshot(t, loc); !maps.Equal(got, want) {
		t.Fatalf("snapshot = %v, want %v", got, want)
	}
	if rows := scanRows(t, loc); rows != 5 {
		t.Fatalf("%d rows, want 5", rows)
	}
	if log, err := table.Log(t.Context(), loc); err != nil || *log[0].Rows != 5 || log[0].RowsAdded != 5 {
		t.Fatalf("the commit counts %+v rows, %v, want 5", log[0], err)
	}
	if keys := dataKeys(t, loc); len(keys) != 3 {
		t.Fatalf("%d data files, want the 3 that are live", len(keys))
	}
}

// A Vacuum with a very short retention, run over and over during a long
// epoch, never takes a staged file, and once the epoch has committed or
// been discarded there is nothing left to take.
func TestVacuumKeepsStagedFiles(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		vacuum := func() table.VacuumResult {
			t.Helper()
			settle()
			result, err := table.Vacuum(t.Context(), loc, table.Retention(time.Nanosecond), table.AllowShortRetention())
			if err != nil {
				t.Fatal(err)
			}
			return result
		}
		writer := mustOpen(t, loc, writerA)
		commitRows(t, writer, 1, stagedSchema, zset.Insert(stagedRow(0, 0)))
		staged := mustStage(t, writer, 2)
		want := map[row.Row]int64{stagedRow(0, 0): 1}
		for id := range int64(5) {
			mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(id+1, 0)))
			want[stagedRow(id+1, 0)] = 1
			if result := vacuum(); result.FilesDeleted != 0 {
				t.Fatalf("Vacuum deleted %d files during the epoch", result.FilesDeleted)
			}
		}
		mustFinish(t, staged)
		vacuum()
		if _, got := rowSnapshot(t, loc); !maps.Equal(got, want) {
			t.Fatalf("snapshot = %v, want %v", got, want)
		}
		failed := mustStage(t, writer, 3)
		mustAddRows(t, failed, stagedSchema, zset.Insert(stagedRow(9, 9)))
		failed.Discard(t.Context())
		if result := vacuum(); result.FilesDeleted != 0 {
			t.Fatalf("Discard left %d files for Vacuum", result.FilesDeleted)
		}
	})
}

// A marker whose epoch died is not believed for ever, and an epoch whose
// marker is gone does not commit.
func TestStagedWithoutItsMarker(t *testing.T) {
	loc := t.TempDir()
	writer := mustOpen(t, loc, writerA)
	staged := mustStage(t, writer, 1)
	mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(1, 1)))
	bucket, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range stagingKeys(t, loc) {
		if err := bucket.Delete(t.Context(), key); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := staged.Commit(t.Context()); err == nil || !strings.Contains(err.Error(), "staging marker") {
		t.Fatalf("Commit without a marker: %v", err)
	}
	staged.Discard(t.Context())
	if log, err := table.Log(t.Context(), loc); err == nil && len(log) != 0 {
		t.Fatalf("the epoch committed: %+v", log)
	}
}

// A run that died left a marker and files. The next epoch of the same
// writer takes the marker over, so Vacuum can have the files, and leaves
// the marker of another writer alone.
func TestStagingReplacesADeadEpochsMarker(t *testing.T) {
	loc := t.TempDir()
	dead := mustStage(t, mustOpen(t, loc, writerA), 1)
	mustAddRows(t, dead, stagedSchema, zset.Insert(stagedRow(1, 1)))
	other := mustStage(t, mustOpen(t, loc, table.WriterID{Pipeline: "other", Table: "rows"}), 1)
	mustAddRows(t, other, stagedSchema, zset.Insert(stagedRow(2, 2)))
	again := mustStage(t, mustOpen(t, loc, writerA), 1)
	mustAddRows(t, again, stagedSchema, zset.Insert(stagedRow(1, 1)))
	if keys := stagingKeys(t, loc); len(keys) != 2 {
		t.Fatalf("markers %v, want one for each writer", keys)
	}
	if _, _, err := dead.Commit(t.Context()); err == nil {
		t.Fatal("the epoch that lost its marker committed")
	}
	mustFinish(t, again)
	mustFinish(t, other)
	settle()
	result, err := table.Vacuum(t.Context(), loc, table.Retention(time.Nanosecond), table.AllowShortRetention())
	if err != nil || result.FilesDeleted != 1 {
		t.Fatalf("Vacuum = %+v, %v, want the dead epoch's file deleted", result, err)
	}
	if _, got := rowSnapshot(t, loc); !maps.Equal(got, map[row.Row]int64{stagedRow(1, 1): 1, stagedRow(2, 2): 1}) {
		t.Fatalf("snapshot = %v", got)
	}
}

// Another process commits the epoch first: the staged files are thrown
// away and the table holds the epoch once.
func TestStagedLosesTheRace(t *testing.T) {
	loc := t.TempDir()
	writer := mustOpen(t, loc, writerA)
	staged := mustStage(t, writer, 1)
	mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(1, 1)))
	commitRows(t, mustOpen(t, loc, writerA), 1, stagedSchema, zset.Insert(stagedRow(1, 1)))
	if version, committed, err := staged.Commit(t.Context()); committed || err != nil || version != 1 {
		t.Fatalf("Commit = %d, %v, %v, want the version already there", version, committed, err)
	}
	staged.Discard(t.Context())
	if _, got := rowSnapshot(t, loc); !maps.Equal(got, map[row.Row]int64{stagedRow(1, 1): 1}) {
		t.Fatalf("snapshot = %v", got)
	}
	if keys := dataKeys(t, loc); len(keys) != 1 || len(stagingKeys(t, loc)) != 0 {
		t.Fatalf("data %v, markers %v, want one data file", keys, stagingKeys(t, loc))
	}
}

// A write that fails part way may have left its file: Discard deletes that
// one too.
func TestStagedDiscardsAFailedWrite(t *testing.T) {
	loc := t.TempDir()
	inner, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatal(err)
	}
	failing := &lostReplies{Bucket: inner}
	ctx := storage.WithOpener(t.Context(), func(context.Context, string) (storage.Bucket, error) { return failing, nil })
	writer, err := table.OpenWriter(ctx, "lost://replies", writerA)
	if err != nil {
		t.Fatal(err)
	}
	staged := mustStage(t, writer, 1)
	mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(1, 1)))
	failing.lose = true
	if err := staged.AddRows(t.Context(), stagedSchema, zset.Insert(stagedRow(2, 2))); !errors.Is(err, errLostReply) {
		t.Fatalf("AddRows = %v", err)
	}
	failing.lose = false
	staged.Discard(t.Context())
	if keys := allKeys(t, loc); len(keys) != 0 {
		t.Fatalf("left behind: %v", keys)
	}
}

var errLostReply = fmt.Errorf("lost reply")

// lostReplies stores what it is given and then reports a failure.
type lostReplies struct {
	storage.Bucket
	lose bool
}

func (bucket *lostReplies) Put(ctx context.Context, key string, body io.Reader) error {
	err := bucket.Bucket.Put(ctx, key, body)
	if err == nil && bucket.lose {
		return errLostReply
	}
	return err
}

// A change that only gets another weight is written too.
func TestStagedReviewOfAWeight(t *testing.T) {
	loc := t.TempDir()
	writer := mustOpen(t, loc, writerA)
	commitRows(t, writer, 1, stagedSchema, zset.Batch[row.Row]{{Row: stagedRow(1, 1), Weight: 3}, {Row: stagedRow(2, 2), Weight: 1}})
	staged := mustStage(t, writer, 2)
	mustAddRows(t, staged, stagedSchema, zset.Batch[row.Row]{{Row: stagedRow(1, 1), Weight: -2}, {Row: stagedRow(3, 3), Weight: 1}})
	mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(4, 4)))
	if err := staged.Review(t.Context(), func(changes zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
		if len(changes) == 1 {
			return changes, nil
		}
		other := slices.Clone(changes)
		for index := range other {
			if other[index].Weight == -2 {
				other[index].Weight = -1
			}
		}
		return other, nil
	}); err != nil {
		t.Fatal(err)
	}
	if changes, added, removed := staged.Counts(); changes != 3 || added != 2 || removed != 1 {
		t.Errorf("%d changes, %d added and %d removed are staged, want 3, 2 and 1", changes, added, removed)
	}
	mustFinish(t, staged)
	want := map[row.Row]int64{stagedRow(1, 1): 2, stagedRow(2, 2): 1, stagedRow(3, 3): 1, stagedRow(4, 4): 1}
	if _, got := rowSnapshot(t, loc); !maps.Equal(got, want) {
		t.Fatalf("snapshot = %v, want %v", got, want)
	}
}

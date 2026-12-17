package table_test

import (
	"maps"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// beforeEpoch adds up what EachBefore visits.
func beforeEpoch(t *testing.T, writer *table.Writer, epoch uint64, schema *row.Schema) map[row.Row]int64 {
	t.Helper()
	held := map[row.Row]int64{}
	if err := writer.EachBefore(t.Context(), epoch, schema, func(changes zset.Batch[row.Row]) error {
		for _, change := range changes {
			if held[change.Row] += change.Weight; held[change.Row] == 0 {
				delete(held, change.Row)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return held
}

// TestEachBeforeIsTheSameAfterTheCommit: the writer that tries an epoch
// again, in the same process or in a new one, sees the table as it was
// before the epoch's first try.
func TestEachBeforeIsTheSameAfterTheCommit(t *testing.T) {
	eachLocation(t, func(t *testing.T, loc string) {
		writer := mustOpen(t, loc, writerA)
		if got := beforeEpoch(t, writer, 1, stagedSchema); len(got) != 0 {
			t.Errorf("before its first epoch the table held %v", got)
		}
		commitRows(t, writer, 1, stagedSchema, zset.Batch[row.Row]{{Row: stagedRow(1, 1), Weight: 3}, {Row: stagedRow(2, 2), Weight: 1}})
		commitRows(t, writer, 2, stagedSchema, zset.Batch[row.Row]{{Row: stagedRow(1, 1), Weight: -1}, {Row: stagedRow(2, 2), Weight: -1}})
		want := map[row.Row]int64{stagedRow(1, 1): 2}
		if got := beforeEpoch(t, writer, 3, stagedSchema); !maps.Equal(got, want) {
			t.Errorf("before epoch 3 is committed: %v, want %v", got, want)
		}
		commitRows(t, writer, 3, stagedSchema, zset.Batch[row.Row]{{Row: stagedRow(1, 1), Weight: -2}, {Row: stagedRow(5, 5), Weight: 1}})
		for what, again := range map[string]*table.Writer{"the same writer": writer, "a new writer": mustOpen(t, loc, writerA)} {
			if got := beforeEpoch(t, again, 3, stagedSchema); !maps.Equal(got, want) {
				t.Errorf("after epoch 3 is committed, %s: %v, want %v", what, got, want)
			}
		}
		if got := beforeEpoch(t, writer, 4, stagedSchema); !maps.Equal(got, map[row.Row]int64{stagedRow(5, 5): 1}) {
			t.Errorf("before epoch 4: %v", got)
		}
	})
}

// TestEachBeforeReadsWithTheSchemaGiven: the epoch may widen a column, and
// then looks for its rows as the table will hold them.
func TestEachBeforeReadsWithTheSchemaGiven(t *testing.T) {
	writer := mustOpen(t, t.TempDir(), writerA)
	narrow := row.MustSchema(row.Column{Name: "key", Kind: row.KindInt}, row.Column{Name: "amount", Kind: row.KindInt})
	commitRows(t, writer, 1, narrow, zset.Insert(row.Make(row.Int(1), row.Int(2))))
	if got := beforeEpoch(t, writer, 2, stagedSchema); !maps.Equal(got, map[row.Row]int64{stagedRow(1, 2): 1}) {
		t.Errorf("read with the wider schema: %v", got)
	}
}

// TestNothingIsBeforeEpochZero: a writer may number its first epoch 0. Once
// that or a later one is committed, the table held nothing before it, and
// not what it holds now. A staged epoch 0 is compared with the same.
func TestNothingIsBeforeEpochZero(t *testing.T) {
	writer := mustOpen(t, t.TempDir(), writerA)
	for epoch := range uint64(3) {
		commitRows(t, writer, epoch, stagedSchema, zset.Insert(stagedRow(int64(epoch), 1)))
		if got := beforeEpoch(t, writer, 0, stagedSchema); len(got) != 0 {
			t.Errorf("with epoch %d committed, before epoch 0 the table held %v", epoch, got)
		}
		if got := beforeEpoch(t, writer, 1, stagedSchema); !maps.Equal(got, map[row.Row]int64{stagedRow(0, 1): 1}) {
			t.Errorf("with epoch %d committed, before epoch 1 the table held %v", epoch, got)
		}
	}
	staged, isNew, err := writer.Stage(t.Context(), 0)
	if err != nil || isNew {
		t.Fatalf("epoch 0 is new: %v, %v", isNew, err)
	}
	defer staged.Discard(t.Context())
	staged.Replace()
	mustAddRows(t, staged, stagedSchema, zset.Insert(stagedRow(0, 1)))
	if err := staged.Settle(t.Context()); err != nil {
		t.Fatal(err)
	}
	if changes, added, removed := staged.Counts(); changes != 1 || added != 1 || removed != 0 {
		t.Errorf("epoch 0 staged again is %d changes, %d added and %d removed, want its one row", changes, added, removed)
	}
}

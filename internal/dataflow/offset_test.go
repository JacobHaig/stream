package dataflow

import (
	"bytes"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

func TestOffsetWeightedRuns(t *testing.T) {
	const copies = 1_000_000_000
	key := func(record row.Row) row.Row { return row.Make(record.Get(0)) }
	value := func(record row.Row) row.Value { return record.Get(1) }
	missing := func(row.Row) row.Value { return row.Null() }
	newNode := func() *OffsetNode {
		return NewOffset(0, key, cmpRows, 2, []Offset{{Distance: -1, Value: value, Default: missing}, {Distance: copies, Value: value, Default: missing}})
	}
	step := func(node *OffsetNode, changes zset.Batch[row.Row]) zset.Batch[row.Row] {
		t.Helper()
		result, err := node.Step(t.Context(), []any{changes})
		if err != nil {
			t.Fatal(err)
		}
		return result.(zset.Batch[row.Row])
	}
	first := row.Make(row.Int(1), row.Int(1))
	second := row.Make(row.Int(1), row.Int(2))
	other := row.Make(row.Int(2), row.Int(3))
	node := newNode()
	got := step(node, zset.Batch[row.Row]{{Row: first, Weight: copies}, {Row: other, Weight: 1}})
	if len(got) != 3 || len(node.state[key(first)].rows.rows) != 1 {
		t.Fatal("expected three runs across two bags")
	}
	var full, delta bytes.Buffer
	if err := node.Snapshot(&full); err != nil {
		t.Fatal(err)
	}
	node.clearDelta()
	got = step(node, zset.Batch[row.Row]{{Row: second, Weight: 1}})
	want := zset.Batch[row.Row]{
		{Row: row.Concat(first, 2, row.Make(row.Null(), row.Null())), Weight: -1},
		{Row: row.Concat(first, 2, row.Make(row.Null(), row.Int(2))), Weight: 1},
		{Row: row.Concat(second, 2, row.Make(row.Int(1), row.Null())), Weight: 1},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	if err := node.snapshotDelta(&delta); err != nil {
		t.Fatal(err)
	}
	restored := newNode()
	if err := restored.Restore(&full); err != nil {
		t.Fatal(err)
	}
	if err := restored.restoreDelta(&delta); err != nil {
		t.Fatal(err)
	}
	removal := zset.Batch[row.Row]{{Row: first, Weight: -copies}}
	if got, want := step(restored, removal), step(node, removal); !slices.Equal(got, want) || len(got) != 4 {
		t.Fatalf("after restore got %v want %v", got, want)
	}
}

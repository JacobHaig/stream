package dataflow

import (
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// An ordered append can only replace the last lead. The new lag starts
// inside a weighted run. No earlier default should be evaluated.
func TestOrderedAppendBoundary(t *testing.T) {
	key := func(row.Row) row.Row { return row.Row{} }
	comparisons := 0
	order := func(first, second row.Row) int { comparisons++; return cmpRows(first, second) }
	value := func(record row.Row) row.Value { return record.Get(0) }
	missing := func(row.Row) row.Value { return row.Null() }
	offsets := NewOffset(0, key, order, 1, []Offset{{Distance: -3, Value: value, Default: missing}, {Distance: 1, Value: value, Default: missing}})
	ranked := NewTopN(0, key, order, 5, 1)
	step := func(node Node, batch zset.Batch[row.Row]) zset.Batch[row.Row] {
		t.Helper()
		result, err := node.Step(t.Context(), []any{batch})
		if err != nil {
			t.Fatal(err)
		}
		return result.(zset.Batch[row.Row])
	}
	rows := make(zset.Batch[row.Row], 1000)
	for index := range rows {
		rows[index] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(index))), Weight: 1}
	}
	rows[998].Weight = 5
	step(offsets, rows)
	step(ranked, rows)
	comparisons = 0
	delta := zset.Batch[row.Row]{{Row: row.Make(row.Int(1000)), Weight: 1}}
	want := zset.Batch[row.Row]{
		{Row: row.Make(row.Int(999), row.Int(998), row.Null()), Weight: -1},
		{Row: row.Make(row.Int(999), row.Int(998), row.Int(1000)), Weight: 1},
		{Row: row.Make(row.Int(1000), row.Int(998), row.Null()), Weight: 1},
	}
	if got := step(offsets, delta); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := step(ranked, delta); len(got) != 0 {
		t.Fatalf("ranks changed: %v", got)
	}
	if comparisons >= len(rows) {
		t.Fatalf("append compared the entire partition (%d comparisons)", comparisons)
	}
}

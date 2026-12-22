package dataflow

import (
	"bytes"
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

// A move between distant positions must not evaluate the rows between
// them. A change below the cutoff must not enumerate the winners, even
// when the first rank alone contains thousands of peers.
func TestOrderedLocalEdits(t *testing.T) {
	key := func(row.Row) row.Row { return row.Row{} }
	var comparisons, reads int
	order := func(first, second row.Row) int { comparisons++; return cmpRows(first, second) }
	peers := func(first, second row.Row) bool { comparisons++; return first.Get(0) == second.Get(0) }
	value := func(record row.Row) row.Value { reads++; return record.Get(1) }
	missing := func(row.Row) row.Value { reads++; return row.Null() }
	const count = 4096
	rows := make(zset.Batch[row.Row], count)
	for index := range rows {
		rows[index] = zset.Change[row.Row]{Row: row.Make(row.Int(1), row.Int(int64(index))), Weight: 1}
	}
	step := func(node Node, batch zset.Batch[row.Row]) zset.Batch[row.Row] {
		t.Helper()
		result, err := node.Step(t.Context(), []any{batch})
		if err != nil {
			t.Fatal(err)
		}
		return result.(zset.Batch[row.Row])
	}
	offsets := NewOffset(0, key, order, 2, []Offset{{-3, value, missing}, {2, value, missing}})
	step(offsets, rows)
	reads = 0
	move := zset.Batch[row.Row]{{Row: rows[8].Row, Weight: -1}, {Row: rows[count-8].Row, Weight: 1}}
	step(offsets, move)
	// Two columns, two windows of five neighbours and a run of at
	// most two copies, in each of the old and new trees.
	if reads > 2*2*7*2 {
		t.Fatalf("move evaluated %d values", reads)
	}
	for _, node := range []*TopNNode{NewTopN(0, key, order, count-1, 2), NewTopN(0, key, order, 1, 2).WithTies(peers, false), NewTopN(0, key, order, 1, 2).WithTies(peers, true)} {
		step(node, rows)
		comparisons = 0
		if got := step(node, zset.Batch[row.Row]{{Row: row.Make(row.Int(2), row.Int(0)), Weight: 1}}); len(got) != 0 || comparisons > 200 {
			t.Fatalf("below cutoff: %d changes and %d comparisons", len(got), comparisons)
		}
		if node.peers != nil {
			comparisons = 0
			got := step(node, rows[count/2:count/2+1])
			if len(got) != 1 || got[0].Weight != 1 || comparisons > 200 {
				t.Fatalf("within tie: %d changes and %d comparisons", len(got), comparisons)
			}
		}
	}
}

// The in-memory index is disposable. The same full and delta records
// must work on either side of a restart, including an expiry.
func TestOrderedCheckpoint(t *testing.T) {
	key := func(row.Row) row.Row { return row.Row{} }
	rows := zset.Batch[row.Row]{
		{Row: row.Make(row.Int(1)), Weight: 2},
		{Row: row.Make(row.Int(3)), Weight: 4},
	}
	saved := NewDistinct(0, key)
	saved.state[row.Row{}] = &distinctGroup[row.Row]{rows: bag[row.Row]{rows: rows, total: 6}, touched: lastTouch{at: 5, known: true}}
	var full, delta bytes.Buffer
	if err := saved.Snapshot(&full); err != nil {
		t.Fatal(err)
	}
	var now int64 = 6
	node := NewTopN(0, key, cmpRows, 3, 1)
	node.ExpireAfter(StateTTL{Now: func() (int64, bool) { return now, true }, Length: 2})
	if err := node.Restore(&full); err != nil {
		t.Fatal(err)
	}
	step := func(changes zset.Batch[row.Row]) {
		t.Helper()
		if _, err := node.Step(t.Context(), []any{changes}); err != nil {
			t.Fatal(err)
		}
		if err := node.snapshotDelta(&delta); err != nil {
			t.Fatal(err)
		}
		node.clearDelta()
		if err := saved.restoreDelta(&delta); err != nil {
			t.Fatal(err)
		}
	}
	middle := zset.Change[row.Row]{Row: row.Make(row.Int(2)), Weight: 1}
	step(zset.Batch[row.Row]{middle})
	want := zset.Batch[row.Row]{rows[0], middle, rows[1]}
	group := saved.state[row.Row{}]
	if !slices.Equal(group.rows.rows, want) || group.touched.at != now {
		t.Fatal("unsorted runs or lost touch time")
	}
	now = 9
	step(nil)
	if len(saved.state) != 0 || node.StateSize() != 0 || len(node.trees) != 0 {
		t.Fatal("expiry left a partition behind")
	}
}

package dataflow

import (
	"bytes"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

func TestTopNStateBound(t *testing.T) {
	const limit = 40 // exercise bags large enough to build a lookup index
	key := func(value row.Row) row.Row { return row.Make(value.Get(0)) }
	for _, appendOnly := range []bool{true, false} {
		newNode := func() *TopNNode {
			node := NewTopN(0, key, cmpRows, limit, 2)
			if appendOnly {
				node.OnlyInserts()
			}
			return node
		}
		node := newNode()
		var batch zset.Batch[row.Row]
		for partition := range 3 {
			for index := range 500 {
				batch = append(batch, zset.Change[row.Row]{Row: row.Make(row.Int(int64(partition)), row.Int(int64(500-index))), Weight: 1})
			}
		}
		step := func(node *TopNNode, changes zset.Batch[row.Row]) zset.Batch[row.Row] {
			t.Helper()
			result, err := node.Step(t.Context(), []any{changes})
			if err != nil {
				t.Fatal(err)
			}
			return result.(zset.Batch[row.Row])
		}
		check := func(node *TopNNode, want int) {
			t.Helper()
			if node.StateSize() != 3 {
				t.Fatalf("got %d keys", node.StateSize())
			}
			for groupKey, group := range node.state {
				if len(group.rows.rows) != want || group.rows.total != int64(want) {
					t.Fatalf("key %v: %d distinct rows and %d copies, want %d of each", groupKey, len(group.rows.rows), group.rows.total, want)
				}
			}
		}
		step(node, batch)
		want := 500
		if appendOnly {
			want = limit
		}
		check(node, want)
		var full, delta bytes.Buffer
		if err := node.Snapshot(&full); err != nil {
			t.Fatal(err)
		}
		node.clearDelta()
		restored := newNode()
		if err := restored.Restore(&full); err != nil {
			t.Fatal(err)
		}
		check(restored, want)
		var changes zset.Batch[row.Row]
		if appendOnly {
			changes = append(changes, zset.Change[row.Row]{Row: row.Make(row.Int(0), row.Int(-1)), Weight: 10000})
		} else {
			for _, change := range batch[500-limit : 500] {
				change.Weight = -1
				changes = append(changes, change)
			}
		}
		if got, want := step(restored, changes), step(node, changes); !slices.Equal(got, want) || len(got) != 2*limit {
			t.Fatal("restored node did not replace all ranks identically")
		}
		if err := node.snapshotDelta(&delta); err != nil {
			t.Fatal(err)
		}
		replay := newNode()
		if err := replay.restoreDelta(&delta); err != nil {
			t.Fatal(err)
		}
		group := replay.state[row.Make(row.Int(0))]
		if len(replay.state) != 1 || group == nil {
			t.Fatal("delta must hold just the changed key")
		}
		if appendOnly {
			if len(group.rows.rows) != 1 || group.rows.total != limit {
				t.Fatal("duplicate copies exceeded the bound")
			}
			removal := zset.Batch[row.Row]{{Row: changes[0].Row, Weight: -1}}
			if _, err := node.Step(t.Context(), []any{removal}); err == nil {
				t.Fatal("accepted removal on insert-only input")
			}
		} else if len(group.rows.rows) != 500-limit || group.rows.rows[0].Row.Get(1).Int() != limit+1 {
			t.Fatal("unexpected candidates after promotion")
		}
	}
}

func TestTopNPeerStateBound(t *testing.T) {
	key := func(row.Row) row.Row { return row.Row{} }
	peers := func(first, second row.Row) bool { return first.Get(0) == second.Get(0) }
	for _, dense := range []bool{false, true} {
		node := NewTopN(0, key, cmpRows, 2, 2).WithTies(peers, dense)
		node.OnlyInserts()
		for epoch := range 10 {
			var batch zset.Batch[row.Row]
			for index := range 100 {
				value := row.Make(row.Int(int64(index-epoch)), row.Int(int64(index)))
				batch = append(batch, zset.Change[row.Row]{Row: value, Weight: 10000})
			}
			if _, err := node.Step(t.Context(), []any{batch}); err != nil {
				t.Fatal(err)
			}
			group := node.state[row.Row{}]
			want := 1
			if dense {
				want = 2 + min(epoch, 1)
			}
			if len(group.rows.rows) != want || group.rows.total != int64(want)*10000 {
				t.Fatalf("dense %v epoch %d: got %d entries, weight %d, want %d entries of weight 10000", dense, epoch, len(group.rows.rows), group.rows.total, want)
			}
		}
	}
}

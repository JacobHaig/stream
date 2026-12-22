package dataflow

import (
	"bytes"
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Check weighted offsets and dense ranks across blocks, including peers
// that straddle the cutoff. Recompute on expanded copies after each step.
func TestOrderedBlocks(t *testing.T) {
	key := func(row.Row) row.Row { return row.Row{} }
	peers := func(first, second row.Row) bool { return first.Get(0) == second.Get(0) }
	value := func(record row.Row) row.Value { return record.Get(1) }
	missing := func(row.Row) row.Value { return row.Null() }
	const count = 4096
	const limit = 121
	const distance = 311
	newNodes := func() []Node {
		return []Node{
			NewOffset(0, key, cmpRows, 2, []Offset{{-distance, value, missing}, {3, value, missing}}),
			NewTopN(0, key, cmpRows, limit, 2).WithTies(peers, true),
			NewTopN(0, key, cmpRows, 5, 2).WithTies(peers, true),
		}
	}
	nodes := newNodes()
	actual := make([]map[row.Row]int64, len(nodes))
	for index := range nodes {
		actual[index] = map[row.Row]int64{}
	}
	rows := make(zset.Batch[row.Row], count)
	for index := range rows {
		rows[index].Row = row.Make(row.Int(int64(index/13)), row.Int(int64(index)))
	}
	random := rand.New(rand.NewPCG(17, 22))
	for epoch := range 16 {
		var delta zset.Batch[row.Row]
		var copies []row.Row
		for index, entry := range rows {
			weight := entry.Weight
			switch {
			case epoch == 0 && index%2 == 0:
				weight = 1 + int64(index%3)
			case epoch == 1 && index%2 != 0:
				weight = 1
			case epoch == 15 || epoch == 12 && index < count*3/4:
				weight = 0
			case epoch > 1 && random.IntN(20) == 0:
				weight = random.Int64N(4)
			}
			if weight != entry.Weight {
				delta = append(delta, zset.Change[row.Row]{Row: entry.Row, Weight: weight - entry.Weight})
				rows[index].Weight = weight
			}
			for range weight {
				copies = append(copies, entry.Row)
			}
		}
		if epoch == 10 {
			restored := newNodes()
			for index, node := range nodes {
				var snapshot bytes.Buffer
				if err := node.Snapshot(&snapshot); err != nil {
					t.Fatal(err)
				}
				if err := restored[index].Restore(&snapshot); err != nil {
					t.Fatal(err)
				}
			}
			nodes = restored
		}
		neighbour := func(position int) row.Value {
			if position < 0 || position >= len(copies) {
				return row.Null()
			}
			return value(copies[position])
		}
		for index, node := range nodes {
			result, err := node.Step(t.Context(), []any{delta})
			if err != nil {
				t.Fatal(err)
			}
			for _, change := range result.(zset.Batch[row.Row]) {
				actual[index][change.Row] += change.Weight
				if actual[index][change.Row] == 0 {
					delete(actual[index], change.Row)
				}
			}
			want := map[row.Row]int64{}
			var rank int64
			for position, record := range copies {
				if index == 0 {
					want[row.Concat(record, 2, row.Make(neighbour(position-distance), neighbour(position+3)))]++
					continue
				}
				if position == 0 || !peers(record, copies[position-1]) {
					rank++
				}
				if rank > int64(node.(*TopNNode).limit) {
					break
				}
				want[row.Concat(record, 2, row.Make(row.Int(rank)))]++
			}
			if !maps.Equal(actual[index], want) {
				t.Fatalf("epoch %d node %d: got %d distinct rows, want %d", epoch, index, len(actual[index]), len(want))
			}
		}
	}
}

// Repeated two-row appends must fill blocks. Check the whole sequence
// after rotations, a larger append and a cutoff inside a weighted run.
func TestOrderedBlockAppends(t *testing.T) {
	node := NewTopN(0, func(row.Row) row.Row { return row.Row{} }, cmpRows, 5, 1)
	var tree *orderTree
	var count int
	appendRows := func(length int) {
		delta := make(zset.Batch[row.Row], length)
		for index := range delta {
			delta[index] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(count))), Weight: 2}
			count++
		}
		tree = node.merge(tree, delta)
	}
	for range 8 * orderBlock {
		appendRows(2)
	}
	if tree.height != 5 {
		t.Fatalf("height %d for sixteen full blocks", tree.height)
	}
	appendRows(orderBlock*7 + 11)
	keep := int64(count*2 - 5)
	tree = node.trim(tree, keep)
	if tree.total != keep || tree.size != count-2 {
		t.Fatalf("trim left %d copies in %d runs", tree.total, tree.size)
	}
	var cursor orderCursor
	cursor.seek(tree, 0)
	for position := range keep {
		if cursor.current == nil || cursor.current.Row.Get(0).Int() != position/2 {
			t.Fatalf("wrong copy at %d", position)
		}
		cursor.advance(1)
	}
	if cursor.current != nil {
		t.Fatal("trim left an extra copy")
	}
}

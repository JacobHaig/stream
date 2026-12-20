package dataflow

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// liveHeap returns the bytes of live objects once the collector is done.
func liveHeap() int64 {
	var stats runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

// What the process holds for a join on disk must stay within the budget,
// whatever the rows look like: many keys with wide rows, or a key with many.
func TestSpineJoinHeapStaysWithinItsBudget(t *testing.T) {
	const budget = 8 << 20 // what spineGraph gives
	for _, shape := range []struct {
		name              string
		keys, rows, width int
	}{
		{"narrow rows", 40_000, 40_000, 16},
		{"wide rows", 6_000, 6_000, 6_000},
		{"many rows a key", 40, 40_000, 200},
	} {
		t.Run(shape.name, func(t *testing.T) {
			before := liveHeap()
			graph := spineGraph(t, t.TempDir())
			written := 0
			for epoch := uint64(1); written < shape.rows; epoch++ {
				batch := make(zset.Batch[row.Row], 0, 1000)
				for range min(1000, shape.rows-written) {
					batch = append(batch, zset.Change[row.Row]{Row: paddedRow(int64(written%shape.keys), int64(written), shape.width), Weight: 1})
					written++
				}
				stepEpoch(t, graph, epoch, batch, nil)
			}
			held, said := liveHeap()-before, graph.StateMemory()
			t.Logf("state of %d MiB: heap %.2f MiB, the graph says %.2f MiB", shape.rows*shape.width>>20, float64(held)/(1<<20), float64(said)/(1<<20))
			if held > budget {
				t.Errorf("the join holds %d bytes, over its budget of %d", held, budget)
			}
			if said > budget {
				t.Errorf("the graph says its state holds %d bytes, over its budget of %d", said, budget)
			}
			runtime.KeepAlive(graph)
		})
	}
}

// The estimate for state in Go maps is judged against the heap itself. A
// ledger can live with an estimate that is a third off, not with one that
// is several times off.
func TestStateMemoryMatchesTheHeap(t *testing.T) {
	type order struct {
		Customer string
		Note     string
		Amount   int64
	}
	rowKey := func(value row.Row) row.Row { return row.Make(value.Get(0)) }
	rows := func(count, keys, width int) zset.Batch[row.Row] {
		batch := make(zset.Batch[row.Row], count)
		for place := range batch {
			batch[place] = zset.Change[row.Row]{Row: paddedRow(int64(place%keys), int64(place), width), Weight: 1}
		}
		return batch
	}
	const count = 60_000
	count64 := Agg[row.Row, int64, int64]{
		Add:    func(sum int64, _ row.Row, weight int64) int64 { return sum + weight },
		Result: func(sum, _ int64) (int64, error) { return sum, nil },
	}
	for _, shape := range []struct {
		name  string
		node  func() Node
		batch func() any
	}{
		{"join, a row a key", func() Node {
			return NewJoin(InnerJoin, 0, 1, rowKey, rowKey, func(one, _ row.Row) row.Row { return one }, nil, nil)
		}, func() any { return rows(count, count, 40) }},
		{"join, many rows a key", func() Node {
			return NewJoin(InnerJoin, 0, 1, rowKey, rowKey, func(one, _ row.Row) row.Row { return one }, nil, nil)
		}, func() any { return rows(count, 300, 40) }},
		{"group", func() Node {
			return NewGroup(0, rowKey, count64, func(key row.Row, total int64) row.Row { return row.Make(key.Get(0), row.Int(total)) })
		}, func() any { return rows(count, count, 40) }},
		{"group, exact sums beyond 127 bits", func() Node {
			// The accumulator of a compiled plan: a list of slots, each
			// with a pointer to its sum.
			type slot struct{ Sum *FloatSum }
			type slots struct{ List []slot }
			apart := Agg[row.Row, *slots, float64]{
				Add: func(held *slots, value row.Row, weight int64) *slots {
					if held == nil {
						held = &slots{List: []slot{{&FloatSum{}}}}
					}
					held.List[0].Sum.Add(1e300, weight)
					held.List[0].Sum.Add(float64(value.Get(1).Int())/10, weight)
					return held
				},
				Result: func(held *slots, _ int64) (float64, error) { return held.List[0].Sum.Float64(), nil },
			}
			return NewGroup(0, rowKey, apart, func(key row.Row, total float64) row.Row { return row.Make(key.Get(0), row.Float(total)) })
		}, func() any { return rows(count, count, 40) }},
		{"distinct", func() Node { return NewDistinct(0, rowKey) }, func() any { return rows(count, count, 40) }},
		{"auto cdc", func() Node {
			return NewCDCTable(AutoCDC, TableConfig{Name: "kept"}, 0, nil,
				SCD1Stage(rowKey, func(value row.Row) int64 { return value.Get(1).Int() }, nil, nil))
		}, func() any { return rows(count, count, 40) }},
		{"distinct, typed rows", func() Node {
			return NewDistinct(0, func(one order) string { return one.Customer })
		}, func() any {
			batch := make(zset.Batch[order], count)
			for place := range batch {
				batch[place] = zset.Change[order]{Row: order{fmt.Sprintf("customer-%07d", place), strings.Repeat("n", 70), int64(place)}, Weight: 1}
			}
			return batch
		}},
	} {
		t.Run(shape.name, func(t *testing.T) {
			before := liveHeap()
			graph := NewGraph("measured", 1)
			graph.Add(NewSource[row.Row]("left", nil, nil))
			graph.Add(NewSource[row.Row]("right", nil, nil))
			node := shape.node()
			graph.Add(node)
			if said := graph.StateMemory(); said != 0 {
				t.Errorf("empty state is said to hold %d bytes", said)
			}
			inputs := make([]any, len(node.Inputs()))
			inputs[0] = shape.batch()
			if _, err := node.Step(t.Context(), inputs); err != nil {
				t.Fatal(err)
			}
			clear(inputs)
			// Before the checkpoint an operator also holds what it changed.
			for _, when := range []string{"in the epoch", "after it"} {
				held, said := liveHeap()-before, graph.StateMemory()
				t.Logf("%s: heap %.1f MiB, estimate %.1f MiB, %.2fx", when, float64(held)/(1<<20), float64(said)/(1<<20), float64(said)/float64(held))
				if ratio := float64(said) / float64(held); ratio < 0.65 || ratio > 1.5 {
					t.Errorf("%s the state holds %d bytes of heap and is said to hold %d", when, held, said)
				}
				graph.Snapshotted(2)
			}
			runtime.KeepAlive(graph)
		})
	}
}

package dataflow

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Allocation ceilings for the operators.
//
// Each ceiling is a slope: the work is run over a small batch and over a
// batch four times larger, and the ceiling is on what each extra row
// costs. A slope ignores the fixed cost of building a graph, and it is the
// figure a regression moves, because the costs that matter here are the
// ones that scale with the rows or the keys. Allocation counts are exact,
// so these tests pass or fail the same on a busy machine.

// allocationsPerRow returns the extra allocations each extra input row
// costs. prepare builds the input for a batch of rows rows and returns the
// work to measure; building the input is left out of the count, because it
// allocates a row per row and would swamp what the operator costs.
func allocationsPerRow(t *testing.T, small, large int, prepare func(rows int) func()) float64 {
	t.Helper()
	count := func(rows int) float64 {
		work := prepare(rows)
		work() // warm the package's caches before counting
		return testing.AllocsPerRun(2, work)
	}
	smallAllocations, largeAllocations := count(small), count(large)
	slope := (largeAllocations - smallAllocations) / float64(large-small)
	t.Logf("%d rows: %.0f allocations; %d rows: %.0f allocations; %.3f per row",
		small, smallAllocations, large, largeAllocations, slope)
	return slope
}

// wideRow returns a row of columns columns whose first column is the key.
func wideRow(key int64, columns int, text string) row.Row {
	values := make([]row.Value, 0, columns)
	values = append(values, row.Int(key))
	for column := 1; column < columns; column++ {
		if column%3 == 0 {
			values = append(values, row.String(text))
			continue
		}
		values = append(values, row.Int(key*int64(column)))
	}
	return row.Make(values...)
}

// shapedRows returns rows changes over keys distinct keys, each row
// columns columns wide, with a string of textBytes bytes in every third
// column.
func shapedRows(seed uint64, rows, keys, columns, textBytes int) zset.Batch[row.Row] {
	random := rand.New(rand.NewPCG(seed, seed+1))
	text := strings.Repeat("abcdefgh", textBytes/8+1)[:textBytes]
	batch := make(zset.Batch[row.Row], rows)
	for index := range batch {
		batch[index] = zset.Change[row.Row]{
			Row:    wideRow(random.Int64N(int64(keys)), columns, text),
			Weight: 1,
		}
	}
	return batch
}

// loadShape is one arrangement of the same number of rows.
type loadShape struct {
	name     string
	keysOf   func(rows int) int // distinct keys in a batch of rows rows
	columns  int
	textSize int
	ceiling  float64 // allocations an input row may cost
}

// The shapes a pipeline really meets: narrow rows that repeat a few keys,
// rows almost all of whose keys are distinct (a high-cardinality join or
// group), rows with a hundred columns, and rows carrying a kilobyte of
// text.
func loadShapes(narrow, highCardinality, wide, longStrings float64) []loadShape {
	return []loadShape{
		{"low cardinality", func(rows int) int { return max(rows/100, 1) }, 4, 8, narrow},
		{"high cardinality", func(rows int) int { return rows }, 4, 8, highCardinality},
		{"wide rows", func(rows int) int { return max(rows/100, 1) }, 100, 8, wide},
		{"long strings", func(rows int) int { return max(rows/100, 1) }, 4, 1024, longStrings},
	}
}

// TestJoinAllocationsPerRow holds an incremental equi-join's cost per row
// of input. The join keeps both sides integrated and indexed, so a row
// costs its place in a bag, and a key seen for the first time costs a bag
// of its own: the high-cardinality shape, where every row is a new key, is
// the expensive one and has its own ceiling.
func TestJoinAllocationsPerRow(t *testing.T) {
	for _, shape := range loadShapes(3.40, 5.00, 3.40, 3.40) {
		t.Run(shape.name, func(t *testing.T) {
			perRow := allocationsPerRow(t, 4_000, 16_000, func(rows int) func() {
				keys := shape.keysOf(rows)
				left := shapedRows(1, rows/2, keys, shape.columns, shape.textSize)
				right := shapedRows(2, rows/2, keys, shape.columns, shape.textSize)
				return func() {
					graph, leftID, rightID, _ := joinGraph()
					if _, err := graph.Exec(context.Background(), map[NodeID]any{leftID: left, rightID: right}); err != nil {
						t.Fatal(err)
					}
				}
			})
			if perRow > shape.ceiling {
				t.Errorf("a %s row costs the join %.3f allocations, ceiling %.2f", shape.name, perRow, shape.ceiling)
			}
		})
	}
}

// rowGroupGraph is a graph that counts the rows of each key.
func rowGroupGraph() (*Graph, NodeID, NodeID) {
	graph := NewGraph("g", 1)
	source := graph.Add(NewSource[row.Row]("in", nil, nil))
	group := graph.Add(NewGroup(source, firstCol, CountAgg[row.Row](),
		func(key row.Row, count int64) row.Row { return row.Make(key.Get(0), row.Int(count)) }))
	return graph, source, group
}

// TestGroupAllocationsPerRow holds an aggregate's cost per row of input. A
// group that a batch touches costs an output row, and a group seen for the
// first time costs its accumulator, so the high-cardinality shape, where
// every row makes its own group, is the expensive one.
func TestGroupAllocationsPerRow(t *testing.T) {
	for _, shape := range loadShapes(3.40, 6.80, 3.40, 3.40) {
		t.Run(shape.name, func(t *testing.T) {
			perRow := allocationsPerRow(t, 4_000, 16_000, func(rows int) func() {
				batch := shapedRows(3, rows, shape.keysOf(rows), shape.columns, shape.textSize)
				return func() {
					graph, source, _ := rowGroupGraph()
					if _, err := graph.Exec(context.Background(), map[NodeID]any{source: batch}); err != nil {
						t.Fatal(err)
					}
				}
			})
			if perRow > shape.ceiling {
				t.Errorf("a %s row costs the aggregate %.3f allocations, ceiling %.2f", shape.name, perRow, shape.ceiling)
			}
		})
	}
}

// TestDistinctAllocationsPerRow holds distinct-by-key at its cost per row.
func TestDistinctAllocationsPerRow(t *testing.T) {
	for _, shape := range loadShapes(3.40, 4.70, 3.40, 3.40) {
		t.Run(shape.name, func(t *testing.T) {
			perRow := allocationsPerRow(t, 4_000, 16_000, func(rows int) func() {
				batch := shapedRows(4, rows, shape.keysOf(rows), shape.columns, shape.textSize)
				return func() {
					graph := NewGraph("d", 1)
					source := graph.Add(NewSource[row.Row]("in", nil, nil))
					graph.Add(NewDistinct(source, firstCol))
					if _, err := graph.Exec(context.Background(), map[NodeID]any{source: batch}); err != nil {
						t.Fatal(err)
					}
				}
			})
			if perRow > shape.ceiling {
				t.Errorf("a %s row costs distinct %.3f allocations, ceiling %.2f", shape.name, perRow, shape.ceiling)
			}
		})
	}
}

// TestJoinStateAllocationsPerKey holds the cost of writing and reading a
// join's state, per key of the index. This is the path that once cost two
// objects a key because the codec takes a pointer through a function
// value, and these states hold millions of keys.
func TestJoinStateAllocationsPerKey(t *testing.T) {
	saved := func(keys int) []byte {
		batch := shapedRows(5, keys, keys, 4, 8)
		graph, leftID, rightID, joinID := joinGraph()
		if _, err := graph.Exec(context.Background(), map[NodeID]any{leftID: batch, rightID: zset.Batch[row.Row](nil)}); err != nil {
			t.Fatal(err)
		}

		var out bytes.Buffer
		if err := graph.SnapshotNode(joinID, &out, false); err != nil {
			t.Fatal(err)
		}
		return bytes.Clone(out.Bytes())
	}
	writePerKey := func(keys int) float64 {
		batch := shapedRows(5, keys, keys, 4, 8)
		graph, leftID, rightID, joinID := joinGraph()
		if _, err := graph.Exec(context.Background(), map[NodeID]any{leftID: batch, rightID: zset.Batch[row.Row](nil)}); err != nil {
			t.Fatal(err)
		}

		return testing.AllocsPerRun(2, func() {
			var out bytes.Buffer
			if err := graph.SnapshotNode(joinID, &out, false); err != nil {
				t.Fatal(err)
			}
		})
	}
	smallWrite, largeWrite := writePerKey(2_000), writePerKey(8_000)
	writeSlope := (largeWrite - smallWrite) / 6_000
	t.Logf("snapshot: 2,000 keys %.0f allocations, 8,000 keys %.0f, %.4f per key", smallWrite, largeWrite, writeSlope)
	if writeSlope > 0.10 {
		t.Errorf("writing a join snapshot costs %.4f allocations per key, ceiling 0.10", writeSlope)
	}

	labelGraph, _, _, labelJoinID := joinGraph()
	label := labelGraph.Node(labelJoinID).Label()
	readPerKey := func(keys int) float64 {
		state := saved(keys)
		return testing.AllocsPerRun(2, func() {
			graph, _, _, joinID := joinGraph()
			if err := graph.RestoreNode(joinID, label, bytes.Clone(state)); err != nil {
				t.Fatal(err)
			}
		})
	}
	smallRead, largeRead := readPerKey(2_000), readPerKey(8_000)
	readSlope := (largeRead - smallRead) / 6_000
	t.Logf("restore: 2,000 keys %.0f allocations, 8,000 keys %.0f, %.4f per key", smallRead, largeRead, readSlope)
	if readSlope > 0.20 {
		t.Errorf("restoring a join snapshot costs %.4f allocations per key, ceiling 0.20", readSlope)
	}
}

// TestCDCAllocationsPerEvent holds AUTO CDC at its cost per event, over
// the arrival patterns a change feed really has: events in order, events
// that arrive late, and events delivered twice. A duplicate must cost no
// output at all, and these ceilings say so in allocations.
func TestCDCAllocationsPerEvent(t *testing.T) {
	for _, arrival := range []struct {
		name    string
		build   func(rows, keys int) zset.Batch[row.Row]
		ceiling float64
	}{
		{"in order", cdcInOrder, 13.00},
		{"late", cdcLate, 13.00},
		{"duplicates", cdcDuplicated, 10.50},
	} {
		t.Run(arrival.name, func(t *testing.T) {
			perRow := allocationsPerRow(t, 4_000, 16_000, func(rows int) func() {
				batch := arrival.build(rows, max(rows/4, 1))
				return func() {
					graph, source, _, _ := cdcGraph()
					if _, err := graph.Exec(context.Background(), map[NodeID]any{source: batch}); err != nil {
						t.Fatal(err)
					}
				}
			})
			if perRow > arrival.ceiling {
				t.Errorf("a %s CDC event costs %.3f allocations, ceiling %.2f", arrival.name, perRow, arrival.ceiling)
			}
		})
	}
}

// cdcInOrder returns rows events over keys keys, sequence numbers rising.
func cdcInOrder(rows, keys int) zset.Batch[row.Row] {
	batch := make(zset.Batch[row.Row], rows)
	for index := range batch {
		batch[index] = zset.Change[row.Row]{
			Row:    row.Make(row.Int(int64(index%keys)), row.Int(int64(index+1)), row.Int(int64(index%6))),
			Weight: 1,
		}
	}
	return batch
}

// cdcLate returns the same events with a fifth of them carrying a sequence
// number older than one already delivered for their key.
func cdcLate(rows, keys int) zset.Batch[row.Row] {
	batch := cdcInOrder(rows, keys)
	for index := range batch {
		if index%5 != 0 || index < keys {
			continue
		}
		old := batch[index].Row
		batch[index].Row = row.Make(old.Get(0), row.Int(old.Get(1).Int()-int64(keys)), old.Get(2))
	}
	return batch
}

// cdcDuplicated returns the same events with every event delivered twice,
// one after the other, as an at-least-once feed delivers them.
func cdcDuplicated(rows, keys int) zset.Batch[row.Row] {
	source := cdcInOrder(rows/2, keys)
	batch := make(zset.Batch[row.Row], 0, rows)
	for _, change := range source {
		batch = append(batch, change, change)
	}
	return batch
}

// TestCDCDuplicatesChangeNothing is the correctness claim behind the
// duplicate shape above: delivering every event twice must leave the same
// table as delivering each once.
func TestCDCDuplicatesChangeNothing(t *testing.T) {
	run := func(batch zset.Batch[row.Row]) string {
		graph, source, scd1ID, _ := cdcGraph()
		result, err := graph.Exec(context.Background(), map[NodeID]any{source: batch})
		if err != nil {
			t.Fatal(err)
		}
		out, _ := result.Output(scd1ID).(zset.Batch[row.Row])
		var text strings.Builder
		for _, change := range zset.Consolidate(out) {
			fmt.Fprintf(&text, "%s=%d\n", change.Row.Encoding(), change.Weight)
		}
		return text.String()
	}
	once := run(cdcInOrder(2_000, 500))
	twice := run(cdcDuplicated(4_000, 500))
	if once != twice {
		t.Error("delivering every AUTO CDC event twice does not leave the table that delivering each once leaves")
	}
}

// TestLateCDCEventCostDoesNotGrowWithHistory: an event that arrives late
// changes the version before it and adds its own, and that is all. What it
// costs must therefore not depend on how many versions the key already
// has. Rebuilding the key's whole history and letting the consolidation
// cancel what did not change cost 12 allocations for every version in it,
// so one late event against a history of 800 cost 9,655 allocations.
func TestLateCDCEventCostDoesNotGrowWithHistory(t *testing.T) {
	costOfOneLateEvent := func(history int) float64 {
		graph, source, _, _ := cdcGraph()
		built := make(zset.Batch[row.Row], history)
		for index := range built {
			built[index] = zset.Change[row.Row]{
				Row:    row.Make(row.Int(1), row.Int(int64(index+1)*10), row.Int(3)),
				Weight: 1,
			}
		}
		if _, err := graph.Exec(context.Background(), map[NodeID]any{source: built}); err != nil {
			t.Fatal(err)
		}
		// Sequence 15 lands between the first and the second event, so
		// every version after it keeps the row it already had.
		late := zset.Batch[row.Row]{{Row: row.Make(row.Int(1), row.Int(15), row.Int(4)), Weight: 1}}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if _, err := graph.Exec(context.Background(), map[NodeID]any{source: late}); err != nil {
			t.Fatal(err)
		}
		runtime.ReadMemStats(&after)
		return float64(after.Mallocs - before.Mallocs)
	}
	short, long := costOfOneLateEvent(50), costOfOneLateEvent(800)
	t.Logf("one late event: %.0f allocations behind 50 versions, %.0f behind 800", short, long)
	if long > short+100 {
		t.Errorf("one late event costs %.0f allocations behind 50 versions and %.0f behind 800: the cost grows with the history", short, long)
	}
}

// TestLateCDCEventsGiveTheSameHistory: the versions a key ends with must
// not depend on the order its events arrive in. Every prefix order of the
// same events must leave the same table.
func TestLateCDCEventsGiveTheSameHistory(t *testing.T) {
	events := make([]row.Row, 24)
	for index := range events {
		events[index] = row.Make(row.Int(int64(index%3)), row.Int(int64(index+1)*10), row.Int(int64(index%5)))
	}
	integrate := func(batches [][]row.Row) map[string]int64 {
		graph, source, _, scd2ID := cdcGraph()
		table := map[string]int64{}
		for _, batch := range batches {
			delta := make(zset.Batch[row.Row], len(batch))
			for index, event := range batch {
				delta[index] = zset.Change[row.Row]{Row: event, Weight: 1}
			}
			result, err := graph.Exec(context.Background(), map[NodeID]any{source: delta})
			if err != nil {
				t.Fatal(err)
			}
			out, _ := result.Output(scd2ID).(zset.Batch[row.Row])
			for _, change := range out {
				table[change.Row.Encoding()] += change.Weight
				if table[change.Row.Encoding()] == 0 {
					delete(table, change.Row.Encoding())
				}
			}
		}
		return table
	}
	inOrder := integrate([][]row.Row{events})
	for _, split := range []int{1, 5, 12, 23} {
		reversed := append(append([]row.Row(nil), events[split:]...), events[:split]...)
		late := integrate([][]row.Row{reversed[:split], reversed[split:]})
		if len(late) != len(inOrder) {
			t.Fatalf("split %d: %d versions, want %d", split, len(late), len(inOrder))
		}
		for version, weight := range inOrder {
			if late[version] != weight {
				t.Fatalf("split %d: version %q has weight %d, want %d", split, version, late[version], weight)
			}
		}
	}
}

// TestKeyedJoinsBuildEachKeyOnce: a key function over rows builds a row,
// so it allocates, and every keyed operator calls it once per input row.
// Calling it twice for the same row is therefore an allocation a row
// thrown away, and these are the joins that used to do it: an outer join
// worked out which keys gain or lose a match before it probed, and a semi
// or anti join tested a left row's key and then indexed the row under it.
// Allocations an input row, before and after keeping the keys:
//
//	left join   6.038 -> 3.040      semi join   4.519 -> 3.020
//	full join   6.038 -> 3.040      anti join   4.519 -> 3.020
func TestKeyedJoinsBuildEachKeyOnce(t *testing.T) {
	for _, operator := range []struct {
		name    string
		build   func() (*Graph, NodeID, NodeID)
		ceiling float64
	}{
		{"left join", func() (*Graph, NodeID, NodeID) {
			graph := NewGraph("lj", 1)
			leftID := graph.Add(NewSource[row.Row]("l", nil, nil))
			rightID := graph.Add(NewSource[row.Row]("r", nil, nil))
			graph.Add(NewJoin(LeftJoin, leftID, rightID, firstCol, firstCol,
				func(left, right row.Row) row.Row { return left },
				func(left row.Row) row.Row { return left }, nil))
			return graph, leftID, rightID
		}, 3.40},
		{"full join", func() (*Graph, NodeID, NodeID) {
			graph := NewGraph("fj", 1)
			leftID := graph.Add(NewSource[row.Row]("l", nil, nil))
			rightID := graph.Add(NewSource[row.Row]("r", nil, nil))
			graph.Add(NewJoin(FullJoin, leftID, rightID, firstCol, firstCol,
				func(left, right row.Row) row.Row { return left },
				func(left row.Row) row.Row { return left },
				func(right row.Row) row.Row { return right }))
			return graph, leftID, rightID
		}, 3.40},
		{"semi join", func() (*Graph, NodeID, NodeID) {
			graph := NewGraph("sj", 1)
			leftID := graph.Add(NewSource[row.Row]("l", nil, nil))
			rightID := graph.Add(NewSource[row.Row]("r", nil, nil))
			graph.Add(NewSemiJoin(false, leftID, rightID, firstCol, firstCol))
			return graph, leftID, rightID
		}, 3.40},
		{"anti join", func() (*Graph, NodeID, NodeID) {
			graph := NewGraph("aj", 1)
			leftID := graph.Add(NewSource[row.Row]("l", nil, nil))
			rightID := graph.Add(NewSource[row.Row]("r", nil, nil))
			graph.Add(NewSemiJoin(true, leftID, rightID, firstCol, firstCol))
			return graph, leftID, rightID
		}, 3.40},
	} {
		t.Run(operator.name, func(t *testing.T) {
			perRow := allocationsPerRow(t, 4_000, 16_000, func(rows int) func() {
				keys := max(rows/100, 1)
				left := shapedRows(6, rows/2, keys, 4, 8)
				right := shapedRows(7, rows/2, keys, 4, 8)
				return func() {
					graph, leftID, rightID := operator.build()
					if _, err := graph.Exec(context.Background(), map[NodeID]any{leftID: left, rightID: right}); err != nil {
						t.Fatal(err)
					}
				}
			})
			if perRow > operator.ceiling {
				t.Errorf("a row costs the %s %.3f allocations, ceiling %.2f", operator.name, perRow, operator.ceiling)
			}
		})
	}
}

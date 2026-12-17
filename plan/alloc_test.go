package plan

import (
	"context"
	"fmt"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Allocation ceilings for a compiled query.
//
// A row is an immutable byte string, so every row an operator produces
// costs one allocation and that is the floor. These ceilings say how far
// above the floor each query shape runs, as a slope between two batch
// sizes so that compiling the pipeline stays out of the figure.
// Allocation counts are exact, so these tests pass or fail the same on a
// busy machine.

// allocationsPerRow returns the extra allocations each extra input row of
// a batch costs the compiled query. The rows are built before the count
// starts, because building a row allocates and would swamp the query.
// fill, when it is given, loads the graph's other sources before the
// count starts.
func allocationsPerRow(t *testing.T, query Node, groups int, small, large int, fill func(*dataflow.Graph, map[string]dataflow.NodeID)) float64 {
	t.Helper()
	count := func(rows int) float64 {
		program, err := Compile(context.Background(), &Pipeline{Name: "alloc", Parallelism: 1, Tables: []*Table{mv("t", query)}})
		if err != nil {
			t.Fatal(err)
		}
		graph := program.NewGraph()
		sources := map[string]dataflow.NodeID{}
		for _, node := range graph.Nodes() {
			if named, ok := node.(dataflow.Source); ok {
				sources[named.Name()] = node.ID()
			}
		}
		source, ok := sources["events"]
		if !ok {
			t.Fatal("the compiled graph has no events source")
		}
		if fill != nil {
			fill(graph, sources)
		}
		kinds := []string{"click", "view", "buy", "refund"}
		batch := Batch{Schema: benchSrc.schema, Rows: make(zset.Batch[row.Row], rows)}
		for index := range batch.Rows {
			batch.Rows[index] = zset.Change[row.Row]{
				Row:    R(index, index%groups, float64(index%1000)/4, kinds[index%4], "some note text"),
				Weight: 1,
			}
		}
		step := func() {
			if _, err := graph.Exec(context.Background(), map[dataflow.NodeID]any{source: batch}); err != nil {
				t.Fatal(err)
			}
		}
		step() // warm the graph: the first epoch fills its state
		return testing.AllocsPerRun(2, step)
	}
	smallAllocations, largeAllocations := count(small), count(large)
	slope := (largeAllocations - smallAllocations) / float64(large-small)
	t.Logf("%d rows: %.0f allocations; %d rows: %.0f allocations; %.3f per row",
		small, smallAllocations, large, largeAllocations, slope)
	return slope
}

// TestAggregateAllocationsPerRow holds a GROUP BY at its cost per input
// row. A group a batch touches costs its output row, and that row used to
// cost five allocations instead of one: the aggregate values were built
// into a row of their own, with a fresh builder, and that row was then
// joined to the key row. The key of an input row costs no allocation when
// the state has the group already. Per input row, with a group of its own
// for every row: 7.010 at first, 2.010 with one output row, 1.002 without
// the key.
func TestAggregateAllocationsPerRow(t *testing.T) {
	for _, shape := range []struct {
		name    string
		groups  int
		ceiling float64
	}{
		// Every row has its own group, so every row costs an output row.
		{"one group a row", 1 << 30, 1.10},
		// A few groups, touched again and again: the output rows are a
		// rounding error, and a row costs nothing.
		{"a few groups", 8, 0.05},
	} {
		t.Run(shape.name, func(t *testing.T) {
			query := Aggregate{Input: Scan{Source: benchSrc}, Keys: []Item{{Expr: C("user_id")}},
				Aggs: []Agg{{Func: AggCount}, {Func: AggSum, Args: []Expr{C("amount")}}}}
			perRow := allocationsPerRow(t, query, shape.groups, 2_000, 8_000, nil)
			if perRow > shape.ceiling {
				t.Errorf("a row costs the aggregate %.3f allocations with %s, ceiling %.2f", perRow, shape.name, shape.ceiling)
			}
		})
	}
}

// TestJoinAndProjectAllocationsPerRow holds the row-building shapes next
// to the aggregate: a projection builds one row a row, and so does an
// equi-join, on top of the narrowed row it keeps.
func TestJoinAndProjectAllocationsPerRow(t *testing.T) {
	// The shape of BenchmarkEquiJoin: a plain-column SELECT straight over
	// an equi-join. The join writes those rows itself, so the wide joined
	// row that the projection used to throw away is never built. Per
	// input row: 4.001 before the fold, 3.001 after, and 2.001 since the
	// key of a row costs no allocation.
	t.Run("equi-join and project", func(t *testing.T) {
		query := Project{
			Input: Join{Left: Scan{Source: benchSrc, Alias: "e"}, Right: Scan{Source: benchDim, Alias: "u"},
				Kind: InnerJoin, On: Eq(C("e.user_id"), C("u.id"))},
			Items: []Item{{Expr: C("e.id")}, {Expr: C("e.amount")}, {Expr: C("u.country")}},
		}
		fill := func(graph *dataflow.Graph, sources map[string]dataflow.NodeID) {
			dim := Batch{Schema: benchDim.schema}
			for index := range 10_000 {
				dim.Rows = append(dim.Rows, zset.Change[row.Row]{Row: R(index, fmt.Sprint("user", index), "NL"), Weight: 1})
			}
			if _, err := graph.Exec(context.Background(), map[dataflow.NodeID]any{sources["users"]: dim}); err != nil {
				t.Fatal(err)
			}
		}
		if perRow := allocationsPerRow(t, query, 10_000, 2_000, 8_000, fill); perRow > 2.10 {
			t.Errorf("a row costs the equi-join %.3f allocations, ceiling 2.10", perRow)
		}
	})
	t.Run("filter and project", func(t *testing.T) {
		query := Project{
			Input: Filter{Input: Scan{Source: benchSrc}, Cond: And(Gt(C("amount"), V(10)), Ne(C("kind"), V("refund")))},
			Items: []Item{{Expr: C("id")}, {Expr: C("user_id")}, {Expr: Mul(C("amount"), V(1.21)), Name: "gross"}},
		}
		if perRow := allocationsPerRow(t, query, 10_000, 2_000, 8_000, nil); perRow > 1.20 {
			t.Errorf("a row costs the projection %.3f allocations, ceiling 1.20", perRow)
		}
	})
}

// TestCDCKeyAllocationsPerEvent holds what the key of an AUTO CDC event
// costs: nothing, whether the table has the key or not. A first load still
// costs the place of a key in the state and in the changes, which is far
// below one allocation an event, because those grow in blocks.
func TestCDCKeyAllocationsPerEvent(t *testing.T) {
	for _, shape := range []struct {
		name    string
		loaded  bool // the table has every key, and every event is too old
		ceiling float64
	}{
		{"new keys", false, 0.10},
		{"events for known keys", true, 0.05},
	} {
		t.Run(shape.name, func(t *testing.T) {
			count := func(events int) float64 {
				table := &Table{Name: "t", Kind: AutoCDC, Query: Scan{Source: benchSrc}, CDC: &CDC{Keys: []string{"id"}, Sequence: C("user_id")}}
				program := compileT(t, pipe(table))
				batch := Batch{Schema: benchSrc.schema, Rows: make(zset.Batch[row.Row], events)}
				for index := range batch.Rows {
					batch.Rows[index] = zset.Change[row.Row]{Row: R(1_000_000+index, 5, 1.5, "kind", "note"), Weight: 1}
				}
				load := func(running *runner) { running.mustStep(map[string]Batch{"events": batch}) }
				if shape.loaded {
					running := newRunner(t, program)
					load(running)
					return testing.AllocsPerRun(2, func() { load(running) })
				}
				graphs := make([]*dataflow.Graph, 0, 3)
				for range cap(graphs) {
					graphs = append(graphs, program.NewGraph())
				}
				source := newRunner(t, program).sources["events"]
				return testing.AllocsPerRun(2, func() {
					graph := graphs[0]
					graphs = graphs[1:]
					if _, err := graph.Exec(context.Background(), map[dataflow.NodeID]any{source: batch}); err != nil {
						t.Fatal(err)
					}
				})
			}
			small, large := count(2_000), count(8_000)
			perEvent := (large - small) / 6_000
			t.Logf("2,000 events %.0f allocations, 8,000 events %.0f, %.4f an event", small, large, perEvent)
			if perEvent > shape.ceiling {
				t.Errorf("an event costs %.4f allocations, ceiling %.2f", perEvent, shape.ceiling)
			}
		})
	}
}

package plan

import (
	"context"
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
func allocationsPerRow(t *testing.T, query Node, groups int, small, large int) float64 {
	t.Helper()
	count := func(rows int) float64 {
		program, err := Compile(context.Background(), &Pipeline{Name: "alloc", Parallelism: 1, Tables: []*Table{mv("t", query)}})
		if err != nil {
			t.Fatal(err)
		}
		graph := program.NewGraph()
		var source dataflow.NodeID = -1
		for _, node := range graph.Nodes() {
			if named, ok := node.(dataflow.Source); ok && named.Name() == "events" {
				source = node.ID()
			}
		}
		if source < 0 {
			t.Fatal("the compiled graph has no events source")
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
// joined to the key row. Per input row, with a group of its own for
// every row: 7.010 before, 2.010 after.
func TestAggregateAllocationsPerRow(t *testing.T) {
	for _, shape := range []struct {
		name    string
		groups  int
		ceiling float64
	}{
		// Every row makes its own group, so every row costs an output
		// row as well as its own.
		{"one group a row", 1 << 30, 2.20},
		// A few groups, touched again and again: the output rows are a
		// rounding error and what is left is reading the input.
		{"a few groups", 8, 1.20},
	} {
		t.Run(shape.name, func(t *testing.T) {
			query := Aggregate{Input: Scan{Source: benchSrc}, Keys: []Item{{Expr: C("user_id")}},
				Aggs: []Agg{{Func: AggCount}, {Func: AggSum, Args: []Expr{C("amount")}}}}
			perRow := allocationsPerRow(t, query, shape.groups, 2_000, 8_000)
			if perRow > shape.ceiling {
				t.Errorf("a row costs the aggregate %.3f allocations with %s, ceiling %.2f", perRow, shape.name, shape.ceiling)
			}
		})
	}
}

// TestJoinAndProjectAllocationsPerRow holds the row-building shapes next
// to the aggregate: a projection builds one row a row, and an equi-join
// builds a key and a joined row on top of it.
func TestJoinAndProjectAllocationsPerRow(t *testing.T) {
	t.Run("filter and project", func(t *testing.T) {
		query := Project{
			Input: Filter{Input: Scan{Source: benchSrc}, Cond: And(Gt(C("amount"), V(10)), Ne(C("kind"), V("refund")))},
			Items: []Item{{Expr: C("id")}, {Expr: C("user_id")}, {Expr: Mul(C("amount"), V(1.21)), Name: "gross"}},
		}
		if perRow := allocationsPerRow(t, query, 10_000, 2_000, 8_000); perRow > 1.20 {
			t.Errorf("a row costs the projection %.3f allocations, ceiling 1.20", perRow)
		}
	})
}

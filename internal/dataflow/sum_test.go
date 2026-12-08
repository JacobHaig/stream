package dataflow

import (
	"math/rand/v2"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// TestSumResults: a join run over an input split in parts outputs, in
// sum, what one run over all of it outputs, and the summed result counts
// the rows of every part.
func TestSumResults(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	var ll, rl []row.Row
	left, right := randomRows(rng, 3000, 50, &ll), randomRows(rng, 3000, 50, &rl)

	g1, l1, r1, j1 := joinGraph()
	one, err := g1.Exec(t.Context(), map[NodeID]any{l1: left, r1: right})
	if err != nil {
		t.Fatal(err)
	}
	want := zset.Consolidate(one.Output(j1).(zset.Batch[row.Row]))

	g2, l2, r2, j2 := joinGraph()
	var sum *Result
	var outs zset.Batch[row.Row]
	for i := 0; i < len(left); i += 700 {
		k := min(i+700, len(left))
		run, err := g2.ExecGiven(t.Context(), map[NodeID]any{l2: left[i:k], r2: right[i:k]}, map[NodeID]any{})
		if err != nil {
			t.Fatal(err)
		}
		if b, ok := run.Output(j2).(zset.Batch[row.Row]); ok {
			outs = append(outs, b...)
		}
		sum = SumResults(sum, nil, run)
	}
	if got := zset.Consolidate(outs); !zset.Equal(got, want) {
		t.Fatalf("split runs output %d changes, want %d", len(got), len(want))
	}
	if sum.Rows(l2) != len(left) || sum.Stats(l2).RowsOut != len(left) || sum.Rows(j2) != sum.Stats(j2).RowsOut {
		t.Errorf("summed rows: left %d (stats %d), join %d (stats %d); want left %d",
			sum.Rows(l2), sum.Stats(l2).RowsOut, sum.Rows(j2), sum.Stats(j2).RowsOut, len(left))
	}
	if SumResults(nil, nil) != nil {
		t.Error("the sum of no runs is not nil")
	}
}

// TestSplitSafe: lookup joins and SCD type 2 tables are not split-safe,
// also inside a row node; inner joins and SCD type 1 tables are.
func TestSplitSafe(t *testing.T) {
	g, l, r, j := joinGraph()
	_, _, s1, s2 := cdcGraph()
	gc, _, _, _ := cdcGraph()
	lookup := NewLookupJoin(l, r, firstCol, firstCol, func(a, b row.Row) row.Row { return a })
	for _, c := range []struct {
		name string
		n    Node
		safe bool
	}{
		{"join", g.Node(j), true},
		{"lookup join", lookup, false},
		{"row lookup join", NewRowNode(lookup, nil, nil, ""), false},
		{"scd1", gc.Node(s1), true},
		{"scd2", gc.Node(s2), false},
	} {
		if got := SplitSafe(c.n); got != c.safe {
			t.Errorf("%s: SplitSafe = %v, want %v", c.name, got, c.safe)
		}
	}
}

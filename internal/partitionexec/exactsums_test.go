package partitionexec

import (
	"slices"
	"testing"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

func TestPartitionedSumAfterCorrection(t *testing.T) {
	source := &scripted{name: "balances", schema: schemaOf("team string, amount double"), changes: true}
	change := func(amount float64, weight int64) zset.Change[row.Row] {
		return zset.Change[row.Row]{Row: row.Make(row.String("west"), row.Float(amount)), Weight: weight}
	}
	source.batches = []plan.Batch{
		{Schema: source.schema, Rows: zset.Batch[row.Row]{change(1e16, 1), change(1.25, 1)}},
		{Schema: source.schema, Rows: zset.Batch[row.Row]{change(1e16, -1), change(0.5, 1)}},
	}
	mean := plan.Agg{Func: plan.AggAvg, Args: []plan.Expr{plan.C("amount")}, Name: "mean"}
	pipeline := &plan.Pipeline{Name: "accounts", Tables: []*plan.Table{
		view("totals", grouped(plan.Scan{Source: source}, "team", sum("amount"), mean)),
	}}
	plain := newSingle(t, pipeline)
	plain.step(t, batchesOf(0, source))
	expected := plain.step(t, batchesOf(1, source))["totals"].Rows
	var first zset.Batch[row.Row]
	for _, parts := range []int{1, 2, 4, 8} {
		executor := mustNew(t, pipeline, mustEven(t, 8, 1))
		if _, err := executor.Step(t.Context(), batchesOf(0, source)); err != nil {
			t.Fatal(err)
		}
		if err := executor.Assign(mustEven(t, 8, parts)); err != nil {
			t.Fatal(err)
		}
		result, err := executor.Step(t.Context(), batchesOf(1, source))
		if err != nil {
			t.Fatal(err)
		}
		rows := result.Deltas[0].Rows
		if first == nil {
			first = rows
		}
		if len(rows) != 2 || !zset.Equal(rows, expected) || !slices.Equal(rows, first) {
			t.Fatalf("%d partitions: unexpected delta %v, single graph %v", parts, rows, expected)
		}
		corrected := row.Make(row.String("west"), row.Float(1.75), row.Float(0.875))
		if zset.ToMap(rows)[corrected] != 1 {
			t.Fatalf("%d partitions: missing corrected sum and mean: %v", parts, rows)
		}
	}
}

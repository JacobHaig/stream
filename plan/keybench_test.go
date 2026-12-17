package plan

import (
	"context"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// BenchmarkKeyShapes runs one epoch of benchBatch rows through each
// operator that looks keys up, over keys its state has (known) and over
// keys it has not (new). The batches add nothing that a later iteration
// would have to carry: what one adds, the next takes out.
func BenchmarkKeyShapes(b *testing.B) {
	events, users := Scan{Source: benchSrc, Alias: "e"}, Scan{Source: benchDim, Alias: "u"}
	join := func(kind JoinKind) *Table {
		return mv("t", Join{Left: events, Right: users, Kind: kind, On: Eq(C("e.user_id"), C("u.id"))})
	}
	count := mv("t", Aggregate{Input: events, Keys: []Item{{Expr: C("user_id")}}, Aggs: []Agg{{Func: AggCount}}})
	feed := func(kind TableKind) *Table {
		return &Table{Name: "t", Kind: kind, Query: events, CDC: &CDC{Keys: []string{"user_id"}, Sequence: C("id")}}
	}
	for _, shape := range []struct {
		name  string
		table *Table
		keys  int
		fresh bool // a graph of its own for every iteration
	}{
		{"group/8 known", count, 8, false},
		{"group/10000 known", count, benchBatch, false},
		{"group/new", count, benchBatch, true},
		{"inner join/known", join(InnerJoin), benchBatch, false},
		{"inner join/new", join(InnerJoin), benchBatch, true},
		{"left join/known", join(LeftJoin), benchBatch, false},
		{"semi join/known", join(SemiJoin), benchBatch, false},
		{"scd1/known", feed(AutoCDC), benchBatch, false},
		{"scd1/new", feed(AutoCDC), benchBatch, true},
		{"scd2/known", feed(AutoCDCHistory), benchBatch, false},
		{"scd2/new", feed(AutoCDCHistory), benchBatch, true},
	} {
		b.Run(shape.name, func(b *testing.B) {
			program := compileT(b, pipe(shape.table))
			added := Batch{Schema: benchSrc.schema, Rows: make(zset.Batch[row.Row], benchBatch)}
			taken := Batch{Schema: benchSrc.schema, Rows: make(zset.Batch[row.Row], benchBatch)}
			dim := Batch{Schema: benchDim.schema}
			for index := range benchBatch {
				event := R(index, 1_000_000+index%shape.keys, 1.5, "kind", "note")
				added.Rows[index] = zset.Change[row.Row]{Row: event, Weight: 1}
				taken.Rows[index] = zset.Change[row.Row]{Row: event, Weight: -1}
				dim.Rows = append(dim.Rows, zset.Change[row.Row]{Row: R(1_000_000+index, "user", "NL"), Weight: 1})
			}
			var running *runner
			start := func() {
				running = newRunner(b, program)
				first := map[string]Batch{}
				if _, joins := running.sources["users"]; joins {
					first["users"] = dim
				}
				if !shape.fresh {
					first["events"] = added // so that the state has the keys
				}
				running.mustStep(first)
			}
			start()
			b.ReportAllocs()
			for turn := 0; b.Loop(); turn++ {
				b.StopTimer()
				if shape.fresh {
					start()
				}
				batch := added
				if shape.table.CDC == nil && !shape.fresh && turn%2 == 1 {
					batch = taken
				}
				for _, node := range running.g.Nodes() {
					running.g.Snapshotted(node.ID())
				}
				b.StartTimer()
				if _, err := running.g.Exec(context.Background(), map[dataflow.NodeID]any{running.sources["events"]: batch}); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*benchBatch), "ns/row")
		})
	}
}

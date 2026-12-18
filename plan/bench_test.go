package plan

import (
	"context"
	"fmt"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The benchmarks run one table on one core (Parallelism 1) over batches of
// benchBatch rows and report rows/s of input.

const benchBatch = 10_000

var benchSrc = &memSource{name: "events", schema: schema("id int, user_id int, amount double, kind string, note string")}
var benchDim = &memSource{name: "users", schema: schema("id int, name string, country string")}

func benchBatches(n int) []Batch {
	kinds := []string{"click", "view", "buy", "refund"}
	var out []Batch
	id := 0
	for range n {
		b := Batch{Schema: benchSrc.schema, Rows: make(zset.Batch[row.Row], benchBatch)}
		for i := range b.Rows {
			id++
			b.Rows[i] = zset.Change[row.Row]{Row: R(id, id%10_000, float64(id%1000)/4, kinds[id%4], "some note text"), Weight: 1}
		}
		out = append(out, b)
	}
	return out
}

func runBench(b *testing.B, q Node, setup func(r *runner)) {
	prog, err := Compile(context.Background(), &Pipeline{Name: "bench", Parallelism: 1, Tables: []*Table{mv("t", q)}})
	if err != nil {
		b.Fatal(err)
	}
	batches := benchBatches(16)
	g := prog.NewGraph()
	var src dataflow.NodeID = -1
	for _, n := range g.Nodes() {
		if s, ok := n.(dataflow.Source); ok && s.Name() == "events" {
			src = n.ID()
		}
	}
	if setup != nil {
		r := &runner{t: b, g: g, sources: map[string]dataflow.NodeID{}, tables: map[string]dataflow.NodeID{}}
		for _, n := range g.Nodes() {
			if s, ok := n.(dataflow.Source); ok {
				r.sources[s.Name()] = n.ID()
			}
		}
		setup(r)
	}
	b.ResetTimer()
	rows := 0
	for i := 0; b.Loop(); i++ {
		in := batches[i%len(batches)]
		if _, err := g.Exec(context.Background(), map[dataflow.NodeID]any{src: in}); err != nil {
			b.Fatal(err)
		}
		rows += len(in.Rows)
	}
	b.ReportMetric(float64(rows)/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkFilterProject(b *testing.B) {
	q := Project{
		Input: Filter{Input: Scan{Source: benchSrc}, Cond: And(Gt(C("amount"), V(10)), Ne(C("kind"), V("refund")))},
		Items: []Item{{Expr: C("id")}, {Expr: C("user_id")}, {Expr: Mul(C("amount"), V(1.21)), Name: "gross"}},
	}
	runBench(b, q, nil)
}

func BenchmarkGroupByCountSum(b *testing.B) {
	q := Aggregate{Input: Scan{Source: benchSrc}, Keys: []Item{{Expr: C("user_id")}},
		Aggs: []Agg{{Func: AggCount}, {Func: AggSum, Args: []Expr{C("amount")}}}}
	runBench(b, q, nil)
}

func BenchmarkEquiJoin(b *testing.B) {
	q := Project{
		Input: Join{Left: Scan{Source: benchSrc, Alias: "e"}, Right: Scan{Source: benchDim, Alias: "u"},
			Kind: InnerJoin, On: Eq(C("e.user_id"), C("u.id"))},
		Items: []Item{{Expr: C("e.id")}, {Expr: C("e.amount")}, {Expr: C("u.country")}},
	}
	runBench(b, q, func(r *runner) {
		dim := Batch{Schema: benchDim.schema}
		for i := range 10_000 {
			dim.Rows = append(dim.Rows, zset.Change[row.Row]{Row: R(i, fmt.Sprint("user", i), "NL"), Weight: 1})
		}
		if _, err := r.g.Exec(context.Background(), map[dataflow.NodeID]any{r.sources["users"]: dim}); err != nil {
			b.Fatal(err)
		}
	})
}

// BenchmarkChainedSteps runs chains of editor steps as the compiler plans
// them (merged) and as they are written (written), one node per operator.
func BenchmarkChainedSteps(b *testing.B) {
	source := Scan{Source: benchSrc}
	withGross := Project{Input: source, Items: []Item{{Star: true}, {Expr: Mul(C("amount"), V(1.21)), Name: "gross"}}}
	chains := []struct {
		name  string
		query Node
	}{
		{"filters", Filter{Input: Filter{Input: Filter{Input: source, Cond: Gt(C("amount"), V(10))},
			Cond: Ne(C("kind"), V("refund"))}, Cond: IsNotNull(C("note"))}},
		{"projections", Project{Input: withGross, Items: []Item{{Star: true}, {Expr: Sub(C("gross"), C("amount")), Name: "tax"}}}},
		{"where_over_column", Filter{Input: withGross, Cond: Eq(C("kind"), V("buy"))}},
	}
	for _, chain := range chains {
		b.Run(chain.name+"/merged", func(b *testing.B) {
			b.ReportAllocs()
			runBench(b, chain.query, nil)
		})
		b.Run(chain.name+"/written", func(b *testing.B) {
			b.ReportAllocs()
			withoutMerging(func() { runBench(b, chain.query, nil) })
		})
	}
}

package bind_test

import (
	"strconv"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// BenchmarkOperators runs the actual SQL rewrites, including projections and
// joins. The 1% append touches every partition of a retractable input.
// Use -benchtime=1x for the matrix. Setup rebuilds state before each update.
func BenchmarkOperators(b *testing.B) {
	for _, query := range []struct{ name, sql string }{
		{"RowNumber", "SELECT *,row_number() OVER (PARTITION BY k ORDER BY v) AS rn FROM t QUALIFY rn <= 5"},
		{"Rank", "SELECT *,rank() OVER (PARTITION BY k ORDER BY v) AS rn FROM t QUALIFY rn <= 5"},
		{"DenseRank", "SELECT *,dense_rank() OVER (PARTITION BY k ORDER BY v) AS rn FROM t QUALIFY rn <= 5"},
		{"LagLead", "SELECT *,lag(v) OVER (PARTITION BY k ORDER BY ts) AS prev,lead(v) OVER (PARTITION BY k ORDER BY ts) AS following_value FROM t"},
		{"Sliding", "SELECT window.start,window.end,k,count(*) AS n FROM t GROUP BY window(ts,'10 minutes','5 minutes'),k"},
		{"Scalar", "SELECT k,v,(SELECT max(v) FROM s) AS biggest FROM t"},
		{"Correlated", "SELECT k,v,(SELECT max(s.v) FROM s WHERE s.k=t.k) AS biggest FROM t"},
		{"OrIn", "SELECT k,v FROM t WHERE v%2=0 OR k IN (SELECT k FROM s)"},
		{"OrExists", "SELECT k,v FROM t WHERE v%2=0 OR EXISTS (SELECT 1 FROM s WHERE s.k=t.k)"},
		{"HavingIn", "SELECT k,count(*) AS n FROM t GROUP BY k HAVING k IN (SELECT k FROM s)"},
		{"HavingExists", "SELECT k,count(*) AS n FROM t GROUP BY k HAVING EXISTS (SELECT 1 FROM s WHERE s.k=t.k)"},
		{"Construct", "SELECT array(k,v) AS arr,map('key',k,'val',v) AS dict,named_struct('key',k,'val',v) AS rec FROM t"},
		{"ElementAt", "SELECT element_at(array(k,v),-1) AS last_value FROM t"},
		{"Explode", "SELECT k,item FROM t LATERAL VIEW explode(array(k,v)) parts AS item"},
	} {
		b.Run(query.name, func(b *testing.B) {
			left := row.MustSchema(row.Column{ID: 1, Name: "k", Kind: row.KindInt}, row.Column{ID: 2, Name: "v", Kind: row.KindInt}, row.Column{ID: 3, Name: "ts", Kind: row.KindTimestamp})
			right := row.MustSchema(row.Column{ID: 1, Name: "k", Kind: row.KindInt}, row.Column{ID: 2, Name: "v", Kind: row.KindInt})
			file, err := parser.ParseFile("bench.sql", "CREATE MATERIALIZED VIEW result AS "+query.sql)
			if err != nil {
				b.Fatal(err)
			}
			tables, err := bind.Files(&bind.Config{Views: map[string]plan.Node{
				"t": plan.Scan{Source: portSource{"t", left, true}},
				"s": plan.Scan{Source: portSource{"s", right, true}},
			}}, file)
			if err != nil {
				b.Fatal(err)
			}
			program, err := plan.Compile(b.Context(), &plan.Pipeline{Name: "bench", Parallelism: 1, Tables: tables})
			if err != nil {
				b.Fatal(err)
			}
			for _, size := range []int{10000, 100000, 1000000, 0} {
				name := strconv.Itoa(size)
				if size == 0 {
					name = "Update1pct"
				}
				b.Run(name, func(b *testing.B) {
					switch query.name {
					case "Scalar", "Correlated", "OrIn", "OrExists":
						defer sampleHeap(b)()
					}
					count := size
					if count == 0 {
						count = 1010000
					}
					rows := make(zset.Batch[row.Row], count)
					for index := range rows {
						rows[index] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(index%1000)), row.Int(int64(index/2000)), row.TimestampMicros(int64(index)*1000)), Weight: 1}
					}
					lookup := make(zset.Batch[row.Row], 500)
					for index := range lookup {
						lookup[index] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(index*2)), row.Int(int64(index))), Weight: 1}
					}
					b.ReportAllocs()
					for b.Loop() {
						b.StopTimer()
						graph := program.NewGraph()
						inputs := map[dataflow.NodeID]any{}
						update := map[dataflow.NodeID]any{}
						for _, node := range graph.Nodes() {
							source, ok := node.(dataflow.Source)
							if !ok {
								continue
							}
							if source.Name() == "t" {
								inputs[node.ID()] = plan.Batch{Schema: left, Rows: rows[:min(count, 1000000)]}
								update[node.ID()] = plan.Batch{Schema: left, Rows: rows[min(count, 1000000):]}
							} else {
								inputs[node.ID()] = plan.Batch{Schema: right, Rows: lookup}
								update[node.ID()] = plan.Batch{Schema: right}
							}
						}
						if size == 0 {
							if _, err := graph.Exec(b.Context(), inputs); err != nil {
								b.Fatal(err)
							}
							inputs = update
						}
						b.StartTimer()
						if _, err := graph.Exec(b.Context(), inputs); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

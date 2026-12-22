package bind_test

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

func TestSingleMembershipFilter(t *testing.T) {
	schema := row.MustSchema(row.Column{ID: 1, Name: "k", Kind: row.KindInt}, row.Column{ID: 2, Name: "v", Kind: row.KindInt, Nullable: true})
	for _, predicate := range []string{
		"v>0 OR k IN (SELECT k FROM s)",
		"EXISTS (SELECT 1 FROM s WHERE s.k=t.k) OR v>0",
	} {
		file, err := parser.ParseFile("filter.sql", "CREATE MATERIALIZED VIEW result AS SELECT k FROM t WHERE "+predicate)
		if err != nil {
			t.Fatal(err)
		}
		tables, err := bind.Files(&bind.Config{Views: map[string]plan.Node{
			"t": plan.Scan{Source: portSource{"t", schema, true}},
			"s": plan.Scan{Source: portSource{"s", schema, true}},
		}}, file)
		if err != nil {
			t.Fatal(err)
		}
		shape := plan.Format(tables[0].Query)
		if strings.Contains(shape, "union") || strings.Count(shape, "join ") != 1 || !strings.Contains(shape, "or keep left if") {
			t.Fatal(shape)
		}
		program, err := plan.Compile(t.Context(), &plan.Pipeline{Name: "filter", Tables: tables})
		if err != nil {
			t.Fatal(err)
		}
		run := newPortRun(t, program)
		key := row.Make(row.Int(1))
		lookup := func(weight int64) plan.Batch {
			return plan.Batch{Schema: schema, Rows: zset.Batch[row.Row]{{Row: key, Weight: weight}}}
		}
		run.step(map[string]plan.Batch{"t": {Schema: schema, Rows: zset.Batch[row.Row]{
			{Row: row.Make(row.Int(1), row.Int(2)), Weight: 3},
			{Row: key, Weight: 4},
		}}, "s": lookup(2)})
		if got := run.tables["result"][key]; got != 7 {
			t.Fatalf("%s: got %d copies with both tests true or NULL and true, want 7", predicate, got)
		}
		run.step(map[string]plan.Batch{"t": {Schema: schema}, "s": lookup(-2)})
		if got := run.tables["result"][key]; got != 3 {
			t.Fatalf("%s: got %d copies after the last match left, want 3", predicate, got)
		}
	}
}

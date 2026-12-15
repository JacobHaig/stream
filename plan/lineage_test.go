package plan

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// lineageOf compiles one pipeline and returns the lineage of its tables by
// name.
func lineageOf(test testing.TB, pipeline *Pipeline) map[string]*lineage.Table {
	test.Helper()
	program, err := Compile(context.Background(), pipeline)
	if err != nil {
		test.Fatalf("Compile: %v", err)
	}
	out := map[string]*lineage.Table{}
	for _, info := range program.Tables() {
		if info.Lineage == nil {
			test.Fatalf("table %s has no lineage", info.Name)
		}
		out[info.Name] = info.Lineage
	}
	return out
}

// edgeText writes one column's edges as sorted "derivation ref.column"
// lines, which is what the tests compare.
func edgeText(table *lineage.Table, column string) []string {
	found := table.Column(column)
	if found == nil {
		return []string{"no such column " + column}
	}
	var out []string
	for _, edge := range found.Edges {
		out = append(out, fmt.Sprintf("%s %s.%s", edge.Derivation, edge.From, edge.Column))
	}
	slices.Sort(out)
	return out
}

func wantEdges(test testing.TB, table *lineage.Table, column string, want ...string) {
	test.Helper()
	got := edgeText(table, column)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		test.Errorf("%s.%s edges:\n got %v\nwant %v", table.Name, column, got, want)
	}
}

// selectPipeline is SELECT a AS x, b + c AS y FROM t WHERE d > 0 over one
// source, as issue #4 section 5 writes it.
func selectPipeline() *Pipeline {
	src := &memSource{name: "events", schema: schema("a int, b int, c int, d int")}
	query := Project{
		Input: Filter{Input: Scan{Source: src}, Cond: Binary{Op: OpGt, L: Col{Name: "d"}, R: Lit{Value: row.Int(0)}}},
		Items: []Item{
			{Expr: Col{Name: "a"}, Name: "x"},
			{Expr: Binary{Op: OpAdd, L: Col{Name: "b"}, R: Col{Name: "c"}}, Name: "y"},
		},
	}
	return &Pipeline{Name: "sales", Tables: []*Table{{Name: "out", Kind: StreamingTable, Query: query}}}
}

func TestLineageProjectFilter(t *testing.T) {
	tables := lineageOf(t, selectPipeline())
	out := tables["out"]
	wantEdges(t, out, "x", "identity source:events.a", "filter source:events.d")
	wantEdges(t, out, "y",
		"transform source:events.b", "transform source:events.c", "filter source:events.d")
	for _, column := range out.Columns {
		if !column.Accounted() {
			t.Errorf("column %s is not accounted for", column.Name)
		}
	}
	if got := refNames(out.Inputs); !slices.Equal(got, []string{"source:events"}) {
		t.Errorf("inputs %v", got)
	}
}

func refNames(refs []lineage.Ref) []string {
	out := make([]string, len(refs))
	for index, ref := range refs {
		out[index] = ref.String()
	}
	return out
}

func TestLineageAggregate(t *testing.T) {
	src := &memSource{name: "events", schema: schema("k string, amount int")}
	query := Aggregate{
		Input: Scan{Source: src},
		Keys:  []Item{{Expr: Col{Name: "k"}}},
		Aggs:  []Agg{{Func: AggSum, Args: []Expr{Col{Name: "amount"}}, Name: "total"}, {Func: AggCount, Name: "rows"}},
	}
	tables := lineageOf(t, &Pipeline{Name: "sales",
		Tables: []*Table{{Name: "totals", Kind: MaterializedView, Query: query}}})
	totals := tables["totals"]
	wantEdges(t, totals, "k", "identity source:events.k", "group_by source:events.k")
	wantEdges(t, totals, "total", "aggregation source:events.amount", "group_by source:events.k")
	// count(*) reads no column: it is generated, and still accounted for.
	wantEdges(t, totals, "rows", "group_by source:events.k")
	if got := totals.Column("rows").Origin; got != lineage.Generated {
		t.Errorf("count(*) origin %q, want generated", got)
	}
	if !totals.Column("rows").Accounted() {
		t.Error("count(*) is not accounted for")
	}
}

func TestLineageJoin(t *testing.T) {
	left := &memSource{name: "orders", schema: schema("order_id int, amount int")}
	right := &memSource{name: "customers", schema: schema("order_id int, name string")}
	query := Project{
		Input: Join{Left: Scan{Source: left, Alias: "o"}, Right: Scan{Source: right, Alias: "c"},
			Kind: InnerJoin, Lookup: true,
			On: Binary{Op: OpEq, L: Col{Table: "o", Name: "order_id"}, R: Col{Table: "c", Name: "order_id"}}},
		Items: []Item{{Expr: Col{Table: "o", Name: "amount"}}, {Expr: Col{Table: "c", Name: "name"}}},
	}
	tables := lineageOf(t, &Pipeline{Name: "sales",
		Tables: []*Table{{Name: "enriched", Kind: StreamingTable, Query: query}}})
	enriched := tables["enriched"]
	// The output column traces to its own source column, and both join
	// keys are indirect.
	wantEdges(t, enriched, "amount", "identity source:orders.amount",
		"join source:orders.order_id", "join source:customers.order_id")
	wantEdges(t, enriched, "name", "identity source:customers.name",
		"join source:orders.order_id", "join source:customers.order_id")
}

func TestLineageAutoCDCHistory(t *testing.T) {
	src := &memSource{name: "changes", schema: schema("id int, value string, seq int, op string")}
	for _, kind := range []TableKind{AutoCDC, AutoCDCHistory} {
		table := &Table{Name: "people", Kind: kind, Query: Scan{Source: src},
			CDC: &CDC{Keys: []string{"id"}, Sequence: Col{Name: "seq"},
				DeleteWhen: Binary{Op: OpEq, L: Col{Name: "op"}, R: Lit{Value: row.String("delete")}},
				Columns:    []string{"id", "value"}}}
		people := lineageOf(t, &Pipeline{Name: "sales", Tables: []*Table{table}})["people"]
		// Every stored column traces to its change column; the key, the
		// sequence and the delete rule are indirect on all of them.
		indirect := []string{"group_by source:changes.id", "sort source:changes.seq",
			"conditional source:changes.op"}
		wantEdges(t, people, "id", append([]string{"identity source:changes.id"}, indirect...)...)
		wantEdges(t, people, "value", append([]string{"identity source:changes.value"}, indirect...)...)
		if kind != AutoCDCHistory {
			continue
		}
		for _, name := range []string{StartAtColumn, EndAtColumn} {
			wantEdges(t, people, name, append([]string{"identity source:changes.seq"}, indirect...)...)
			if got := people.Column(name).Origin; got != lineage.Generated {
				t.Errorf("%s origin %q, want generated", name, got)
			}
		}
	}
}

func TestLineageUnionAndDistinct(t *testing.T) {
	left := &memSource{name: "west", schema: schema("id int, amount int")}
	right := &memSource{name: "east", schema: schema("id int, amount int")}
	query := Distinct{Input: Union{Inputs: []Node{Scan{Source: left}, Scan{Source: right}}}}
	tables := lineageOf(t, &Pipeline{Name: "sales",
		Tables: []*Table{{Name: "all", Kind: StreamingTable, Query: query}}})
	all := tables["all"]
	wantEdges(t, all, "id", "identity source:west.id", "identity source:east.id")
	wantEdges(t, all, "amount", "identity source:west.amount", "identity source:east.amount")
}

func TestLineageUnionByName(t *testing.T) {
	left := &memSource{name: "west", schema: schema("id int, amount int")}
	right := &memSource{name: "east", schema: schema("amount int, id int")}
	query := Union{ByName: true, Inputs: []Node{Scan{Source: left}, Scan{Source: right}}}
	tables := lineageOf(t, &Pipeline{Name: "sales",
		Tables: []*Table{{Name: "all", Kind: StreamingTable, Query: query}}})
	all := tables["all"]
	// Matched by name, not by position.
	wantEdges(t, all, "id", "identity source:west.id", "identity source:east.id")
	wantEdges(t, all, "amount", "identity source:west.amount", "identity source:east.amount")
}

func TestLineageLiveStar(t *testing.T) {
	src := &memSource{name: "drops", schema: schema("id int")}
	query := Project{Input: Scan{Source: src}, Items: []Item{{Star: true}}}
	all := lineageOf(t, &Pipeline{Name: "sales",
		Tables: []*Table{{Name: "raw", Kind: StreamingTable, Query: query}}})["raw"]
	star := all.Column(lineage.LiveColumn)
	if star == nil {
		t.Fatal("a live star has no stand-in column")
	}
	if star.Origin != lineage.Live {
		t.Errorf("star origin %q, want live", star.Origin)
	}
	wantEdges(t, all, lineage.LiveColumn, "identity source:drops.*")
}

func TestLineageExpectationIsIndirect(t *testing.T) {
	src := &memSource{name: "events", schema: schema("id int, amount int")}
	table := &Table{Name: "clean", Kind: StreamingTable, Query: Scan{Source: src},
		Expectations: []Expectation{{Name: "positive", Policy: Drop,
			Cond: Binary{Op: OpGt, L: Col{Name: "amount"}, R: Lit{Value: row.Int(0)}}}}}
	clean := lineageOf(t, &Pipeline{Name: "sales", Tables: []*Table{table}})["clean"]
	wantEdges(t, clean, "id", "identity source:events.id", "conditional source:events.amount")
}

func TestLineageConstantAndUDF(t *testing.T) {
	src := &memSource{name: "events", schema: schema("id int, amount int")}
	double, err := NewFunc("double", func(value int64) int64 { return value * 2 })
	if err != nil {
		t.Fatal(err)
	}
	query := Project{Input: Scan{Source: src}, Items: []Item{
		{Expr: Lit{Value: row.String("eu")}, Name: "region"},
		{Expr: UDF{Fn: double, Args: []Expr{Col{Name: "amount"}}}, Name: "doubled"},
	}}
	table := lineageOf(t, &Pipeline{Name: "sales",
		Tables: []*Table{{Name: "out", Kind: StreamingTable, Query: query}}})["out"]
	if got := table.Column("region").Origin; got != lineage.Constant {
		t.Errorf("region origin %q, want constant", got)
	}
	// The engine cannot see inside a Go function, so every column its
	// arguments read counts as a dependency.
	wantEdges(t, table, "doubled", "transform source:events.amount")
}

func TestLineageCrossTable(t *testing.T) {
	src := &memSource{name: "events", schema: schema("id int, amount int")}
	staged := &Table{Name: "staged", Kind: StreamingTable, Query: Scan{Source: src}}
	totals := &Table{Name: "totals", Kind: MaterializedView, Query: Aggregate{
		Input: Scan{Table: "staged"}, Keys: []Item{{Expr: Col{Name: "id"}}},
		Aggs: []Agg{{Func: AggSum, Args: []Expr{Col{Name: "amount"}}, Name: "total"}}}}
	tables := lineageOf(t, &Pipeline{Name: "sales", Tables: []*Table{staged, totals}})
	// One hop: totals names the table it reads, not the source below it.
	wantEdges(t, tables["totals"], "total",
		"aggregation table:sales.staged.amount", "group_by table:sales.staged.id")

	// The graph walks the hops.
	graph := &lineage.Graph{}
	for _, table := range tables {
		graph.Add(*table)
	}
	sources := graph.Sources(lineage.TableRef("sales", "totals"), "total")
	var got []string
	for _, step := range sources {
		got = append(got, step.String())
	}
	slices.Sort(got)
	want := []string{"source:events.amount", "source:events.id"}
	if !slices.Equal(got, want) {
		t.Errorf("sources of totals.total: got %v, want %v", got, want)
	}

	// Impact analysis runs the other way.
	impact := graph.Impact(lineage.SourceRef("events"), "amount")
	var names []string
	for _, column := range impact {
		names = append(names, column.String())
	}
	if !slices.Equal(names, []string{"table:sales.staged.amount", "table:sales.totals.total"}) {
		t.Errorf("impact of events.amount: %v", names)
	}
}

// TestLineageIsDeterministic proves invariant 10: the same definition gives
// the same lineage, whatever order anything ran in.
func TestLineageIsDeterministic(t *testing.T) {
	first := lineageText(t, selectPipeline())
	for range 5 {
		if got := lineageText(t, selectPipeline()); got != first {
			t.Fatalf("lineage changed between compiles:\n%s\n---\n%s", first, got)
		}
	}
}

func lineageText(test testing.TB, pipeline *Pipeline) string {
	test.Helper()
	tables := lineageOf(test, pipeline)
	names := make([]string, 0, len(tables))
	for name := range tables {
		names = append(names, name)
	}
	slices.Sort(names)
	var out strings.Builder
	for _, name := range names {
		for _, column := range tables[name].Columns {
			fmt.Fprintf(&out, "%s.%s %s\n", name, column.Name, strings.Join(edgeText(tables[name], column.Name), "; "))
		}
	}
	return out.String()
}

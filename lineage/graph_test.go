package lineage

import (
	"encoding/json"
	"slices"
	"testing"
)

// twoHops is raw -> clean -> report, with one source behind raw, built by
// hand so the graph is tested on its own, not through a compiler.
func twoHops() *Graph {
	graph := &Graph{}
	graph.Add(Table{Schema: "bronze", Name: "raw", Columns: []Column{
		{Name: "amount", Edges: []Edge{{From: SourceRef("drops"), Column: "amount", Derivation: Identity}}},
		{Name: "region", Edges: []Edge{{From: SourceRef("drops"), Column: "region", Derivation: Identity}}},
		{Name: "tag", Origin: Constant},
	}})
	graph.Add(Table{Schema: "bronze", Name: "clean", Columns: []Column{
		{Name: "amount", Edges: []Edge{
			{From: TableRef("bronze", "raw"), Column: "amount", Derivation: Transform, Expression: "amount * 2"},
			{From: TableRef("bronze", "raw"), Column: "region", Derivation: Filter, Expression: "region = 'eu'"},
		}},
	}})
	graph.Add(Table{Schema: "gold", Name: "report", Columns: []Column{
		{Name: "total", Edges: []Edge{
			{From: SourceRef("clean_feed"), Column: "amount", Derivation: Aggregation},
		}},
	}})
	graph.Link("clean_feed", TableRef("bronze", "clean"))
	return graph
}

// A column traces through every hop, and across a pipeline boundary: the
// source "clean_feed" of the gold pipeline is the bronze table it reads.
func TestTraceCrossesPipelines(t *testing.T) {
	graph := twoHops()
	var got []string
	for _, step := range graph.Trace(TableRef("gold", "report"), "total") {
		got = append(got, step.Ref.String()+"."+step.Column+" "+step.Derivation.String())
	}
	want := []string{
		"table:bronze.clean.amount aggregation",
		"table:bronze.raw.amount transform",
		"table:bronze.raw.region filter",
		"source:drops.amount identity",
		"source:drops.region identity",
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("trace =\n %v\nwant\n %v", got, want)
	}
}

// Sources gives the ends of the chains, each with the derivation of the
// whole chain. amount reaches the source through an aggregation over a
// transform, which is an aggregation; region only ever chose rows, so it
// stays a filter however many direct hops it passes through.
func TestSourcesCarryTheChainsDerivation(t *testing.T) {
	graph := twoHops()
	got := map[string]string{}
	for _, step := range graph.Sources(TableRef("gold", "report"), "total") {
		if !step.Terminal {
			t.Errorf("%s is not terminal", step.Column)
		}
		got[step.Ref.String()+"."+step.Column] = step.Derivation.String()
	}
	want := map[string]string{"source:drops.amount": "aggregation", "source:drops.region": "filter"}
	for name, derivation := range want {
		if got[name] != derivation {
			t.Errorf("%s = %q, want %q", name, got[name], derivation)
		}
	}
	if len(got) != len(want) {
		t.Errorf("sources = %v, want %v", got, want)
	}
}

// Impact is the question to ask before changing a column: everything that
// depends on it, through every hop and across pipelines.
func TestImpactFollowsEveryHop(t *testing.T) {
	graph := twoHops()
	var got []string
	for _, column := range graph.Impact(SourceRef("drops"), "amount") {
		got = append(got, column.Ref.String()+"."+column.Column)
	}
	want := []string{"table:bronze.clean.amount", "table:bronze.raw.amount", "table:gold.report.total"}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("impact = %v, want %v", got, want)
	}
	// A column nothing reads has no impact, and an unknown one does not
	// panic.
	if got := graph.Impact(TableRef("bronze", "raw"), "tag"); len(got) != 0 {
		t.Errorf("tag impact = %v, want none", got)
	}
	if got := graph.Impact(TableRef("bronze", "raw"), "nope"); len(got) != 0 {
		t.Errorf("unknown column impact = %v, want none", got)
	}
}

// A chain's derivation is the one that says where the column entered the
// computation, and indirect always beats direct.
func TestCombine(t *testing.T) {
	for _, testCase := range []struct {
		outer, inner, want Derivation
	}{
		{Identity, Identity, Identity},
		{Identity, Transform, Transform},
		{Transform, Identity, Transform},
		{Aggregation, Transform, Aggregation},
		{Aggregation, Filter, Filter}, // it only ever chose rows
		{GroupBy, Identity, GroupBy},  // a copy of a grouping key
		{GroupBy, Filter, Filter},     // filtered below, grouped above
		{0, Identity, Identity},       // nothing above it yet
		{Aggregation, 0, Aggregation}, // nothing below it
	} {
		if got := Combine(testCase.outer, testCase.inner); got != testCase.want {
			t.Errorf("Combine(%v, %v) = %v, want %v", testCase.outer, testCase.inner, got, testCase.want)
		}
	}
}

// A derivation is written as its name, never as a number: a snapshot read
// years later must not depend on the order the constants were declared in.
func TestDerivationRoundTripsAsText(t *testing.T) {
	for derivation := Identity; derivation <= Conditional; derivation++ {
		data, err := json.Marshal(derivation)
		if err != nil {
			t.Fatal(err)
		}
		if data[0] != '"' {
			t.Errorf("%v marshalled as %s, want a name", derivation, data)
		}
		var back Derivation
		if err := json.Unmarshal(data, &back); err != nil {
			t.Fatal(err)
		}
		if back != derivation {
			t.Errorf("%s round-tripped to %v", data, back)
		}
	}
	var unknown Derivation
	if err := json.Unmarshal([]byte(`"nonsense"`), &unknown); err == nil {
		t.Error("an unknown derivation was accepted")
	}
}

// Edges are sorted and deduplicated, which is what makes two derivations
// of the same definition byte-identical.
func TestSortEdgesIsStableAndDeduplicates(t *testing.T) {
	edges := []Edge{
		{From: TableRef("s", "b"), Column: "x", Derivation: Identity},
		{From: SourceRef("a"), Column: "y", Derivation: Filter},
		{From: TableRef("s", "b"), Column: "x", Derivation: Identity},
		{From: TableRef("s", "b"), Column: "a", Derivation: Identity},
	}
	first := SortEdges(slices.Clone(edges))
	if len(first) != 3 {
		t.Fatalf("got %d edges, want 3 after deduplication: %v", len(first), first)
	}
	slices.Reverse(edges)
	if second := SortEdges(edges); !slices.Equal(first, second) {
		t.Errorf("a different input order gave\n %v\nand\n %v", first, second)
	}
}

// A reference without a schema names a table whatever pipeline it is in,
// which is what lets a caller ask for "raw" without knowing the pipeline.
func TestTableWithoutASchema(t *testing.T) {
	graph := twoHops()
	found := graph.Table(TableRef("", "clean"))
	if found == nil || found.Schema != "bronze" {
		t.Fatalf("Table(clean) = %+v, want the bronze one", found)
	}
	if graph.Table(TableRef("", "missing")) != nil {
		t.Error("an unknown table was found")
	}
}

package plan

import (
	"context"
	"testing"
)

// TestExplainColumns checks that every operator of a compiled pipeline
// carries the typed columns behind its Schema text. A front end that
// offers "the columns that reach this step" reads Columns; it must never
// have to parse Schema.
func TestExplainColumns(t *testing.T) {
	ordersScan := Scan{Source: orders, Alias: "o"}
	customersScan := Scan{Source: customers, Alias: "c"}

	// A medallion shape: bronze filters the source, silver joins it with
	// customers and adds a column, gold aggregates by country.
	bronze := mv("bronze", Filter{Input: ordersScan, Cond: Gt(C("amount"), V(0))})
	silver := mv("silver", Project{
		Input: Join{Left: Scan{Table: "bronze", Alias: "b"}, Right: customersScan, Kind: InnerJoin,
			On: Eq(C("b.customer_id"), C("c.id"))},
		Items: []Item{{Star: true, Replace: []Item{{Expr: Mul(C("b.amount"), V(2)), Name: "doubled"}}}},
	})
	gold := mv("gold", Aggregate{
		Input: Distinct{Input: Scan{Table: "silver"}},
		Keys:  []Item{{Expr: C("country")}},
		Aggs:  []Agg{{Func: AggSum, Args: []Expr{C("doubled")}, Name: "total"}},
	})

	prog, err := Compile(context.Background(), pipe(bronze, silver, gold))
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	seen := map[string]bool{}
	for _, info := range prog.Tables() {
		walkExplain(info.Explain, func(node *Explain) {
			seen[node.Op] = true
			if node.Columns == nil {
				t.Errorf("table %s: operator %s has no Columns", info.Name, node.Op)
				return
			}
			if got := schemaText(node.Columns); got != node.Schema {
				t.Errorf("table %s: operator %s: Columns is %q, Schema is %q", info.Name, node.Op, got, node.Schema)
			}
		})
	}
	// The walk is worth nothing if the pipeline did not exercise the
	// operators the editor's palette builds.
	for _, want := range []string{"scan", "filter", "project", "aggregate", "join", "distinct", "table"} {
		if !seen[want] {
			t.Errorf("the compiled pipeline has no %s operator; the test checks nothing about it", want)
		}
	}
}

func walkExplain(node *Explain, visit func(*Explain)) {
	if node == nil {
		return
	}
	visit(node)
	for _, child := range node.Children {
		walkExplain(child, visit)
	}
}

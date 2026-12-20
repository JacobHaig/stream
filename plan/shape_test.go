package plan

import (
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
)

// TestSplitQuery: what decides the rows stays the same when only the output
// list grows, and changes with a filter, a grouping key or a DISTINCT.
func TestSplitQuery(t *testing.T) {
	orders := Scan{Table: "orders"}
	column := func(name string) Item { return Item{Expr: Col{Name: name}} }
	named := func(expr Expr, name string) Item { return Item{Expr: expr, Name: name} }
	twice := Binary{Op: OpMul, L: Col{Name: "amount"}, R: Lit{Value: row.Int(2)}}
	positive := Binary{Op: OpGt, L: Col{Name: "amount"}, R: Lit{Value: row.Int(0)}}
	sum := Agg{Func: AggSum, Args: []Expr{Col{Name: "amount"}}, Name: "total"}
	count := Agg{Func: AggCount, Name: "lines"}
	region := Item{Expr: Col{Name: "region"}}
	for _, test := range []struct {
		name          string
		before, after Node
		keepsRows     bool
	}{
		{"a column added", Project{Input: orders, Items: []Item{column("id")}}, Project{Input: orders, Items: []Item{column("id"), named(twice, "twice")}}, true},
		{"a star and a column", orders, Project{Input: orders, Items: []Item{{Star: true}, named(twice, "twice")}}, true},
		{"a column dropped", Project{Input: orders, Items: []Item{column("id"), column("amount")}}, Project{Input: orders, Items: []Item{column("id")}}, false},
		{"a column changed", Project{Input: orders, Items: []Item{named(Col{Name: "amount"}, "value")}}, Project{Input: orders, Items: []Item{named(twice, "value")}}, false},
		{"a filter added", Project{Input: orders, Items: []Item{column("id")}}, Project{Input: Filter{Input: orders, Cond: positive}, Items: []Item{column("id")}}, false},
		{"a filter over a grown list", Filter{Input: Project{Input: orders, Items: []Item{column("amount")}}, Cond: positive},
			Filter{Input: Project{Input: orders, Items: []Item{column("amount"), named(twice, "twice")}}, Cond: positive}, true},
		{"an aggregate added", Aggregate{Input: orders, Keys: []Item{region}, Aggs: []Agg{sum}}, Aggregate{Input: orders, Keys: []Item{region}, Aggs: []Agg{sum, count}}, true},
		{"a grouping key added", Aggregate{Input: orders, Keys: []Item{region}, Aggs: []Agg{sum}}, Aggregate{Input: orders, Keys: []Item{region, column("id")}, Aggs: []Agg{sum}}, false},
		{"a distinct over a grown list", Distinct{Input: Project{Input: orders, Items: []Item{column("id")}}}, Distinct{Input: Project{Input: orders, Items: []Item{column("id"), column("amount")}}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			shape := func(query Node) *Shape {
				rows, columns := splitQuery(query)
				result := &Shape{Rows: digest(rows)}
				for _, text := range columns {
					result.Columns = append(result.Columns, digest(text))
				}
				slices.Sort(result.Columns)
				return result
			}
			if got := shape(test.after).KeepsRows(shape(test.before)); got != test.keepsRows {
				t.Errorf("keeps rows %v, want %v", got, test.keepsRows)
			}
			if !shape(test.before).KeepsRows(shape(test.before)) {
				t.Error("a query does not keep its own rows")
			}
		})
	}
}

// TestShapeOnlyChecks: a change of checks alone keeps rows and is told
// apart; no shape keeps the rows of a missing one.
func TestShapeOnlyChecks(t *testing.T) {
	before := &Shape{Rows: "r", Columns: []string{"a", "b"}, Checks: "x", Sources: "s"}
	checks := &Shape{Rows: "r", Columns: []string{"a", "b"}, Checks: "y", Sources: "s"}
	grown := &Shape{Rows: "r", Columns: []string{"a", "b", "c"}, Checks: "y", Sources: "s"}
	source := &Shape{Rows: "r", Columns: []string{"a", "b"}, Checks: "x", Sources: "other"}
	if !checks.OnlyChecks(before) || grown.OnlyChecks(before) || before.OnlyChecks(before) {
		t.Error("OnlyChecks is wrong")
	}
	if !grown.KeepsRows(before) || source.KeepsRows(before) || before.KeepsRows(nil) || (*Shape)(nil).KeepsRows(before) {
		t.Error("KeepsRows is wrong")
	}
}

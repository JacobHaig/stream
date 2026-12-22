package plan

import (
	"slices"
	"testing"
)

func TestStateOf(t *testing.T) {
	orders, customers := Scan{Table: "orders"}, Scan{Table: "customers"}
	key := Col{Name: "region"}
	cases := []struct {
		name  string
		table *Table
		want  []State
	}{
		{"filter and project keep nothing", &Table{Kind: StreamingTable,
			Query: Project{Input: Filter{Input: orders, Cond: Col{Name: "ok"}}, Items: []Item{{Star: true}}}}, nil},
		{"running sums grow with groups", &Table{Kind: MaterializedView,
			Query: Aggregate{Input: orders, Keys: []Item{{Expr: key}}, Aggs: []Agg{{Func: AggSum, Args: []Expr{Col{Name: "amount"}}}}}},
			[]State{{Operator: "aggregate", Detail: "GROUP BY region", Keeps: "one running value per aggregate in each group"}}},
		{"min and distinct keep every value", &Table{Kind: MaterializedView,
			Query: Aggregate{Input: orders, Aggs: []Agg{{Func: AggMin, Args: []Expr{Col{Name: "amount"}}, Name: "low"}, {Func: AggCount, Distinct: true, Args: []Expr{Col{Name: "user"}}}}}},
			[]State{{Operator: "aggregate", Detail: "one group", Keeps: "every value of low, count(DISTINCT user) in each group", GrowsWithInput: true}}},
		{"a join keeps both inputs", &Table{Kind: MaterializedView,
			Query: Distinct{Input: Join{Left: orders, Right: Filter{Input: customers}, Kind: LeftJoin}}},
			[]State{
				{Operator: "distinct", Detail: "SELECT DISTINCT over a subquery", Keeps: "every distinct row of its input", GrowsWithInput: true},
				{Operator: "join", Detail: "orders LEFT JOIN customers", Keeps: "every row of both inputs", GrowsWithInput: true},
			}},
		{"a lookup join keeps its right side", &Table{Kind: StreamingTable,
			Query: Join{Left: orders, Right: customers, Kind: InnerJoin, Lookup: true}},
			[]State{{Operator: "lookup join", Detail: "orders INNER JOIN customers", Keeps: "the current rows of customers"}}},
		{"auto cdc keeps each key", &Table{Kind: AutoCDCHistory, CDC: &CDC{Keys: []string{"id"}}, Query: orders},
			[]State{{Operator: "auto cdc", Detail: "KEYS (id) (SCD type 2)", Keeps: "every event of each key, one for each version the table holds"}}},
	}
	for _, test := range cases {
		if got := StateOf(test.table); !slices.Equal(got, test.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", test.name, got, test.want)
		}
	}
}

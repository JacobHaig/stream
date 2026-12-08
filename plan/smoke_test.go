package plan

import (
	"slices"
	"testing"
)

func TestFilterProjectAggregate(t *testing.T) {
	src := &memSource{name: "orders", schema: schema("id int, cust string, amount double")}
	scan := Scan{Source: src}
	p := pipe(
		mv("big", Project{Input: Filter{Input: scan, Cond: Gt(C("amount"), V(10))},
			Items: []Item{{Expr: C("id")}, {Expr: Mul(C("amount"), V(2)), Name: "double"}}}),
		mv("by_cust", Aggregate{Input: scan, Keys: []Item{{Expr: C("cust")}},
			Aggs: []Agg{{Func: AggCount}, {Func: AggSum, Args: []Expr{C("amount")}, Name: "total"}}}),
	)
	prog := compileT(t, p)
	for _, ti := range prog.Tables() {
		t.Logf("%s %s\n%s", ti.Name, ti.Schema, explainText(ti.Explain, ""))
	}
	r := newRunner(t, prog)
	s := src.schema
	r.mustStep(map[string]Batch{"orders": ins(s, R(1, "a", 5.0), R(2, "a", 20.0), R(3, "b", 30.0))})
	if got, want := r.rows("big"), []string{"(2, 40.0)", "(3, 60.0)"}; !slices.Equal(got, want) {
		t.Errorf("big = %v, want %v", got, want)
	}
	r.mustStep(map[string]Batch{"orders": del(s, R(2, "a", 20.0))})
	if got, want := r.rows("by_cust"), []string{"(a, 1, 5.0)", "(b, 1, 30.0)"}; !slices.Equal(got, want) {
		t.Errorf("by_cust = %v, want %v", got, want)
	}
}

func explainText(e *Explain, indent string) string {
	s := indent + e.Op + " [" + e.Detail + "] (" + e.Schema + ")"
	for _, c := range e.Children {
		s += "\n" + explainText(c, indent+"  ")
	}
	return s
}

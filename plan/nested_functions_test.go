package plan

import (
	"testing"

	"github.com/uhstray-io/stream/row"
)

func TestCollectionAccess(t *testing.T) {
	list := Fn("from_json", V("[1,null,3]"), V("ARRAY<INT>"))
	dict := Fn("from_json", V(`{"x":2,"y":null}`), V("MAP<STRING,INT>"))
	missing := Fn("from_json", null(), V("ARRAY<INT>"))
	for _, test := range []struct {
		expr Expr
		want row.Value
	}{
		{Fn("size", list), row.Int(3)}, {Fn("size", dict), row.Int(2)}, {Fn("size", missing), row.Null()},
		{Fn("element_at", list, V(1)), row.Int(1)}, {Fn("element_at", list, V(-1)), row.Int(3)},
		{Fn("element_at", list, V(-3)), row.Int(1)}, {Fn("element_at", list, V(4)), row.Null()},
		{Fn("element_at", list, V(-4)), row.Null()}, {Fn("element_at", list, null()), row.Null()},
		{Fn("element_at", missing, V(0)), row.Null()}, {Fn("element_at", dict, V("x")), row.Int(2)},
		{Fn("element_at", dict, V("missing")), row.Null()},
	} {
		checkNestedValue(t, test.expr, test.want)
	}
	checkNestedError(t, Fn("element_at", list, C("z")))
	for _, expr := range []Expr{Fn("size", V(1)), Fn("element_at", list, V("x")), Fn("element_at", dict, V(1))} {
		if _, err := bindExpr(expr, relOf(exprSchema, "e")); err == nil {
			t.Errorf("accepted %s", expr)
		}
	}
}

func checkNestedValue(t *testing.T, expr Expr, want row.Value) {
	t.Helper()
	bound, err := bindExpr(expr, relOf(exprSchema, "e"))
	if err != nil {
		t.Fatal(err)
	}
	if got := bound.eval(exprRow()); got != want {
		t.Errorf("%s = %v, want %v", expr, got, want)
	}
}

func checkNestedError(t *testing.T, expr Expr) {
	t.Helper()
	bound, err := bindExpr(expr, relOf(exprSchema, "e"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := evalRaised(bound, exprRow()); err == nil {
		t.Errorf("%s did not raise an error", expr)
	}
}

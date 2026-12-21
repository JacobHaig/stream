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

func TestNestedConstructors(t *testing.T) {
	list := Fn("array", C("i"), null(), C("f"))
	dict := Fn("map", C("s"), list, V("other"), null())
	record := Fn("named_struct", V("x"), dict, V("empty"), null())
	checkNestedValue(t, Fn("size", Fn("array")), row.Int(0))
	checkNestedValue(t, Fn("size", Fn("map")), row.Int(0))
	checkNestedValue(t, Fn("element_at", list, V(1)), row.Float(7))
	checkNestedValue(t, Fn("element_at", Fn("element_at", Field{Struct: record, Name: "x"}, V("Hello")), V(-1)), row.Float(2.5))
	checkNestedValue(t, Fn("to_json", record), row.String(`{"x":{"Hello":[7,null,2.5],"other":null},"empty":null}`))
	checkNestedValue(t, Fn("size", Fn("coalesce", null(), list)), row.Int(3))
	checkNestedError(t, Fn("map", null(), V(1)))
	checkNestedError(t, Fn("map", C("s"), V(1), V("Hello"), V(2)))
	for _, expr := range []Expr{Fn("array", V(1), V("x")), Fn("map", V(1), V(2)), Fn("map", V("x")), Fn("named_struct", C("s"), V(1)), Fn("named_struct", V("x"), V(1), V("x"), V(2)), Fn("named_struct", V("x"))} {
		if _, err := bindExpr(expr, relOf(exprSchema, "e")); err == nil {
			t.Errorf("accepted %s", expr)
		}
	}
}

func TestNestedCasts(t *testing.T) {
	original := Cast{X: V(`[{"old":{"a":"42","b":null}},null]`), To: row.KindArray, Nested: "array<struct<old:map<string,string>>>"}
	changed := Cast{X: original, To: row.KindArray, Nested: "array<struct<new:map<string,int>>>"}
	checkNestedValue(t, Cast{X: changed, To: row.KindString}, row.String(`[{"new":{"a":42,"b":null}},null]`))
	checkNestedValue(t, Cast{X: V("oops"), To: row.KindArray, Nested: "array<int>"}, row.Null())
	checkNestedValue(t, Cast{X: null(), To: row.KindArray, Nested: "array<int>"}, row.Null())
	if original.String() != `CAST('[{"old":{"a":"42","b":null}},null]' AS ARRAY<STRUCT<old: MAP<STRING, STRING>>>)` {
		t.Errorf("incomplete target %s", original)
	}
	for _, expr := range []Expr{Cast{X: original, To: row.KindArray, Nested: "array<int>"}, Cast{X: original, To: row.KindBool}, Cast{X: V(1), To: row.KindMap, Nested: "map<string,int>"}} {
		if _, err := bindExpr(expr, relOf(exprSchema, "e")); err == nil {
			t.Errorf("accepted %s", expr)
		}
	}
}

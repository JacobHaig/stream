package plan

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"

	"github.com/uhstray-io/stream/row"
)

var exprSchema = schema("i int, j int, z int, f double, s string, n int, b bool, t timestamp, d date, js string, sp string")

var exprTime = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

func exprRow() row.Row {
	return R(7, 2, 0, 2.5, "Hello", nil, true, exprTime, row.DateOf(exprTime), `{"a":{"b":[1,2]},"c":"x"}`, "  x ")
}

func date(y int, m time.Month, d int) row.Value {
	return row.DateOf(time.Date(y, m, d, 0, 0, 0, 0, time.UTC))
}

func null() Expr { return Lit{} }

// TestExpressions checks every expression form and built-in function
// against values worked out by hand from SQL semantics (three-valued logic,
// NULL propagation) and the documented non-ANSI rules (division by zero and
// failed casts give NULL).
func TestExpressions(t *testing.T) {
	nullEq := Eq(C("n"), V(1))
	cases := []struct {
		e    Expr
		want any
	}{
		// Arithmetic.
		{Add(C("i"), C("j")), 9},
		{Sub(C("i"), C("j")), 5},
		{Mul(C("i"), C("j")), 14},
		{Div(C("i"), C("j")), 3.5},
		{Binary{Op: OpMod, L: C("i"), R: C("j")}, 1},
		{Unary{Op: OpNeg, X: C("i")}, -7},
		{Div(C("i"), C("z")), nil},
		{Binary{Op: OpMod, L: C("i"), R: C("z")}, nil},
		{Mul(C("f"), C("j")), 5.0},
		{Add(C("i"), C("n")), nil},
		{Add(C("i"), C("f")), 9.5},
		{Binary{Op: OpConcat, L: C("s"), R: V("!")}, "Hello!"},
		// Comparisons.
		{Gt(C("i"), C("j")), true},
		{Eq(C("i"), V(7.0)), true},
		{Eq(C("s"), V("Hello")), true},
		{Eq(C("n"), C("n")), nil},
		{Ne(C("i"), C("j")), true},
		{Lt(C("s"), V("World")), true},
		{Le(C("d"), C("t")), true},
		{Ge(C("d"), V("2026-03-04")), true},
		// Three-valued logic.
		{And(C("b"), nullEq), nil},
		{Or(C("b"), nullEq), true},
		{And(Not(C("b")), nullEq), false},
		{Or(Not(C("b")), nullEq), nil},
		{Not(nullEq), nil},
		{IsNull(C("n")), true},
		{IsNotNull(C("i")), true},
		{IsNull(nullEq), true},
		// IN, BETWEEN, LIKE.
		{In{X: C("i"), List: []Expr{V(1), V(7)}}, true},
		{In{X: C("i"), List: []Expr{V(1), null()}}, nil},
		{In{X: C("i"), List: []Expr{V(7), null()}}, true},
		{In{X: C("n"), List: []Expr{V(1)}}, nil},
		{In{X: C("i"), List: []Expr{V(1), V(2)}, Not: true}, true},
		{In{X: C("i"), List: []Expr{V(7.0)}}, true},
		{In{X: C("i"), List: []Expr{C("j"), Add(C("j"), V(5))}}, true},
		{Between{X: C("i"), Lo: V(1), Hi: V(7)}, true},
		{Between{X: C("i"), Lo: V(1), Hi: V(7), Not: true}, false},
		{Between{X: C("n"), Lo: V(1), Hi: V(7)}, nil},
		{Like{X: C("s"), Pattern: V("He%")}, true},
		{Like{X: C("s"), Pattern: V("h%")}, false},
		{Like{X: C("s"), Pattern: V("h%"), Fold: true}, true},
		{Like{X: C("s"), Pattern: V("H_llo")}, true},
		{Like{X: C("s"), Pattern: V("H_lo")}, false},
		{Like{X: C("s"), Pattern: V("%l%"), Not: true}, false},
		{Like{X: V("a%"), Pattern: V(`a\%`)}, true},
		{Like{X: V("ab"), Pattern: V(`a\%`)}, false},
		{Like{X: C("s"), Pattern: Fn("concat", V("He"), V("%"))}, true},
		{Like{X: C("n"), Pattern: V("%")}, nil},
		// CASE.
		{Case{Whens: []When{{Cond: Gt(C("i"), V(10)), Then: V("a")}, {Cond: Gt(C("i"), V(5)), Then: V("b")}}, Else: V("c")}, "b"},
		{Case{Operand: C("i"), Whens: []When{{Cond: V(1), Then: V("one")}, {Cond: V(7), Then: V("seven")}}}, "seven"},
		{Case{Whens: []When{{Cond: V(false), Then: V(1)}}}, nil},
		{Case{Whens: []When{{Cond: nullEq, Then: V(1)}}, Else: V(2.5)}, 2.5},
		{Case{Whens: []When{{Cond: C("b"), Then: V(1)}}, Else: V(2.5)}, 1.0},
		// CAST.
		{Cast{X: V("12"), To: row.KindInt}, 12},
		{Cast{X: V("x"), To: row.KindInt}, nil},
		{Cast{X: C("f"), To: row.KindInt}, 2},
		{Cast{X: C("i"), To: row.KindString}, "7"},
		{Cast{X: C("i"), To: row.KindFloat}, 7.0},
		{Cast{X: V("2026-03-04"), To: row.KindDate}, date(2026, 3, 4)},
		{Cast{X: C("t"), To: row.KindDate}, date(2026, 3, 4)},
		{Cast{X: C("d"), To: row.KindTimestamp}, time.Date(2026, 3, 4, 0, 0, 0, 0, time.UTC)},
		{Cast{X: V("yes"), To: row.KindBool}, true},
		{Cast{X: C("b"), To: row.KindInt}, 1},
		// Functions.
		{Fn("abs", V(-3)), 3},
		{Fn("abs", V(-1.5)), 1.5},
		{Fn("coalesce", C("n"), C("j")), 2},
		{Fn("coalesce", C("n"), null()), nil},
		{Fn("nvl", C("n"), V(5)), 5},
		{Fn("ifnull", C("i"), V(5)), 7},
		{Fn("concat", V("a"), C("s")), "aHello"},
		{Fn("concat", V("a"), C("n")), nil},
		{Fn("concat_ws", V("-"), V("a"), null(), V("b")), "a-b"},
		{Fn("date_add", C("d"), V(1)), date(2026, 3, 5)},
		{Fn("date_sub", C("d"), V(4)), date(2026, 2, 28)},
		{Fn("datediff", V("2026-03-10"), C("d")), 6},
		{Fn("year", C("d")), 2026},
		{Fn("month", C("t")), 3},
		{Fn("day", C("d")), 4},
		{Fn("dayofmonth", C("d")), 4},
		{Fn("hour", C("t")), 5},
		{Fn("minute", C("t")), 6},
		{Fn("second", C("t")), 7},
		{Fn("date_part", V("year"), C("t")), 2026},
		{Fn("date_trunc", V("month"), C("t")), time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)},
		{Fn("get_json_object", C("js"), V("$.a.b[1]")), "2"},
		{Fn("get_json_object", C("js"), V("$.c")), "x"},
		{Fn("get_json_object", C("js"), V("$.nope")), nil},
		{Fn("greatest", V(1), C("i"), V(3)), 7},
		{Fn("least", V(1.5), C("i")), 1.5},
		{Fn("if", C("b"), V("y"), V("n")), "y"},
		{Fn("iff", nullEq, V("y"), V("n")), "n"},
		{Fn("length", C("s")), 5},
		{Fn("len", V("héllo")), 5},
		{Fn("lower", C("s")), "hello"},
		{Fn("ucase", C("s")), "HELLO"},
		{Fn("ltrim", C("sp")), "x "},
		{Fn("rtrim", C("sp")), "  x"},
		{Fn("trim", C("sp")), "x"},
		{Fn("nullif", C("i"), V(7)), nil},
		{Fn("nullif", C("i"), V(8)), 7},
		{Fn("replace", C("s"), V("l"), V("L")), "HeLLo"},
		{Fn("round", V(2.567), V(2)), 2.57},
		{Fn("round", V(2.5)), 3.0},
		{Fn("substring", C("s"), V(2), V(3)), "ell"},
		{Fn("substr", C("s"), V(-3)), "llo"},
		{Fn("to_date", V("2026-03-04")), date(2026, 3, 4)},
		{Fn("to_timestamp", V("2026-03-04 05:06:07")), exprTime},
		{IsNotNull(Fn("current_date")), true},
		{IsNotNull(Fn("now")), true},
	}
	r := relOf(exprSchema, "e")
	x := exprRow()
	for _, c := range cases {
		b, err := bindExpr(c.e, r)
		if err != nil {
			t.Errorf("%s: %v", c.e, err)
			continue
		}
		want := mustValue(c.want)
		got := b.eval(x)
		if got != want {
			t.Errorf("%s = %v (%s), want %v (%s)", c.e, got, got.Kind(), want, want.Kind())
		}
		if !got.IsNull() && got.Kind() != b.kind {
			t.Errorf("%s: value kind %s, bound kind %s", c.e, got.Kind(), b.kind)
		}
	}
}

func mustValue(x any) row.Value {
	switch v := x.(type) {
	case time.Time:
		return row.Timestamp(v)
	}
	v, err := ValueOf(x)
	if err != nil {
		panic(err)
	}
	return v
}

// TestConstantFolding: an expression over constants is evaluated once when
// it is bound.
func TestConstantFolding(t *testing.T) {
	r := relOf(exprSchema, "")
	for _, e := range []Expr{
		Add(V(1), Mul(V(2), V(3))),
		Fn("upper", V("x")),
		And(V(true), Or(V(false), V(true))),
		Case{Whens: []When{{Cond: Gt(V(2), V(1)), Then: V("a")}}},
	} {
		b, err := bindExpr(e, r)
		if err != nil {
			t.Fatal(err)
		}
		if !b.konst {
			t.Errorf("%s was not folded", e)
		}
	}
	for _, e := range []Expr{Add(C("i"), V(1)), Fn("current_timestamp")} {
		b, _ := bindExpr(e, r)
		if b.konst {
			t.Errorf("%s was folded", e)
		}
	}
}

// A UDF is called with Go values and NULL handling per NullSafe.
func TestUDF(t *testing.T) {
	f, err := NewFunc("twice", func(x int64) int64 { return 2 * x })
	if err != nil {
		t.Fatal(err)
	}
	r := relOf(exprSchema, "")
	x := exprRow()
	b, err := bindExpr(UDF{Fn: f, Args: []Expr{C("i")}}, r)
	if err != nil {
		t.Fatal(err)
	}
	if got := b.eval(x); got != row.Int(14) {
		t.Errorf("twice(i) = %v", got)
	}
	b, _ = bindExpr(UDF{Fn: f, Args: []Expr{C("n")}}, r)
	if got := b.eval(x); !got.IsNull() {
		t.Errorf("twice(NULL) = %v, want NULL", got)
	}
	if _, err := bindExpr(UDF{Fn: f, Args: []Expr{C("s")}}, r); err == nil {
		t.Error("twice(string) bound")
	}
}

// TestIntegerOverflowIsAnError: BIGINT arithmetic that leaves the range of
// an int64 stops the run with ErrOverflow and names the expression. It never
// wraps around, and the largest results that fit are still exact.
func TestIntegerOverflowIsAnError(t *testing.T) {
	const top, bottom = math.MaxInt64, math.MinInt64
	relation := relOf(exprSchema, "e")
	given := exprRow()
	for _, testCase := range []struct {
		expr Expr
		want any // nil: out of range
	}{
		{Add(V(int64(top)), V(1)), nil},
		{Add(V(int64(top)), V(0)), int64(top)},
		{Add(V(int64(bottom)), V(-1)), nil},
		{Sub(V(int64(bottom)), V(1)), nil},
		{Sub(V(-1), V(int64(top))), int64(bottom)},
		{Sub(V(0), V(int64(bottom))), nil},
		{Mul(V(int64(top)), V(2)), nil},
		{Mul(V(int64(bottom)), V(-1)), nil},
		{Mul(V(-1), V(int64(bottom))), nil},
		{Mul(V(int64(1)<<31), V(int64(1)<<31)), int64(1) << 62},
		{Mul(V(int64(1)<<31), V(int64(1)<<32)), nil},
		{Mul(V(int64(1)<<32), V(int64(1)<<32)), nil},
		{Unary{Op: OpNeg, X: V(int64(bottom))}, nil},
		{Unary{Op: OpNeg, X: V(int64(top))}, -int64(top)},
		{Fn("abs", V(int64(bottom))), nil},
		{Fn("round", V(int64(top)), V(-1)), nil},
		{Fn("round", V(int64(top)), V(-19)), nil},
		{Fn("round", V(int64(4_999_999_999_999_999_999)), V(-19)), int64(0)},
		{Fn("round", V(int64(top)), V(-20)), int64(0)},
		{Fn("round", V(int64(-15)), V(-1)), int64(-20)},
		{Binary{Op: OpMod, L: V(int64(bottom)), R: V(-1)}, int64(0)},
		{Mul(V(int64(top)), C("j")), nil},
	} {
		bound, err := bindExpr(testCase.expr, relation)
		if err != nil {
			t.Errorf("%s: %v", testCase.expr, err)
			continue
		}
		got, err := evalRaised(bound, given)
		if testCase.want == nil {
			if !errors.Is(err, dataflow.ErrOverflow) || !strings.Contains(err.Error(), str(testCase.expr)) {
				t.Errorf("%s = %v, %v; want an overflow error that names it", testCase.expr, got, err)
			}
			if bound.konst {
				t.Errorf("%s was folded, so it fails when it is bound, not when it runs", testCase.expr)
			}
			continue
		}
		if want := mustValue(testCase.want); err != nil || got != want {
			t.Errorf("%s = %v, %v; want %v", testCase.expr, got, err, want)
		}
	}
}

// evalRaised evaluates bound for given, and returns the error it raised.
func evalRaised(bound bexpr, given row.Row) (value row.Value, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			cause, ok := dataflow.Raised(recovered)
			if !ok {
				panic(recovered)
			}
			err = cause
		}
	}()
	return bound.eval(given), nil
}

// TestIntegerOverflowFailsTheRun: an overflow in a projection fails the
// epoch with ErrOverflow, wrapped with the expression.
func TestIntegerOverflowFailsTheRun(t *testing.T) {
	source := schema("id int, amount int")
	program := compileT(t, pipe(mv("doubled", Project{
		Input: Scan{Source: &memSource{name: "src", schema: source}},
		Items: []Item{{Expr: C("id")}, {Expr: Add(C("amount"), C("amount")), Name: "twice"}},
	})))
	runner := newRunner(t, program)
	runner.mustStep(map[string]Batch{"src": ins(source, R(1, 4))})
	err := runner.step(map[string]Batch{"src": ins(source, R(2, int64(math.MaxInt64)))})
	if !errors.Is(err, dataflow.ErrOverflow) || !strings.Contains(err.Error(), "amount + amount") {
		t.Fatalf("error = %v, want an overflow that names amount + amount", err)
	}
}

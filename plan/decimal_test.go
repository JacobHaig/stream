package plan

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// dec returns a decimal constant of DECIMAL(precision, scale).
func dec(t *testing.T, text string, precision, scale int) Lit {
	t.Helper()
	value, err := row.ParseDecimal(text, precision, scale)
	if err != nil {
		t.Fatal(err)
	}
	return Lit{Value: value}
}

// TestDecimalExpressions: each expression gives the exact value and the
// Spark result type, and every value has the type's scale.
func TestDecimalExpressions(t *testing.T) {
	relation := relOf(schema("price decimal(10;2), quantity int, rate double, nothing decimal(5;1)"), "e")
	price, _ := row.ParseDecimal("19.99", 10, 2)
	given := row.Make(price, row.Int(3), row.Float(0.5))
	for _, testCase := range []struct {
		expr     Expr
		want     string // the value as text, "NULL" for NULL
		wantType string
	}{
		{C("price"), "19.99", "DECIMAL(10,2)"},
		{dec(t, "1.5", 2, 1), "1.5", "DECIMAL(2,1)"},
		{Add(C("price"), dec(t, "0.005", 4, 3)), "19.995", "DECIMAL(12,3)"},
		{Sub(C("price"), C("quantity")), "16.99", "DECIMAL(22,2)"},
		{Mul(C("price"), C("quantity")), "59.97", "DECIMAL(30,2)"},
		{Mul(C("price"), C("price")), "399.6001", "DECIMAL(21,4)"},
		{Div(C("price"), C("quantity")), "6.6633333333333333333333", "DECIMAL(30,22)"},
		{Div(C("price"), dec(t, "0", 1, 0)), "NULL", "DECIMAL(14,6)"},
		{Binary{Op: OpMod, L: C("price"), R: C("quantity")}, "1.99", "DECIMAL(10,2)"},
		{Binary{Op: OpMod, L: Unary{Op: OpNeg, X: C("price")}, R: C("quantity")}, "-1.99", "DECIMAL(10,2)"},
		{Mul(C("price"), C("rate")), "9.995", "DOUBLE"},
		{Unary{Op: OpNeg, X: C("price")}, "-19.99", "DECIMAL(10,2)"},
		{Fn("abs", Unary{Op: OpNeg, X: C("price")}), "19.99", "DECIMAL(10,2)"},
		{Fn("round", C("price"), V(1)), "20.0", "DECIMAL(10,1)"},
		{Fn("round", C("price"), V(0)), "20", "DECIMAL(9,0)"},
		{Fn("round", C("price"), V(-1)), "20", "DECIMAL(9,0)"},
		{Fn("round", C("price"), V(5)), "19.99", "DECIMAL(11,2)"},
		{Cast{X: C("price"), To: row.KindInt}, "19", "BIGINT"},
		{Cast{X: C("price"), To: row.KindFloat}, "19.99", "DOUBLE"},
		{Cast{X: C("price"), To: row.KindString}, "19.99", "STRING"},
		{Cast{X: C("price"), To: row.KindDecimal, Precision: 4, Scale: 1}, "20.0", "DECIMAL(4,1)"},
		{Cast{X: V("12.345"), To: row.KindDecimal, Precision: 5, Scale: 2}, "12.35", "DECIMAL(5,2)"},
		{Cast{X: V("-12.345"), To: row.KindDecimal, Precision: 5, Scale: 2}, "-12.35", "DECIMAL(5,2)"},
		{Cast{X: V("twelve"), To: row.KindDecimal, Precision: 5, Scale: 2}, "NULL", "DECIMAL(5,2)"},
		{Cast{X: V(0.1), To: row.KindDecimal, Precision: 5, Scale: 2}, "0.10", "DECIMAL(5,2)"},
		{Cast{X: V(math.NaN()), To: row.KindDecimal, Precision: 5, Scale: 2}, "NULL", "DECIMAL(5,2)"},
		{Cast{X: C("quantity"), To: row.KindDecimal, Precision: 5, Scale: 2}, "3.00", "DECIMAL(5,2)"},
		{Fn("coalesce", C("nothing"), C("price")), "19.99", "DECIMAL(10,2)"},
		{Fn("coalesce", C("nothing"), C("quantity")), "3.0", "DECIMAL(20,1)"},
		{Fn("greatest", C("price"), C("quantity")), "19.99", "DECIMAL(21,2)"},
		{Fn("if", Gt(C("price"), V(20)), C("price"), C("rate")), "0.5", "DOUBLE"},
		{Case{Whens: []When{{Cond: Gt(C("price"), V(10)), Then: dec(t, "1", 1, 0)}}, Else: C("price")}, "1.00", "DECIMAL(10,2)"},
		{Gt(C("price"), C("quantity")), "true", "BOOLEAN"},
		{Eq(C("price"), dec(t, "19.990", 5, 3)), "true", "BOOLEAN"},
		{Lt(C("price"), V(19.99)), "false", "BOOLEAN"},
		{In{X: C("price"), List: []Expr{V(1), dec(t, "19.9900", 6, 4)}}, "true", "BOOLEAN"},
		{In{X: dec(t, "0.5", 1, 1), List: []Expr{V(0.5)}}, "true", "BOOLEAN"},
		{In{X: dec(t, "3.0", 2, 1), List: []Expr{C("quantity"), V(7)}}, "true", "BOOLEAN"},
	} {
		bound, err := bindExpr(testCase.expr, relation)
		if err != nil {
			t.Errorf("%s: %v", testCase.expr, err)
			continue
		}
		got, err := evalRaised(bound, given)
		if err != nil {
			t.Errorf("%s: %v", testCase.expr, err)
			continue
		}
		if got.String() != testCase.want {
			t.Errorf("%s = %s, want %s", testCase.expr, got, testCase.want)
		}
		if typ := bound.typ().String(); typ != testCase.wantType {
			t.Errorf("%s has type %s, want %s", testCase.expr, typ, testCase.wantType)
		}
		if got.Kind() == row.KindDecimal {
			if _, _, scale := got.Decimal(); scale != bound.decimal.scale {
				t.Errorf("%s = %s at scale %d, but its type is %s", testCase.expr, got, scale, bound.typ())
			}
		}
	}
}

// TestDecimalTypeRules: the result types of Spark, including the cut to 38
// digits that keeps at least six of the scale.
func TestDecimalTypeRules(t *testing.T) {
	for _, testCase := range []struct {
		op          Op
		left, right decimalType
		want        string
	}{
		{OpAdd, decimalType{10, 2}, decimalType{5, 3}, "DECIMAL(12,3)"},
		{OpAdd, decimalType{38, 10}, decimalType{38, 10}, "DECIMAL(38,9)"},
		{OpMul, decimalType{38, 10}, decimalType{38, 10}, "DECIMAL(38,6)"},
		{OpMul, decimalType{10, 2}, decimalType{10, 2}, "DECIMAL(21,4)"},
		{OpDiv, decimalType{10, 2}, decimalType{10, 2}, "DECIMAL(23,13)"},
		{OpDiv, decimalType{38, 2}, decimalType{38, 2}, "DECIMAL(38,6)"},
		{OpMod, decimalType{10, 2}, decimalType{5, 3}, "DECIMAL(5,3)"},
		{OpMul, decimalType{20, 0}, decimalType{20, 0}, "DECIMAL(38,0)"},
	} {
		if got := arithDecimalType(testCase.op, testCase.left, testCase.right).String(); got != testCase.want {
			t.Errorf("%s %s %s = %s, want %s", testCase.left, testCase.op, testCase.right, got, testCase.want)
		}
	}
	if got := sumType(decimalType{10, 2}).String(); got != "DECIMAL(20,2)" {
		t.Errorf("sum type = %s", got)
	}
	if got := sumType(decimalType{35, 2}).String(); got != "DECIMAL(38,2)" {
		t.Errorf("sum type = %s", got)
	}
	if got := avgType(decimalType{10, 2}).String(); got != "DECIMAL(14,6)" {
		t.Errorf("avg type = %s", got)
	}
}

// TestDecimalOverflowIsAnError: a decimal that does not fit its type stops
// the run, and names the expression.
func TestDecimalOverflowIsAnError(t *testing.T) {
	relation := relOf(schema("big decimal(38;0), small decimal(3;2)"), "e")
	top, _ := row.ParseDecimal(strings.Repeat("9", 38), 38, 0)
	small, _ := row.ParseDecimal("9.99", 3, 2)
	given := row.Make(top, small)
	for _, expr := range []Expr{
		Add(C("big"), V(1)),
		Mul(C("big"), V(10)),
		Unary{Op: OpNeg, X: Sub(Unary{Op: OpNeg, X: C("big")}, V(1))},
		Cast{X: C("small"), To: row.KindDecimal, Precision: 2, Scale: 2},
		Cast{X: V(1e300), To: row.KindDecimal, Precision: 38, Scale: 0},
		Cast{X: C("big"), To: row.KindInt},
		Cast{X: V("1e40"), To: row.KindDecimal, Precision: 38, Scale: 0},
		Fn("round", C("big"), V(-1)),
	} {
		bound, err := bindExpr(expr, relation)
		if err != nil {
			t.Errorf("%s: %v", expr, err)
			continue
		}
		got, err := evalRaised(bound, given)
		if !errors.Is(err, dataflow.ErrOverflow) {
			t.Errorf("%s = %v, %v; want an overflow", expr, got, err)
		}
	}
	if _, err := bindExpr(Cast{X: V(1), To: row.KindDecimal, Precision: 39}, relation); err == nil {
		t.Error("DECIMAL(39, 0) bound")
	}
}

// TestDecimalSumOverflowFails: a SUM of decimals that does not fit its type
// fails the run and names the aggregate and the total.
func TestDecimalSumOverflowFails(t *testing.T) {
	source := schema("id int, amount decimal(38;0)")
	program := compileT(t, pipe(mv("totals", Aggregate{
		Input: Scan{Source: &memSource{name: "src", schema: source, retracting: true}},
		Aggs:  []Agg{{Func: AggSum, Args: []Expr{C("amount")}, Name: "total"}},
	})))
	runner := newRunner(t, program)
	top, _ := row.ParseDecimal(strings.Repeat("9", 38), 38, 0)
	runner.mustStep(map[string]Batch{"src": ins(source, row.Make(row.Int(1), top))})
	err := runner.step(map[string]Batch{"src": ins(source, row.Make(row.Int(2), top))})
	if !errors.Is(err, dataflow.ErrOverflow) || !strings.Contains(err.Error(), "sum(amount)") || !strings.Contains(err.Error(), "1"+strings.Repeat("9", 37)+"8") {
		t.Fatalf("error = %v, want an overflow that names the sum and its total", err)
	}
}

package stream

import (
	"errors"
	"fmt"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/funcs"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// Expr is a column expression, such as Col("user_id").IsNotNull(). Build
// one with Col, Lit or F, then combine with its methods. An Expr is a value;
// every method returns a new one.
//
// A mistake in an expression (an unknown function, a value that cannot be a
// literal) is kept in the Expr and reported when the pipeline is built.
type Expr struct {
	e    plan.Expr
	name string // output name set by As
	err  error
}

// Col returns a reference to a column by name. "t.x" is column x of table
// (or alias) t.
func Col(name string) Expr {
	if name == "" {
		return Expr{err: errors.New("Col: empty column name")}
	}
	return Expr{e: plan.C(name)}
}

// Lit returns a constant: nil (NULL), a bool, any integer or float type, a
// string, []byte or time.Time.
func Lit(v any) Expr {
	if e, ok := v.(Expr); ok {
		return e
	}
	val, err := plan.ValueOf(v)
	if err != nil {
		return Expr{err: fmt.Errorf("Lit(%v): %T cannot be a value", v, v)}
	}
	return Expr{e: plan.Lit{Value: val}}
}

// F calls a built-in SQL function, such as F("lower", Col("page")) or
// F("date_trunc", "day", Col("ts")). Go values among args are constants.
// The function name is checked when the pipeline is built.
func F(name string, args ...any) Expr {
	f, ok := funcs.Lookup(name)
	if !ok || f.Class != funcs.Scalar {
		if ok && f.Class == funcs.Aggregate {
			return Expr{err: fmt.Errorf("F(%q): %s is an aggregate; use GroupBy(...).Agg(%s(...))", name, f.Name, aggHelper(f.Name))}
		}
		if ok && f.Class == funcs.Generator {
			return Expr{err: fmt.Errorf("F(%q): %s is a generator, which makes rows; write it in SQL as a whole select item", name, f.Name)}
		}
		hint := ""
		var names []string
		for _, f := range funcs.All() {
			if f.Class == funcs.Scalar {
				names = append(names, f.Name)
			}
		}
		if c, ok := bind.Closest(name, names); ok {
			hint = "; did you mean " + c + "?"
		}
		return Expr{err: fmt.Errorf("F(%q): unknown function%s", name, hint)}
	}
	ops, err := operands(args)
	if err != nil {
		return Expr{err: fmt.Errorf("F(%q): %w", name, err)}
	}
	if _, err := f.Check(funcs.Call{Args: make([]funcs.Type, len(ops))}); err != nil {
		return Expr{err: fmt.Errorf("F(%q): %w", name, err)}
	}
	return Expr{e: plan.Call{Name: f.Name, Args: ops}}
}

func aggHelper(name string) string {
	switch name {
	case "count":
		return "Count"
	case "sum":
		return "Sum"
	case "min":
		return "Min"
	case "max":
		return "Max"
	case "avg":
		return "Avg"
	}
	return name
}

// As names the expression's output column, for Select and Agg.
func (x Expr) As(name string) Expr {
	x.name = name
	return x
}

// String returns the expression as SQL text.
func (x Expr) String() string {
	if x.err != nil {
		return "<error: " + x.err.Error() + ">"
	}
	s := x.e.String()
	if x.name != "" {
		s += " AS " + x.name
	}
	return s
}

// Plan returns the logical plan expression, or the error the expression
// was built with.
func (x Expr) Plan() (plan.Expr, error) {
	if x.err == nil && x.e == nil {
		return nil, errors.New("empty Expr: build expressions with Col, Lit or F")
	}
	return x.e, x.err
}

// operand converts a method or function argument: an Expr as is, any other
// Go value as a constant.
func operand(v any) (plan.Expr, error) {
	switch v := v.(type) {
	case Expr:
		return v.Plan()
	case Agg:
		return nil, errors.New("an aggregate can be used only in GroupBy(...).Agg")
	}
	val, err := plan.ValueOf(v)
	if err != nil {
		return nil, fmt.Errorf("%T cannot be a value; use Col, Lit or F", v)
	}
	return plan.Lit{Value: val}, nil
}

func operands(vs []any) ([]plan.Expr, error) {
	out := make([]plan.Expr, len(vs))
	var errs []error
	for i, v := range vs {
		e, err := operand(v)
		if err != nil {
			errs = append(errs, err)
		}
		out[i] = e
	}
	return out, errors.Join(errs...)
}

// columnArg converts an argument that names a column: a string is a column
// name, an Expr is used as is.
func columnArg(v any) (plan.Expr, error) {
	switch v := v.(type) {
	case string:
		if v == "" {
			return nil, errors.New("empty column name")
		}
		return plan.C(v), nil
	case Expr:
		return v.Plan()
	}
	return nil, fmt.Errorf("%T is not a column; use a column name or an Expr", v)
}

func (x Expr) bin(op plan.Op, other any) Expr {
	if x.err != nil {
		return x
	}
	r, err := operand(other)
	if err != nil {
		return Expr{err: fmt.Errorf("%s %s ...: %w", x.e, op, err)}
	}
	return Expr{e: plan.Binary{Op: op, L: x.e, R: r}}
}

func (x Expr) un(op plan.Op) Expr {
	if x.err != nil {
		return x
	}
	return Expr{e: plan.Unary{Op: op, X: x.e}}
}

// Eq is x = other. Go values are constants: Col("op").Eq("delete").
func (x Expr) Eq(other any) Expr { return x.bin(plan.OpEq, other) }

// Ne is x <> other.
func (x Expr) Ne(other any) Expr { return x.bin(plan.OpNe, other) }

// Lt is x < other.
func (x Expr) Lt(other any) Expr { return x.bin(plan.OpLt, other) }

// Le is x <= other.
func (x Expr) Le(other any) Expr { return x.bin(plan.OpLe, other) }

// Gt is x > other.
func (x Expr) Gt(other any) Expr { return x.bin(plan.OpGt, other) }

// Ge is x >= other.
func (x Expr) Ge(other any) Expr { return x.bin(plan.OpGe, other) }

// Add is x + other.
func (x Expr) Add(other any) Expr { return x.bin(plan.OpAdd, other) }

// Sub is x - other.
func (x Expr) Sub(other any) Expr { return x.bin(plan.OpSub, other) }

// Mul is x * other.
func (x Expr) Mul(other any) Expr { return x.bin(plan.OpMul, other) }

// Div is x / other.
func (x Expr) Div(other any) Expr { return x.bin(plan.OpDiv, other) }

// Mod is x % other.
func (x Expr) Mod(other any) Expr { return x.bin(plan.OpMod, other) }

// Concat is x || other (string concatenation).
func (x Expr) Concat(other any) Expr { return x.bin(plan.OpConcat, other) }

// And is x AND other AND ...
func (x Expr) And(others ...any) Expr {
	for _, o := range others {
		x = x.bin(plan.OpAnd, o)
	}
	return x
}

// Or is x OR other OR ...
func (x Expr) Or(others ...any) Expr {
	for _, o := range others {
		x = x.bin(plan.OpOr, o)
	}
	return x
}

// Not is NOT x.
func (x Expr) Not() Expr { return x.un(plan.OpNot) }

// Neg is -x.
func (x Expr) Neg() Expr { return x.un(plan.OpNeg) }

// IsNull is x IS NULL.
func (x Expr) IsNull() Expr { return x.un(plan.OpIsNull) }

// IsNotNull is x IS NOT NULL.
func (x Expr) IsNotNull() Expr { return x.un(plan.OpIsNotNull) }

// In is x IN (values...).
func (x Expr) In(values ...any) Expr { return x.in(false, values) }

// NotIn is x NOT IN (values...).
func (x Expr) NotIn(values ...any) Expr { return x.in(true, values) }

func (x Expr) in(not bool, values []any) Expr {
	if x.err != nil {
		return x
	}
	if len(values) == 0 {
		return Expr{err: fmt.Errorf("%s IN (): the list is empty", x.e)}
	}
	list, err := operands(values)
	if err != nil {
		return Expr{err: fmt.Errorf("%s IN (...): %w", x.e, err)}
	}
	return Expr{e: plan.In{X: x.e, List: list, Not: not}}
}

// Between is x BETWEEN lo AND hi.
func (x Expr) Between(lo, hi any) Expr {
	if x.err != nil {
		return x
	}
	ops, err := operands([]any{lo, hi})
	if err != nil {
		return Expr{err: fmt.Errorf("%s BETWEEN: %w", x.e, err)}
	}
	return Expr{e: plan.Between{X: x.e, Lo: ops[0], Hi: ops[1]}}
}

// Like is x LIKE pattern: % matches any text and _ one character.
func (x Expr) Like(pattern string) Expr { return x.like(pattern, false, false) }

// NotLike is x NOT LIKE pattern.
func (x Expr) NotLike(pattern string) Expr { return x.like(pattern, true, false) }

// ILike is x ILIKE pattern (LIKE, ignoring case).
func (x Expr) ILike(pattern string) Expr { return x.like(pattern, false, true) }

func (x Expr) like(pattern string, not, fold bool) Expr {
	if x.err != nil {
		return x
	}
	return Expr{e: plan.Like{X: x.e, Pattern: plan.Lit{Value: row.String(pattern)}, Not: not, Fold: fold}}
}

// Cast converts x to a type: Col("n").Cast(stream.Float).
func (x Expr) Cast(to Kind) Expr {
	if x.err != nil {
		return x
	}
	return Expr{e: plan.Cast{X: x.e, To: to}}
}

// CastDecimal converts x to an exact DECIMAL(precision, scale):
// Col("price").CastDecimal(10, 2). A value with more digits than the type
// holds fails the run; text that is not a number becomes NULL.
func (x Expr) CastDecimal(precision, scale int) Expr {
	if x.err != nil {
		return x
	}
	return Expr{e: plan.Cast{X: x.e, To: row.KindDecimal, Precision: precision, Scale: scale}}
}

// Not returns NOT x.
func Not(x Expr) Expr { return x.Not() }

// And returns the conjunction of the conditions (TRUE when there are none).
func And(conds ...Expr) Expr { return fold(plan.And, conds) }

// Or returns the disjunction of the conditions (FALSE when there are none).
func Or(conds ...Expr) Expr { return fold(plan.Or, conds) }

func fold(f func(...plan.Expr) plan.Expr, xs []Expr) Expr {
	es := make([]plan.Expr, len(xs))
	for i, x := range xs {
		if x.err != nil {
			return x
		}
		es[i] = x.e
	}
	return Expr{e: f(es...)}
}

// Case builds CASE WHEN ... THEN ... ELSE ... END. Start it with When.
type Case struct {
	c   plan.Case
	err error
}

// When starts a CASE expression: When(cond, value).When(...).Else(value).
func When(cond, then any) Case { return Case{}.When(cond, then) }

// When adds a WHEN cond THEN value branch.
func (c Case) When(cond, then any) Case {
	if c.err != nil {
		return c
	}
	ops, err := operands([]any{cond, then})
	if err != nil {
		c.err = fmt.Errorf("CASE WHEN: %w", err)
		return c
	}
	c.c.Whens = append(append([]plan.When{}, c.c.Whens...), plan.When{Cond: ops[0], Then: ops[1]})
	return c
}

// Else ends the CASE with a value for when no branch matches.
func (c Case) Else(value any) Expr {
	if c.err != nil {
		return Expr{err: c.err}
	}
	e, err := operand(value)
	if err != nil {
		return Expr{err: fmt.Errorf("CASE ELSE: %w", err)}
	}
	c.c.Else = e
	return Expr{e: c.c}
}

// End ends the CASE; it is NULL when no branch matches.
func (c Case) End() Expr {
	if c.err != nil {
		return Expr{err: c.err}
	}
	return Expr{e: c.c}
}

// ---------------------------------------------------------------------------
// Aggregates

// Agg is an aggregate for GroupBy(...).Agg, such as Count().As("views").
type Agg struct {
	a   plan.Agg
	err error
}

func newAgg(f plan.AggFunc, distinct bool, args ...any) Agg {
	a := Agg{a: plan.Agg{Func: f, Distinct: distinct}}
	var errs []error
	for _, v := range args {
		e, err := columnArg(v)
		if err != nil {
			errs = append(errs, err)
		}
		a.a.Args = append(a.a.Args, e)
	}
	if err := errors.Join(errs...); err != nil {
		a.err = fmt.Errorf("%s(...): %w", f, err)
	}
	return a
}

// Count counts rows: Count() is count(*). Count("x") counts rows where x is
// not NULL. A string names a column.
func Count(cols ...any) Agg { return newAgg(plan.AggCount, false, cols...) }

// CountDistinct counts the distinct non-NULL values of the columns.
func CountDistinct(cols ...any) Agg {
	if len(cols) == 0 {
		return Agg{err: errors.New("CountDistinct needs at least one column")}
	}
	return newAgg(plan.AggCount, true, cols...)
}

// CountIf counts the rows where cond is TRUE.
func CountIf(cond Expr) Agg { return newAgg(plan.AggCountIf, false, cond) }

// Sum adds up a column or expression; a string names a column.
func Sum(x any) Agg { return newAgg(plan.AggSum, false, x) }

// Min is the smallest value.
func Min(x any) Agg { return newAgg(plan.AggMin, false, x) }

// Max is the largest value.
func Max(x any) Agg { return newAgg(plan.AggMax, false, x) }

// Avg is the mean of the non-NULL values.
func Avg(x any) Agg { return newAgg(plan.AggAvg, false, x) }

// VarPop is the population variance of the non-NULL values, a DOUBLE. It
// is worked out from exact sums, so updates and deletes give what a full
// recompute gives.
func VarPop(x any) Agg { return newAgg(plan.AggVarPop, false, x) }

// VarSamp is the sample variance of the non-NULL values, a DOUBLE; NULL
// for fewer than two. SQL's variance is the same.
func VarSamp(x any) Agg { return newAgg(plan.AggVarSamp, false, x) }

// StddevPop is the population standard deviation, a DOUBLE.
func StddevPop(x any) Agg { return newAgg(plan.AggStddevPop, false, x) }

// StddevSamp is the sample standard deviation, a DOUBLE; NULL for fewer
// than two values. SQL's stddev and std are the same.
func StddevSamp(x any) Agg { return newAgg(plan.AggStddevSamp, false, x) }

// As names the aggregate's output column.
func (a Agg) As(name string) Agg {
	a.a.Name = name
	return a
}

// String returns the aggregate as SQL text.
func (a Agg) String() string {
	if a.err != nil {
		return "<error: " + a.err.Error() + ">"
	}
	return a.a.String()
}

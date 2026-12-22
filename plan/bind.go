package plan

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// relCol is one column of a relation: a node's output as the binder sees
// it. Names may repeat (a join of two tables with an id column each); a
// qualifier tells them apart.
type relCol struct {
	table   string
	name    string
	kind    row.Kind
	decimal decimalType // for a decimal column
	nested  string      // the type of an array, struct or map column (row.Column.Nested)
	// floor, when it is set, bounds the values of the changes that can
	// still reach the column: see timeFloor.
	floor *timeFloor
}

// rel is the bound output of a node.
type rel struct {
	cols []relCol
	// live means the node passes through columns that its input gains at
	// run time, appended after cols.
	live bool
	// retracts says why the output can contain negative weights ("" means
	// append-only).
	retracts string
	// inputs names the sources and pipeline tables scanned below.
	inputs []string
	// empty names those of them whose schema has no columns yet, such as
	// a folder no file has arrived in.
	empty []string
}

// withEmpty returns r with the inputs and empty inputs of others added.
func (r rel) withEmpty(others ...rel) rel {
	add := func(to []string, names []string) []string {
		for _, e := range names {
			if !slices.Contains(to, e) {
				to = append(slices.Clip(to), e)
			}
		}
		return to
	}
	for _, o := range others {
		r.inputs = add(r.inputs, o.inputs)
		r.empty = add(r.empty, o.empty)
	}
	return r
}

func (r rel) width() int { return len(r.cols) }

// schema returns the relation as a row schema. Repeated names get a
// numeric suffix (id, id_2), because schema names are unique.
func (r rel) schema() *row.Schema {
	return schemaOf(r.cols, nil)
}

// schemaOf builds a schema from relation columns followed by extra columns.
func schemaOf(cols []relCol, extra []row.Column) *row.Schema {
	out := make([]row.Column, 0, len(cols)+len(extra))
	used := make(map[string]bool, len(cols)+len(extra))
	add := func(name string, k row.Kind, decimal decimalType, nested string) {
		n := name
		for i := 2; used[n]; i++ {
			n = fmt.Sprintf("%s_%d", name, i)
		}
		used[n] = true
		column := row.Column{ID: len(out) + 1, Name: n, Kind: k, Nullable: true}
		if k == row.KindDecimal {
			column.Precision, column.Scale = decimal.precision, decimal.scale
		}
		if k.Nested() {
			column.Nested = nested
		}
		out = append(out, column)
	}
	for _, c := range cols {
		add(c.name, c.kind, c.decimal, c.nested)
	}
	for _, c := range extra {
		add(c.Name, c.Kind, decimalType{precision: c.Precision, scale: c.Scale}, c.Nested)
	}
	return row.MustSchema(out...)
}

// relOf returns the relation of a schema, with every column qualified by
// table.
func relOf(s *row.Schema, table string) rel {
	r := rel{cols: make([]relCol, s.Len())}
	for i := range s.Len() {
		c := s.Column(i)
		r.cols[i] = relCol{table: table, name: c.Name, kind: c.Kind, decimal: decimalType{precision: c.Precision, scale: c.Scale}, nested: c.Nested}
	}
	return r
}

// BindError is a name or type error found while binding. Its message names
// the expression and, for an unknown column, the closest name.
type BindError struct {
	Table string // the table being compiled, when known
	Msg   string
	// Column is the column reference that did not resolve (as written,
	// such as "user_id" or "p.order_id"), when that is the error.
	Column string
	// Input is the source or pipeline table the column was looked up in:
	// the input whose schema has no columns yet when InputEmpty is set,
	// else the input when there is only one ("" when there are several).
	Input string
	// InputEmpty is set when Input has no columns yet (an empty landing
	// folder, say): the schema is not known until data arrives.
	InputEmpty bool
	// Suggestion is the closest existing column name ("" if none is
	// close).
	Suggestion string
	// Pos is where the offending expression is written, when the front
	// end recorded it (SQL); zero otherwise. Error prefixes it.
	Pos Pos

	mixed bool // the compile also failed for other reasons
}

// ErrNoColumnsYet is matched (errors.Is) by the error of a Compile in which
// every problem is a column that does not resolve because its input has no
// columns yet (BindError.InputEmpty): the pipeline is waiting for data.
// When the compile also has other problems, no error matches it.
var ErrNoColumnsYet = errors.New("plan: an input has no columns yet")

// Unwrap returns ErrNoColumnsYet for a waiting error (see ErrNoColumnsYet).
func (e *BindError) Unwrap() error {
	if e.InputEmpty && !e.mixed {
		return ErrNoColumnsYet
	}
	return nil
}

// prefixed returns err with prefix added to its message, keeping the
// fields of a BindError.
func prefixed(prefix string, err error) error {
	if be, ok := err.(*BindError); ok {
		c := *be
		c.Msg = prefix + ": " + be.Msg
		return &c
	}
	return bindErr("%s: %v", prefix, err)
}

func (e *BindError) Error() string {
	s := "plan: " + e.Msg
	if e.Table != "" {
		s = "plan: table " + e.Table + ": " + e.Msg
	}
	if e.Pos.IsValid() {
		s = e.Pos.String() + ": " + s
	}
	return s
}

// at sets the position of err to pos when err is a BindError without one.
func at(err error, pos Pos) error {
	if be, ok := err.(*BindError); ok && !be.Pos.IsValid() && pos.IsValid() {
		be.Pos = pos
	}
	return err
}

// firstPos returns the position of the first expression inside e that has
// one.
func firstPos(e Expr) Pos {
	var p Pos
	walkExpr(e, func(x Expr) {
		if p.IsValid() {
			return
		}
		switch x := x.(type) {
		case Col:
			p = x.Pos
		case Call:
			p = x.Pos
		}
	})
	return p
}

func bindErr(format string, args ...any) error { return &BindError{Msg: fmt.Sprintf(format, args...)} }

// lookup resolves a column reference to a position.
func (r rel) lookup(c Col) (int, error) {
	var found []int
	for i, rc := range r.cols {
		if rc.name == c.Name && (c.Table == "" || c.Table == rc.table) {
			found = append(found, i)
		}
	}
	switch len(found) {
	case 1:
		return found[0], nil
	case 0:
		if c.Table != "" {
			// t.f, where no input is t but a struct column is: field f
			// of that column, which is what the reference reads.
			if position, err := r.lookup(Col{Name: c.Table}); err == nil && r.cols[position].kind == row.KindStruct {
				return position, nil
			}
		}
		return -1, r.notFound(c)
	}
	var tables []string
	for _, i := range found {
		tables = append(tables, r.cols[i].table)
	}
	return -1, bindErr("column %s is ambiguous: it is in %s; qualify it, such as %s.%s",
		c, strings.Join(tables, " and "), quoteIdent(tables[0]), quoteIdent(c.Name))
}

// names reports whether the column at position is the column c names, and
// not a struct column that c reads a field of (see lookup).
func (relation rel) names(position int, reference Col) bool {
	column := relation.cols[position]
	return column.name == reference.Name && (reference.Table == "" || reference.Table == column.table)
}

func (r rel) notFound(c Col) error {
	var names []string
	seen := map[string]bool{}
	for _, rc := range r.cols {
		n := rc.name
		if c.Table != "" && rc.table != "" {
			n = rc.table + "." + rc.name
		}
		if !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	want := c.Name
	if c.Table != "" {
		want = c.Table + "." + c.Name
	}
	msg := fmt.Sprintf("column %s does not exist", c)
	suggest := closest(want, names)
	if suggest != "" {
		msg += fmt.Sprintf("; did you mean %s?", suggest)
	}
	switch {
	case len(r.empty) > 0 && len(names) == 0:
		msg += fmt.Sprintf("; the input has no columns yet (%s has no data yet)", strings.Join(r.empty, ", "))
	case len(r.empty) > 0:
		msg += fmt.Sprintf("; %s has no columns yet (no data yet)", strings.Join(r.empty, ", "))
	case len(names) == 0:
		msg += "; the input has no columns"
	}
	if len(names) > 12 {
		names = append(names[:12:12], "...")
	}
	if len(names) > 0 {
		msg += fmt.Sprintf(" (columns: %s)", strings.Join(names, ", "))
	}
	e := &BindError{Msg: msg, Column: want, Suggestion: suggest, Pos: c.Pos}
	switch {
	case len(r.empty) > 0:
		e.Input, e.InputEmpty = r.empty[0], true
	case len(r.inputs) == 1:
		e.Input = r.inputs[0]
	}
	return e
}

// closest returns the candidate nearest to name by edit distance (ignoring
// case), or "" when none is near enough.
func closest(name string, candidates []string) string {
	best, bestD := "", -1
	ln := strings.ToLower(name)
	for _, c := range candidates {
		d := editDistance(ln, strings.ToLower(c))
		if bestD < 0 || d < bestD {
			best, bestD = c, d
		}
	}
	if bestD < 0 || bestD > max(2, len(name)/3) {
		return ""
	}
	return best
}

func editDistance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	cur := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev, cur = cur, prev
	}
	return prev[len(rb)]
}

// bexpr is a bound, compiled expression.
type bexpr struct {
	arrayReaders []func(row.Row) row.Value // widened elements of a direct array constructor
	kind         row.Kind
	decimal      decimalType // the precision and scale of a decimal
	nested       string      // the type of an array, struct or map (row.Type.String)
	eval         func(row.Row) row.Value
	konst        bool      // a constant; val holds it
	val          row.Value // the constant
	volatile     bool      // not a function of its inputs (never folded)
	col          int       // the input position when the expression is a plain column, else -1
	text         string
}

func constant(v row.Value, text string) bexpr {
	constant := bexpr{kind: v.Kind(), konst: true, val: v, col: -1, text: text,
		eval: func(row.Row) row.Value { return v }}
	if v.Kind() == row.KindDecimal {
		constant.decimal = literalType(v)
	}
	return constant
}

// typedConstant is a constant whose kind is k even when the value is NULL.
func typedConstant(v row.Value, k row.Kind, text string) bexpr {
	b := constant(v, text)
	b.kind = k
	return b
}

// folded returns b evaluated once when all args are constant and nothing is
// volatile; otherwise b.
func folded(b bexpr, args ...bexpr) bexpr {
	if b.volatile {
		return b
	}
	for _, a := range args {
		if !a.konst {
			return b
		}
	}
	value, inRange := constantValue(b)
	if !inRange {
		return b // it fails for every row, and says so when it runs
	}
	folded := typedConstant(value, b.kind, b.text)
	folded.decimal, folded.nested = b.decimal, b.nested
	return folded
}

// constantValue evaluates an expression of constants, and reports false when
// its arithmetic is out of range.
func constantValue(b bexpr) (value row.Value, inRange bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			if _, raised := dataflow.Raised(recovered); !raised {
				panic(recovered)
			}
			inRange = false
		}
	}()
	return b.eval(row.Row{}), true
}

// pred returns a compiled predicate: TRUE passes, FALSE and NULL do not.
func (b bexpr) pred() func(row.Row) bool {
	if b.konst {
		t := isTrue(b.val)
		return func(row.Row) bool { return t }
	}
	f := b.eval
	return func(r row.Row) bool { return isTrue(f(r)) }
}

// bindExpr binds e against the columns of r.
func bindExpr(e Expr, r rel) (bexpr, error) {
	b := exprBinder{r: r}
	x, err := b.bind(e)
	if err != nil {
		return x, at(err, firstPos(e))
	}
	return x, nil
}

type exprBinder struct{ r rel }

func (b exprBinder) bindAll(es []Expr) ([]bexpr, error) {
	out := make([]bexpr, len(es))
	for i, e := range es {
		x, err := b.bind(e)
		if err != nil {
			return nil, err
		}
		out[i] = x
	}
	return out, nil
}

func (b exprBinder) bind(e Expr) (bexpr, error) {
	switch e := e.(type) {
	case nil:
		return bexpr{}, bindErr("missing expression")
	case Col:
		p, err := b.r.lookup(e)
		if err != nil {
			return bexpr{}, at(err, e.Pos)
		}
		column := bexpr{kind: b.r.cols[p].kind, decimal: b.r.cols[p].decimal, nested: b.r.cols[p].nested, col: p, text: e.String(),
			eval: func(r row.Row) row.Value { return r.Get(p) }}
		if !b.r.names(p, e) {
			// t.f where t is a struct column, not a table: a field.
			column.text = quoteIdent(b.r.cols[p].name)
			field, err := fieldOf(column, e.Name, e.String())
			return field, at(err, e.Pos)
		}
		return column, nil
	case *Col:
		return b.bind(*e)
	case Lit:
		return constant(e.Value, e.String()), nil
	case Cast:
		x, err := b.bind(e.X)
		if err != nil {
			return bexpr{}, err
		}
		if !e.To.Valid() {
			return bexpr{}, bindErr("%s: invalid type", e)
		}
		if e.To.Nested() || x.kind.Nested() {
			return bindNestedCast(e, x)
		}
		to, f, text := e.To, x.eval, e.String()
		target := decimalType{precision: e.Precision, scale: e.Scale}
		if to == row.KindDecimal && !target.valid() {
			return bexpr{}, bindErr("%s: %s is not a type: the precision is 1 to %d and the scale 0 to the precision", e, target, MaxDecimalPrecision)
		}
		if x.kind == to && x.decimal == target {
			x.text = text
			return x, nil
		}
		return folded(bexpr{kind: to, decimal: target, col: -1, text: text, volatile: x.volatile,
			eval: func(r row.Row) row.Value { return castValueTo(f(r), to, target, text) }}, x), nil
	case Unary:
		return b.unary(e)
	case Binary:
		return b.binary(e)
	case In:
		return b.in(e)
	case Between:
		inside := And(Ge(e.X, e.Lo), Le(e.X, e.Hi))
		if e.Not {
			inside = Not(inside)
		}
		x, err := b.bind(inside)
		x.text = e.String()
		return x, err
	case Like:
		return b.like(e)
	case Case:
		return b.caseExpr(e)
	case Field:
		return b.field(e)
	case Subscript:
		return b.subscript(e)
	case Call:
		x, err := b.call(e)
		return x, at(err, e.Pos)
	case UDF:
		return b.udf(e)
	case Interval, *Interval:
		return bexpr{}, bindErr("%s: an INTERVAL can only be added to or subtracted from a TIMESTAMP or DATE", e)
	}
	return bexpr{}, bindErr("unsupported expression %T", e)
}

func (b exprBinder) unary(e Unary) (bexpr, error) {
	x, err := b.bind(e.X)
	if err != nil {
		return bexpr{}, err
	}
	f := x.eval
	out := bexpr{col: -1, text: e.String(), volatile: x.volatile}
	switch e.Op {
	case OpNot:
		if x.kind != row.KindBool && x.kind != row.KindNull {
			return bexpr{}, bindErr("%s: NOT needs a boolean, but %s is %s", e, e.X, x.kind)
		}
		out.kind = row.KindBool
		out.eval = func(r row.Row) row.Value {
			v := f(r)
			if v.Kind() != row.KindBool {
				return vNull
			}
			return boolValue(!v.Bool())
		}
	case OpNeg:
		if !isNumeric(x.kind) && x.kind != row.KindNull {
			return bexpr{}, bindErr("%s: cannot negate %s, which is %s", e, e.X, x.kind)
		}
		out.kind, out.decimal = x.kind, x.decimal
		text := str(e)
		out.eval = func(r row.Row) row.Value {
			v := f(r)
			switch v.Kind() {
			case row.KindInt:
				if v.Int() == math.MinInt64 {
					outOfRange(text, fmt.Sprintf("BIGINT cannot hold -(%s)", v))
				}
				return row.Int(-v.Int())
			case row.KindFloat:
				return row.Float(-v.Float())
			case row.KindDecimal:
				return negated(v)
			}
			return vNull
		}
	case OpIsNull, OpIsNotNull:
		want := e.Op == OpIsNull
		out.kind = row.KindBool
		if x.col >= 0 {
			p := x.col
			out.eval = func(r row.Row) row.Value { return boolValue(r.Get(p).IsNull() == want) }
		} else {
			out.eval = func(r row.Row) row.Value { return boolValue(f(r).IsNull() == want) }
		}
	default:
		return bexpr{}, bindErr("%s: %s is not a unary operator", e, e.Op)
	}
	return folded(out, x), nil
}

func (b exprBinder) binary(e Binary) (bexpr, error) {
	if length, isInterval := interval(e.R); isInterval && (e.Op == OpAdd || e.Op == OpSub) {
		return b.shiftTime(e, e.L, length)
	}
	if length, isInterval := interval(e.L); isInterval && e.Op == OpAdd {
		return b.shiftTime(e, e.R, length)
	}
	l, err := b.bind(e.L)
	if err != nil {
		return bexpr{}, err
	}
	r, err := b.bind(e.R)
	if err != nil {
		return bexpr{}, err
	}
	out := bexpr{col: -1, text: e.String(), volatile: l.volatile || r.volatile}
	lf, rf := l.eval, r.eval
	switch e.Op {
	case OpAnd, OpOr:
		for _, x := range []struct {
			b bexpr
			e Expr
		}{{l, e.L}, {r, e.R}} {
			if x.b.kind != row.KindBool && x.b.kind != row.KindNull {
				return bexpr{}, bindErr("%s: %s needs booleans, but %s is %s", e, e.Op, x.e, x.b.kind)
			}
		}
		out.kind = row.KindBool
		if e.Op == OpAnd {
			out.eval = func(rw row.Row) row.Value {
				a := lf(rw)
				if a.Kind() == row.KindBool && !a.Bool() {
					return vFalse
				}
				c := rf(rw)
				if c.Kind() == row.KindBool && !c.Bool() {
					return vFalse
				}
				if a.IsNull() || c.IsNull() {
					return vNull
				}
				return vTrue
			}
		} else {
			out.eval = func(rw row.Row) row.Value {
				a := lf(rw)
				if isTrue(a) {
					return vTrue
				}
				c := rf(rw)
				if isTrue(c) {
					return vTrue
				}
				if a.IsNull() || c.IsNull() {
					return vNull
				}
				return vFalse
			}
		}
	case OpEq, OpNe, OpLt, OpLe, OpGt, OpGe:
		l, r, err = coerceCompare(e, l, r)
		if err != nil {
			return bexpr{}, err
		}
		out.kind = row.KindBool
		out.eval = compareEval(e.Op, l, r)
	case OpAdd, OpSub, OpMul, OpDiv, OpMod:
		k, err := arithKind(e, l, r)
		if err != nil {
			return bexpr{}, err
		}
		out.kind = k
		op, text := e.Op, str(e)
		if k == row.KindDecimal {
			target := arithDecimalType(op, operandType(l.kind, l.decimal), operandType(r.kind, r.decimal))
			out.decimal = target
			out.eval = func(rw row.Row) row.Value {
				a := lf(rw)
				if a.IsNull() {
					return vNull
				}
				c := rf(rw)
				if c.IsNull() {
					return vNull
				}
				result, fits := arithDecimal(op, a, c, target)
				if !fits {
					outOfRange(text, fmt.Sprintf("%s cannot hold %s %s %s", target, a, op, c))
				}
				return result
			}
			break
		}
		out.eval = func(rw row.Row) row.Value {
			a := lf(rw)
			if a.IsNull() {
				return vNull
			}
			c := rf(rw)
			if c.IsNull() {
				return vNull
			}
			result, fits := arith(op, a, c)
			if !fits {
				outOfRange(text, fmt.Sprintf("BIGINT cannot hold %s %s %s; CAST an argument to DOUBLE or DECIMAL(38, 0) for a wider result", a, op, c))
			}
			return result
		}
	case OpConcat:
		out.kind = row.KindString
		out.eval = func(rw row.Row) row.Value {
			a, ok1 := toText(lf(rw))
			c, ok2 := toText(rf(rw))
			if !ok1 || !ok2 {
				return vNull
			}
			return row.String(a + c)
		}
	default:
		return bexpr{}, bindErr("%s: %s is not a binary operator", e, e.Op)
	}
	return folded(out, l, r), nil
}

func arithKind(e Binary, l, r bexpr) (row.Kind, error) {
	for _, x := range []struct {
		b bexpr
		e Expr
	}{{l, e.L}, {r, e.R}} {
		if !isNumeric(x.b.kind) && x.b.kind != row.KindNull {
			hint := ""
			if isTemporal(x.b.kind) {
				hint = "; use date_add, date_sub or datediff for dates"
			} else if x.b.kind == row.KindString {
				hint = "; use CAST(... AS BIGINT) or CAST(... AS DOUBLE)"
			}
			return 0, bindErr("%s: %s needs numbers, but %s is %s%s", e, e.Op, x.e, x.b.kind, hint)
		}
	}
	switch {
	case l.kind == row.KindFloat || r.kind == row.KindFloat:
		return row.KindFloat, nil
	case l.kind == row.KindDecimal || r.kind == row.KindDecimal:
		return row.KindDecimal, nil
	case e.Op == OpDiv:
		return row.KindFloat, nil
	case l.kind == row.KindNull && r.kind == row.KindNull:
		return row.KindNull, nil
	}
	return row.KindInt, nil
}

// comparableKinds reports whether values of kinds a and b can be compared.
func comparableKinds(a, b row.Kind) bool {
	switch {
	case a == row.KindNull || b == row.KindNull || a == b:
		return true
	case isNumeric(a) && isNumeric(b), isTemporal(a) && isTemporal(b):
		return true
	}
	return false
}

// coerceCompare checks that l and r can be compared, converting a string
// to a date or timestamp when the other side is one (a constant string is
// converted once, here).
func coerceCompare(e Expr, l, r bexpr) (bexpr, bexpr, error) {
	conv := func(s bexpr, to row.Kind) (bexpr, error) {
		if s.konst {
			v := castValue(s.val, to)
			if v.IsNull() && !s.val.IsNull() {
				return bexpr{}, bindErr("%s: cannot read %s as a %s", e, s.text, to)
			}
			return typedConstant(v, to, s.text), nil
		}
		f := s.eval
		return bexpr{kind: to, col: -1, text: s.text, volatile: s.volatile,
			eval: func(rw row.Row) row.Value { return castValue(f(rw), to) }}, nil
	}
	var err error
	switch {
	case l.kind == row.KindString && isTemporal(r.kind):
		l, err = conv(l, r.kind)
	case r.kind == row.KindString && isTemporal(l.kind):
		r, err = conv(r, l.kind)
	case !comparableKinds(l.kind, r.kind):
		return l, r, bindErr("%s: cannot compare %s (%s) with %s (%s); use CAST", e, l.text, l.kind, r.text, r.kind)
	}
	return l, r, err
}

// compareEval compiles a comparison, with a fast path for a column against
// an integer constant.
func compareEval(op Op, l, r bexpr) func(row.Row) row.Value {
	if l.col >= 0 && r.konst && r.val.Kind() == row.KindInt {
		p, c, cv := l.col, r.val.Int(), r.val
		return func(rw row.Row) row.Value {
			v := rw.Get(p)
			switch v.Kind() {
			case row.KindInt:
				x := v.Int()
				return boolValue(compareOp(op, cmpInt(x, c)))
			case row.KindNull:
				return vNull
			}
			return boolValue(compareOp(op, row.Compare(v, cv)))
		}
	}
	if r.konst && r.val.IsNull() || l.konst && l.val.IsNull() {
		return func(row.Row) row.Value { return vNull }
	}
	lf, rf := l.eval, r.eval
	return func(rw row.Row) row.Value {
		a := lf(rw)
		if a.IsNull() {
			return vNull
		}
		c := rf(rw)
		if c.IsNull() {
			return vNull
		}
		return boolValue(compareOp(op, row.Compare(a, c)))
	}
}

func cmpInt(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// normNum maps an integral float to the equal int, and a decimal to the
// int, float or decimal of the fewest digits that equals it, so that IN
// lists match numbers of any kind with one map lookup.
func normNum(v row.Value) row.Value {
	if v.Kind() == row.KindDecimal {
		return canonicalDecimal(v)
	}
	if v.Kind() == row.KindFloat {
		f := v.Float()
		if f == float64(int64(f)) && f >= -0x1p63 && f < 0x1p63 {
			return row.Int(int64(f))
		}
	}
	return v
}

func (b exprBinder) in(e In) (bexpr, error) {
	x, err := b.bind(e.X)
	if err != nil {
		return bexpr{}, err
	}
	list, err := b.bindAll(e.List)
	if err != nil {
		return bexpr{}, err
	}
	allConst := true
	for i := range list {
		if list[i], x, err = coerceIn(e, list[i], x); err != nil {
			return bexpr{}, err
		}
		allConst = allConst && list[i].konst
	}
	not := e.Not
	out := bexpr{kind: row.KindBool, col: -1, text: e.String(), volatile: x.volatile}
	xf := x.eval
	if allConst {
		set := make(map[row.Value]struct{}, len(list))
		hasNull := false
		for _, l := range list {
			if l.val.IsNull() {
				hasNull = true
				continue
			}
			set[normNum(l.val)] = struct{}{}
		}
		out.eval = func(rw row.Row) row.Value {
			v := xf(rw)
			if v.IsNull() {
				return vNull
			}
			if _, ok := set[normNum(v)]; ok {
				return boolValue(!not)
			}
			if hasNull {
				return vNull
			}
			return boolValue(not)
		}
		return folded(out, x), nil
	}
	fs := make([]func(row.Row) row.Value, len(list))
	for i, l := range list {
		fs[i] = l.eval
		out.volatile = out.volatile || l.volatile
	}
	out.eval = func(rw row.Row) row.Value {
		v := xf(rw)
		if v.IsNull() {
			return vNull
		}
		hasNull := false
		for _, f := range fs {
			c := f(rw)
			if c.IsNull() {
				hasNull = true
			} else if row.Compare(v, c) == 0 {
				return boolValue(!not)
			}
		}
		if hasNull {
			return vNull
		}
		return boolValue(not)
	}
	return out, nil
}

func coerceIn(e Expr, item, x bexpr) (bexpr, bexpr, error) {
	x2, item2, err := coerceCompare(e, x, item)
	return item2, x2, err
}

func (b exprBinder) like(e Like) (bexpr, error) {
	x, err := b.bind(e.X)
	if err != nil {
		return bexpr{}, err
	}
	p, err := b.bind(e.Pattern)
	if err != nil {
		return bexpr{}, err
	}
	if p.kind != row.KindString && p.kind != row.KindNull {
		return bexpr{}, bindErr("%s: the pattern must be a string, but it is %s", e, p.kind)
	}
	not, fold := e.Not, e.Fold
	xf := x.eval
	out := bexpr{kind: row.KindBool, col: -1, text: e.String(), volatile: x.volatile || p.volatile}
	if p.konst {
		if p.val.IsNull() {
			return typedConstant(vNull, row.KindBool, out.text), nil
		}
		m := compileLike(p.val.Str(), fold)
		out.eval = func(rw row.Row) row.Value {
			s, ok := toText(xf(rw))
			if !ok {
				return vNull
			}
			return boolValue(m.match(s) != not)
		}
		return folded(out, x), nil
	}
	pf := p.eval
	out.eval = func(rw row.Row) row.Value {
		s, ok := toText(xf(rw))
		pv := pf(rw)
		if !ok || pv.IsNull() {
			return vNull
		}
		pt, _ := toText(pv)
		return boolValue(compileLike(pt, fold).match(s) != not)
	}
	return out, nil
}

// commonKind returns the kind that values of kinds a and b both convert to
// without loss of meaning.
func commonKind(a, b row.Kind) (row.Kind, bool) {
	switch {
	case a == b, b == row.KindNull:
		return a, true
	case a == row.KindNull:
		return b, true
	case isNumeric(a) && isNumeric(b):
		if a == row.KindFloat || b == row.KindFloat {
			return row.KindFloat, true
		}
		return row.KindDecimal, true // a decimal and an int
	case isTemporal(a) && isTemporal(b):
		return row.KindTimestamp, true
	}
	return 0, false
}

func (b exprBinder) caseExpr(e Case) (bexpr, error) {
	var conds, thens []bexpr
	for _, w := range e.Whens {
		cond := w.Cond
		if e.Operand != nil {
			cond = Eq(e.Operand, w.Cond)
		}
		c, err := b.bind(cond)
		if err != nil {
			return bexpr{}, err
		}
		if c.kind != row.KindBool && c.kind != row.KindNull {
			return bexpr{}, bindErr("%s: WHEN %s is %s, not a boolean", e, w.Cond, c.kind)
		}
		t, err := b.bind(w.Then)
		if err != nil {
			return bexpr{}, err
		}
		conds, thens = append(conds, c), append(thens, t)
	}
	if len(conds) == 0 {
		return bexpr{}, bindErr("%s: CASE needs at least one WHEN", e)
	}
	els := typedConstant(vNull, row.KindNull, "NULL")
	if e.Else != nil {
		var err error
		if els, err = b.bind(e.Else); err != nil {
			return bexpr{}, err
		}
	}
	common := els.typ()
	for i, t := range thens {
		var ok bool
		if common, ok = commonType(common, t.typ()); !ok {
			return bexpr{}, bindErr("%s: THEN %s is %s, which does not fit %s", e, e.Whens[i].Then, t.typ(), common)
		}
	}
	cf := make([]func(row.Row) bool, len(conds))
	tf := make([]func(row.Row) row.Value, len(thens))
	all := []bexpr{els}
	volatile := els.volatile
	for i := range conds {
		cf[i] = conds[i].pred()
		tf[i] = widenTo(thens[i], common)
		all = append(all, conds[i], thens[i])
		volatile = volatile || conds[i].volatile || thens[i].volatile
	}
	ef := widenTo(els, common)
	out := bexpr{kind: common.kind, decimal: common.decimal, nested: common.nested, col: -1, text: e.String(), volatile: volatile,
		eval: func(r row.Row) row.Value {
			for i, c := range cf {
				if c(r) {
					return tf[i](r)
				}
			}
			return ef(r)
		}}
	return folded(out, all...), nil
}

func (b exprBinder) udf(e UDF) (bexpr, error) {
	f := e.Fn
	if f == nil || f.Call == nil {
		return bexpr{}, bindErr("%s: the function is not set", e)
	}
	if len(e.Args) != len(f.Args) {
		return bexpr{}, bindErr("%s: %s takes %d argument(s), got %d", e, f.Name, len(f.Args), len(e.Args))
	}
	args, err := b.bindAll(e.Args)
	if err != nil {
		return bexpr{}, err
	}
	for i, a := range args {
		if !convertible(a.kind, f.Args[i]) {
			return bexpr{}, bindErr("%s: argument %d (%s) is %s, but %s takes %s", e, i+1, e.Args[i], a.kind, f.Name, f.Args[i])
		}
	}
	fs := make([]func(row.Row) row.Value, len(args))
	volatile := f.Volatile
	for i, a := range args {
		fs[i] = a.eval
		volatile = volatile || a.volatile
	}
	kinds, call, nullSafe := f.Args, f.Call, f.NullSafe
	out := bexpr{kind: f.Result, col: -1, text: e.String(), volatile: volatile,
		eval: func(r row.Row) row.Value {
			var buf [4]row.Value
			vals := buf[:0]
			for i, af := range fs {
				v := af(r)
				if !v.IsNull() && v.Kind() != kinds[i] {
					if v = castValue(v, kinds[i]); v.IsNull() {
						return vNull
					}
				}
				if v.IsNull() && !nullSafe {
					return vNull
				}
				vals = append(vals, v)
			}
			return call(vals)
		}}
	return folded(out, args...), nil
}

// convertible reports whether a value of kind from may be passed where kind
// to is expected.
func convertible(from, to row.Kind) bool {
	switch {
	case from == to, from == row.KindNull, to == row.KindString:
		return true
	case isNumeric(from) && isNumeric(to), isTemporal(from) && isTemporal(to):
		return true
	case from == row.KindString && (isTemporal(to) || to == row.KindBytes):
		return true
	}
	return false
}

// columnsOf returns the sorted positions of r that e refers to, or an error
// if a name does not resolve.
func columnsOf(e Expr, r rel) ([]int, error) {
	var out []int
	var err error
	walkExpr(e, func(x Expr) {
		c, ok := x.(Col)
		if !ok || err != nil {
			return
		}
		var p int
		if p, err = r.lookup(c); err != nil {
			err = at(err, c.Pos)
		} else {
			out = append(out, p)
		}
	})
	sort.Ints(out)
	return slices.Compact(out), err
}

// walkExpr calls f for e and every expression inside it.
func walkExpr(e Expr, f func(Expr)) {
	if e == nil {
		return
	}
	f(e)
	switch e := e.(type) {
	case Cast:
		walkExpr(e.X, f)
	case Unary:
		walkExpr(e.X, f)
	case Binary:
		walkExpr(e.L, f)
		walkExpr(e.R, f)
	case In:
		walkExpr(e.X, f)
		for _, x := range e.List {
			walkExpr(x, f)
		}
	case Between:
		walkExpr(e.X, f)
		walkExpr(e.Lo, f)
		walkExpr(e.Hi, f)
	case Like:
		walkExpr(e.X, f)
		walkExpr(e.Pattern, f)
	case Case:
		walkExpr(e.Operand, f)
		for _, w := range e.Whens {
			walkExpr(w.Cond, f)
			walkExpr(w.Then, f)
		}
		walkExpr(e.Else, f)
	case Call:
		for _, x := range e.Args {
			walkExpr(x, f)
		}
	case Field:
		walkExpr(e.Struct, f)
	case Subscript:
		walkExpr(e.Collection, f)
		walkExpr(e.Key, f)
	case UDF:
		for _, x := range e.Args {
			walkExpr(x, f)
		}
	}
}

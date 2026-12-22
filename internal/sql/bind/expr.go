package bind

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/decimal"
	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/funcs"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// exprCtx binds expressions. With agg set, the expression is evaluated
// after an aggregation: aggregate calls become references to aggregate
// outputs, group keys become references to key outputs, and other column
// references are errors.
type exprCtx struct {
	b      *binder
	clause string // for errors: "WHERE", "the select list", ...
	agg    *aggScope
	inAgg  bool // inside the arguments of an aggregate call
	// gate marks the rule of a table-level gate. The gate rules
	// (plan.IsGateRule) are about the whole table, so they are not scalar
	// functions and are left for plan to read.
	gate bool
	// windows maps the text of each window function the clause may use
	// to the column that holds its value.
	windows map[string]string
	// top is the select item being bound, where a generator such as
	// explode may be written; nil elsewhere.
	top ast.Expr
	// A correlated WHERE in a HAVING test sees the group keys of the
	// outer query under their output names.
	outerGroups *aggScope
	outerTable  string
}

var null = plan.Lit{Value: row.Null()}

// expr binds e.
func (c *exprCtx) expr(e ast.Expr) plan.Expr {
	if c.agg != nil && !c.inAgg {
		return c.post(e)
	}
	return c.node(e)
}

func (c *exprCtx) exprs(es []ast.Expr) []plan.Expr {
	out := make([]plan.Expr, len(es))
	for i, e := range es {
		out[i] = c.expr(e)
	}
	return out
}

// node binds one node; its children go through expr.
func (c *exprCtx) node(e ast.Expr) plan.Expr {
	b := c.b
	switch e := e.(type) {
	case *ast.Subquery:
		if value, found := b.scalars[e]; found && !c.inAgg {
			return value
		}
		b.fail(e.Pos(), "a scalar subquery is supported only in WHERE or the select list outside aggregate arguments", "")
		return null
	case *ast.ColumnRef:
		if c.outerGroups != nil && len(e.Parts) == 2 && e.Parts[0].Name == c.outerTable {
			for index, key := range c.outerGroups.keys {
				if column, ok := key.Expr.(plan.Col); ok && column.Name == e.Parts[1].Name && (column.Table == "" || column.Table == c.outerTable) {
					return plan.Col{Table: c.outerTable, Name: c.outerGroups.keyNames[index], Pos: b.pos(e.Pos())}
				}
			}
			b.fail(e.Pos(), "a correlated HAVING test can only read grouped columns of "+c.outerTable, "add "+ast.String(e)+" to GROUP BY or filter before grouping in WHERE")
			return null
		}
		return c.column(e)
	case *ast.Literal:
		return b.literal(e)
	case *ast.Star:
		b.fail(e.Pos(), "* is not valid in "+c.clause, "name the columns, or use * only as a select item")
		return null
	case *ast.Unary:
		switch e.Op {
		case ast.OpNeg:
			if l, ok := e.X.(*ast.Literal); ok && (l.Kind == ast.LitInt || l.Kind == ast.LitDecimal || l.Kind == ast.LitFloat) {
				return negate(b.literal(l))
			}
			return plan.Unary{Op: plan.OpNeg, X: c.expr(e.X)}
		case ast.OpPlus:
			return c.expr(e.X)
		case ast.OpNot:
			return plan.Not(c.expr(e.X))
		}
		b.fail(e.Pos(), "operator "+e.Op.String()+" is not supported", "")
		return null
	case *ast.Binary:
		op, ok := binaryOps[e.Op]
		if !ok {
			hint := ""
			if e.Op == ast.OpNullSafeEq {
				hint = "write (a = b OR (a IS NULL AND b IS NULL))"
			}
			b.fail(e.OpPos, "operator "+e.Op.String()+" is not supported", hint)
			return null
		}
		return plan.Binary{Op: op, L: c.expr(e.X), R: c.expr(e.Y)}
	case *ast.IsNull:
		if e.Not {
			return plan.IsNotNull(c.expr(e.X))
		}
		return plan.IsNull(c.expr(e.X))
	case *ast.InList:
		return plan.In{X: c.expr(e.X), List: c.exprs(e.List), Not: e.Not}
	case *ast.Between:
		return plan.Between{X: c.expr(e.X), Lo: c.expr(e.Lo), Hi: c.expr(e.Hi), Not: e.Not}
	case *ast.Like:
		if e.Op == ast.OpRLike {
			b.fail(e.Pattern.Pos(), "RLIKE is not supported", "use LIKE with % and _")
			return null
		}
		if e.Escape != nil && e.Escape.Value != `\` {
			b.fail(e.Escape.Pos(), "only the default escape character \\ is supported", "")
		}
		return plan.Like{X: c.expr(e.X), Pattern: c.expr(e.Pattern), Not: e.Not, Fold: e.Op == ast.OpILike}
	case *ast.Case:
		out := plan.Case{}
		if e.Operand != nil {
			out.Operand = c.expr(e.Operand)
		}
		for _, w := range e.Whens {
			out.Whens = append(out.Whens, plan.When{Cond: c.expr(w.Cond), Then: c.expr(w.Result)})
		}
		if e.Else != nil {
			out.Else = c.expr(e.Else)
		}
		return out
	case *ast.Cast:
		if e.Try {
			b.fail(e.CastPos, "TRY_CAST is not supported", "use CAST")
		}
		typ, ok := b.typeOf(e.Type)
		if !ok {
			return null
		}
		return plan.Cast{X: c.expr(e.X), To: typ.kind, Precision: typ.precision, Scale: typ.scale, Nested: typ.nested}
	case *ast.FuncCall:
		return c.call(e)
	case *ast.InSubquery, *ast.Exists:
		b.fail(e.Pos(), "a subquery test must filter rows or groups and cannot produce a scalar value",
			"write IN or EXISTS in WHERE or HAVING, combined with AND, OR or NOT")
		return null
	case *ast.Subscript:
		return plan.Subscript{Collection: c.expr(e.Collection), Key: c.expr(e.Index)}
	case *ast.FieldAccess:
		return plan.Field{Struct: c.expr(e.Struct), Name: e.Name.Name}
	case *ast.NamedArg:
		b.fail(e.Pos(), "a named argument (name => value) is valid only in read_files", "")
		return null
	}
	b.fail(e.Pos(), fmt.Sprintf("unsupported expression %T", e), "")
	return null
}

var binaryOps = map[ast.BinaryOp]plan.Op{
	ast.OpOr: plan.OpOr, ast.OpAnd: plan.OpAnd, ast.OpEq: plan.OpEq, ast.OpNe: plan.OpNe,
	ast.OpLt: plan.OpLt, ast.OpLe: plan.OpLe, ast.OpGt: plan.OpGt, ast.OpGe: plan.OpGe,
	ast.OpAdd: plan.OpAdd, ast.OpSub: plan.OpSub, ast.OpMul: plan.OpMul, ast.OpDiv: plan.OpDiv,
	ast.OpMod: plan.OpMod, ast.OpConcat: plan.OpConcat,
}

func (c *exprCtx) column(e *ast.ColumnRef) plan.Expr {
	switch len(e.Parts) {
	case 1:
		return plan.Col{Name: e.Parts[0].Name, Pos: c.b.pos(e.Pos())}
	}
	// a.b is a column of table a, or field b of struct column a: the
	// planner, which knows the inputs, decides. More parts are fields.
	var out plan.Expr = plan.Col{Table: e.Parts[0].Name, Name: e.Parts[1].Name, Pos: c.b.pos(e.Pos())}
	for _, part := range e.Parts[2:] {
		out = plan.Field{Struct: out, Name: part.Name}
	}
	return out
}

func negate(e plan.Expr) plan.Expr {
	l, ok := e.(plan.Lit)
	if !ok {
		return plan.Unary{Op: plan.OpNeg, X: e}
	}
	switch l.Value.Kind() {
	case row.KindInt:
		return plan.Lit{Value: row.Int(-l.Value.Int())}
	case row.KindFloat:
		return plan.Lit{Value: row.Float(-l.Value.Float())}
	case row.KindDecimal:
		high, low, scale := l.Value.Decimal()
		negated := decimal.Int128{High: high, Low: low}.Neg()
		return plan.Lit{Value: row.Decimal(negated.High, negated.Low, scale)}
	}
	return plan.Unary{Op: plan.OpNeg, X: e}
}

// literal converts a literal to a value, or an interval literal to its
// length.
func (b *binder) literal(l *ast.Literal) plan.Expr {
	if l.Kind == ast.LitInterval {
		length, err := plan.ParseInterval(l.Value)
		if err != nil {
			b.fail(l.Pos(), err.Error(), "")
			return null
		}
		return plan.Interval{Length: length}
	}
	v, err := literalValue(l)
	if err != nil {
		b.fail(l.Pos(), err.Error(), "")
		return null
	}
	return plan.Lit{Value: v}
}

func literalValue(l *ast.Literal) (row.Value, error) {
	switch l.Kind {
	case ast.LitNull:
		return row.Null(), nil
	case ast.LitBool:
		return row.Bool(l.Value == "TRUE"), nil
	case ast.LitInt:
		s := strings.TrimRight(l.Value, "LSY")
		n, err := strconv.ParseInt(s, 10, 64)
		if err == nil {
			return row.Int(n), nil
		}
		// A whole number beyond BIGINT is a DECIMAL, as in Spark.
		if value, err := row.ParseDecimal(s, row.MaxDecimalPrecision, 0); err == nil && s == l.Value {
			return value, nil
		}
		return row.Value{}, fmt.Errorf("integer %s is out of range", l.Value)
	case ast.LitDecimal:
		// 12.50 is DECIMAL(4, 2): the digits as written. One of more than
		// 38 digits is a DOUBLE, as in Spark.
		text := strings.TrimSuffix(l.Value, "BD")
		whole, scale, err := decimal.Parse(text)
		if err != nil {
			return row.Value{}, fmt.Errorf("bad number %s", l.Value)
		}
		if number, fits := decimal.Round(whole, scale, scale, row.MaxDecimalPrecision); fits && scale <= row.MaxDecimalPrecision {
			return row.Decimal(number.High, number.Low, scale), nil
		}
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return row.Value{}, fmt.Errorf("bad number %s", l.Value)
		}
		return row.Float(f), nil
	case ast.LitFloat:
		s := strings.TrimSuffix(l.Value, "BD")
		s = strings.TrimRight(s, "DF")
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return row.Value{}, fmt.Errorf("bad number %s", l.Value)
		}
		return row.Float(f), nil
	case ast.LitString:
		return row.String(l.Value), nil
	case ast.LitDate:
		v, err := row.ParseDate(l.Value)
		if err != nil {
			return row.Value{}, fmt.Errorf("bad DATE literal %q", l.Value)
		}
		return v, nil
	case ast.LitTimestamp, ast.LitTimestampNTZ:
		v, err := row.ParseTimestamp(l.Value)
		if err != nil {
			return row.Value{}, fmt.Errorf("bad TIMESTAMP literal %q", l.Value)
		}
		return v, nil
	}
	return row.Value{}, fmt.Errorf("unsupported literal %s", l.Kind)
}

// KindOf returns the row kind for a SQL type name such as BIGINT or STRING.
// FLOAT is not one: its size differs between dialects (see typeOf).
func KindOf(name string) (row.Kind, bool) {
	switch strings.ToUpper(name) {
	case "TINYINT", "SMALLINT", "INT", "BIGINT":
		return row.KindInt, true
	case "DOUBLE":
		return row.KindFloat, true
	case "DECIMAL":
		return row.KindDecimal, true
	case "STRING", "VARCHAR", "CHAR":
		return row.KindString, true
	case "BINARY":
		return row.KindBytes, true
	case "BOOLEAN":
		return row.KindBool, true
	case "DATE":
		return row.KindDate, true
	case "TIMESTAMP", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ":
		return row.KindTimestamp, true
	}
	return 0, false
}

// sqlType holds the full type a SQL statement names.
type sqlType struct {
	kind             row.Kind
	precision, scale int
	nested           string
}

// typeOf returns the type a SQL type names. It refuses FLOAT and REAL:
// Spark reads them as a 4-byte float and other dialects as 8 bytes, and
// reading one as a DOUBLE would quietly change a ported pipeline's numbers.
func (b *binder) typeOf(t *ast.DataType) (sqlType, bool) {
	switch t.Name {
	case "ARRAY", "STRUCT", "MAP":
		typ, err := row.ParseDDL(ast.String(t))
		if err != nil {
			b.fail(t.Pos(), err.Error(), "")
			return sqlType{}, false
		}
		return sqlType{kind: typ.Kind, nested: typ.String()}, true
	}
	if t.Name == "FLOAT" {
		b.fail(t.Pos(), "type FLOAT (or REAL) is not supported: Spark reads it as a 4-byte float and other SQL dialects as 8 bytes",
			"write DOUBLE for an 8-byte float, or DECIMAL(p, s) for exact numbers")
		return sqlType{}, false
	}
	k, ok := KindOf(t.Name)
	if !ok {
		b.fail(t.Pos(), "type "+t.Name+" is not supported", "use BIGINT, DOUBLE, DECIMAL(p, s), STRING, BOOLEAN, BINARY, DATE or TIMESTAMP")
		return sqlType{}, false
	}
	typ := sqlType{kind: k}
	if k == row.KindDecimal {
		typ.precision, typ.scale = t.Params[0], t.Params[1]
	}
	return typ, true
}

// call binds a function call.
func (c *exprCtx) call(e *ast.FuncCall) plan.Expr {
	b := c.b
	if e.Over != nil {
		if column, found := c.windows[ast.String(e)]; found {
			return plan.Col{Name: column, Pos: b.pos(e.Pos())}
		}
		if c.windows == nil {
			b.fail(e.Pos(), "a window function is not allowed in "+c.clause, "use it in the select list or in QUALIFY")
		}
		return null
	}
	if c.gate && plan.IsGateRule(e.Name) {
		if e.Star || e.Distinct {
			b.fail(e.Pos(), e.Name+" is a gate rule; it takes neither * nor DISTINCT", "")
		}
		return plan.Call{Name: strings.ToLower(e.Name), Args: c.gateArgs(e.Args), Pos: b.pos(e.Pos())}
	}
	f, ok := funcs.Lookup(e.Name)
	if !ok {
		if u, ok := b.cfg.udf(e.Name); ok {
			if e.Star || e.Distinct {
				b.fail(e.Pos(), e.Name+" is a Go function; it takes neither * nor DISTINCT", "")
			}
			if len(e.Args) != len(u.Args) {
				b.fail(e.Pos(), fmt.Sprintf("%s takes %d argument%s, got %d", u.Name, len(u.Args), plural(len(u.Args)), len(e.Args)), "")
			}
			return plan.UDF{Fn: u, Args: c.exprs(e.Args)}
		}
		if hint, ok := funcs.Unsupported(e.Name); ok {
			b.fail(e.Pos(), "function "+e.Name+" is not supported", hint)
			return null
		}
		b.fail(e.Pos(), "unknown function "+e.Name, DidYouMean(e.Name, b.funcNames()))
		return null
	}
	switch f.Class {
	case funcs.Table:
		b.fail(e.Pos(), f.Name+" is a table function", "use it in FROM: SELECT * FROM STREAM "+f.Name+"(...)")
		return null
	case funcs.Generator:
		switch {
		case c.agg != nil:
			b.fail(e.Pos(), f.Name+" cannot be used with GROUP BY or aggregates in the same SELECT", "explode in a subquery or a table first, and aggregate over that")
			return null
		case c.top != ast.Expr(e):
			b.fail(e.Pos(), f.Name+" is a generator: it makes rows, so it can only be a whole item of a select list", "write SELECT ..., "+f.Name+"(...) AS name FROM ..., and use name in an outer query")
			return null
		}
	case funcs.Aggregate:
		if c.agg == nil {
			b.fail(e.Pos(), "aggregate function "+f.Name+" is not allowed in "+c.clause, aggHint(c.clause))
			return null
		}
		if c.inAgg {
			b.fail(e.Pos(), "aggregate function "+f.Name+" cannot be nested in another aggregate", "")
			return null
		}
		return c.aggregate(f, e)
	}
	b.checkCall(f, e)
	return plan.Call{Name: f.Name, Args: c.exprs(e.Args), Pos: c.b.pos(e.Pos())}
}

// lateralView projects all input columns alongside one generator. Its
// output is the input to the next view, WHERE and GROUP BY.
func (binder *binder) lateralView(input plan.Node, view ast.LateralView) plan.Node {
	call := *view.Call
	function, found := funcs.Lookup(call.Name)
	if !found || function.Class != funcs.Generator {
		binder.fail(call.Pos(), "LATERAL VIEW needs a generator", "use explode or posexplode")
		return input
	}
	if view.Outer && !strings.HasSuffix(call.Name, "_outer") {
		call.Name += "_outer"
	}
	scope := exprCtx{b: binder, clause: "LATERAL VIEW", top: &call}
	item := plan.Item{Expr: scope.expr(&call)}
	if view.Table != nil {
		item.Table = view.Table.Name
	}
	for _, column := range view.Columns {
		item.Generated = append(item.Generated, column.Name)
	}
	return plan.Project{Input: input, Items: []plan.Item{{Star: true}, item}}
}

// gateArgs binds the arguments of a gate rule. Besides expressions they
// may be a named argument (tolerance => 0.01) and a total of a table
// (sum(amount), count(*)), which reconcile compares; plan reads both.
func (scope *exprCtx) gateArgs(args []ast.Expr) []plan.Expr {
	out := make([]plan.Expr, len(args))
	for i, arg := range args {
		switch arg := arg.(type) {
		case *ast.NamedArg:
			out[i] = plan.Named{Name: strings.ToLower(arg.Name.Name), Value: scope.expr(arg.Value)}
			continue
		case *ast.FuncCall:
			if found, known := funcs.Lookup(arg.Name); known && found.Class == funcs.Aggregate {
				if arg.Distinct {
					scope.b.fail(arg.Pos(), "a total in a gate rule takes no DISTINCT", "")
				}
				out[i] = plan.Call{Name: strings.ToLower(arg.Name), Args: scope.exprs(arg.Args), Pos: scope.b.pos(arg.Pos())}
				continue
			}
		}
		out[i] = scope.expr(arg)
	}
	return out
}

func aggHint(clause string) string {
	if clause == "WHERE" {
		return "filter on aggregates with HAVING"
	}
	return ""
}

// checkCall checks the number of arguments, * and DISTINCT. Types are
// checked by plan.Compile.
func (b *binder) checkCall(f *funcs.Func, e *ast.FuncCall) {
	for _, a := range e.Args {
		if na, ok := a.(*ast.NamedArg); ok {
			b.fail(na.Pos(), "a named argument (name => value) is valid only in read_files", "")
			return
		}
	}
	if _, err := f.Check(funcs.Call{Args: make([]funcs.Type, len(e.Args)), Star: e.Star, Distinct: e.Distinct}); err != nil {
		b.fail(e.Pos(), err.Error(), "")
	}
}

func (b *binder) funcNames() []string {
	var out []string
	for _, f := range funcs.All() {
		if f.Class != funcs.Table {
			out = append(out, f.Name)
			out = append(out, f.Aliases...)
		}
	}
	return append(out, sortedKeys(b.cfg.Funcs)...)
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// ---------------------------------------------------------------------------
// Aggregation

// aggScope collects the aggregates and group keys of one SELECT block.
type aggScope struct {
	keys       []plan.Item
	keyNames   []string          // output name of each key
	keyText    map[string]string // bound key expression text -> output name
	aggs       []plan.Agg
	aggText    map[string]string // aggregate call text -> output name
	timeWindow bool              // GROUP BY has window(), so window.start and window.end are keys
	alias      string            // alias of the select item being bound, for its top-level aggregate
	top        ast.Expr          // the select item expression being bound
}

func newAggScope() *aggScope {
	return &aggScope{keyText: map[string]string{}, aggText: map[string]string{}}
}

func (s *aggScope) addKey(it plan.Item) {
	name := it.Name
	if name == "" {
		if col, ok := it.Expr.(plan.Col); ok {
			name = col.Name
		} else {
			name = it.Expr.String()
		}
	}
	s.keys = append(s.keys, it)
	s.keyNames = append(s.keyNames, name)
	s.keyText[it.Expr.String()] = name
}

// aggregate registers an aggregate call and returns a reference to its
// output column.
func (c *exprCtx) aggregate(f *funcs.Func, e *ast.FuncCall) plan.Expr {
	b := c.b
	b.checkCall(f, e)
	fn, ok := plan.ParseAggFunc(f.Name)
	if !ok {
		b.fail(e.Pos(), "aggregate function "+f.Name+" is not supported", "")
		return null
	}
	inner := &exprCtx{b: b, clause: "the arguments of " + f.Name, agg: c.agg, inAgg: true}
	a := plan.Agg{Func: fn, Args: inner.exprs(e.Args), Distinct: e.Distinct}
	text := a.String()
	if name, ok := c.agg.aggText[text]; ok {
		return plan.Col{Name: name}
	}
	name := text
	if c.agg.top == ast.Expr(e) && c.agg.alias != "" {
		name = c.agg.alias
		a.Name = name
	}
	c.agg.aggText[text] = name
	c.agg.aggs = append(c.agg.aggs, a)
	return plan.Col{Name: name}
}

// post binds an expression evaluated after aggregation.
func (c *exprCtx) post(e ast.Expr) plan.Expr {
	if f, ok := e.(*ast.FuncCall); ok {
		if fn, ok := funcs.Lookup(f.Name); ok && fn.Class == funcs.Aggregate {
			return c.call(f)
		}
	}
	if !containsAgg(e) {
		if _, isLit := e.(*ast.Literal); isLit {
			return c.node(e)
		}
		probe := &binder{cfg: c.b.cfg, file: c.b.file, tables: c.b.tables, srcSeen: map[string]int{}, shared: c.b.shared}
		pc := &exprCtx{b: probe, clause: c.clause}
		bound := pc.node(e)
		if len(probe.errs) == 0 {
			if name, ok := c.agg.keyText[bound.String()]; ok {
				return plan.Col{Name: name}
			}
		}
		if col, ok := e.(*ast.ColumnRef); ok && c.agg.timeWindow && len(col.Parts) == 1 && strings.EqualFold(col.Parts[0].Name, "window") {
			c.b.fail(col.Pos(), "a window is two columns", "select window.start and window.end")
			return null
		}
		if col, ok := e.(*ast.ColumnRef); ok {
			c.b.fail(col.Pos(), "column "+ast.String(col)+" must be in GROUP BY or inside an aggregate function",
				"add it to GROUP BY, or wrap it in an aggregate such as max("+ast.String(col)+")")
			return null
		}
	}
	return c.node(e)
}

// containsAgg reports whether e calls an aggregate function.
func containsAgg(e ast.Expr) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		if f, ok := n.(*ast.FuncCall); ok && f.Over == nil {
			if fn, ok := funcs.Lookup(f.Name); ok && fn.Class == funcs.Aggregate {
				found = true
			}
		}
		if _, ok := n.(*ast.Query); ok {
			return false
		}
		return !found
	})
	return found
}

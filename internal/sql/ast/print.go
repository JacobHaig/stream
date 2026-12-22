package ast

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/uhstray-io/stream/internal/sql/token"
)

// String prints n as normalized SQL on one line.
//
// The output is canonical: keywords are upper case, function names lower
// case, identifiers are quoted only when needed, strings use single quotes,
// there are no comments, tokens are separated by single spaces, and
// parentheses appear only where the tree needs them. Two sources that differ
// only in formatting (case of keywords, white space, comments, redundant
// parentheses, the spellings listed in the package comment) print the same;
// sources that differ in meaning print differently. The engine uses this to
// fingerprint table definitions.
//
// Parsing the output gives a tree equal to n, apart from positions.
func String(n Node) string {
	var p printer
	p.node(n)
	return p.b.String()
}

// String prints the file's statements, each followed by ";\n".
func (f *File) String() string { return String(f) }

// Pos returns the position of the first statement.
func (f *File) Pos() Pos {
	if len(f.Statements) == 0 {
		return Pos{}
	}
	return f.Statements[0].Pos()
}

type printer struct {
	b strings.Builder
}

func (p *printer) s(s string) { p.b.WriteString(s) }

func (p *printer) node(n Node) {
	switch n := n.(type) {
	case *File:
		for _, s := range n.Statements {
			p.node(s)
			p.s(";\n")
		}
	case *Ident:
		p.ident(n.Name)
	case ObjectName:
		p.dotted(n)
	case *CreateTable:
		p.createTable(n)
	case *CreateView:
		p.createView(n)
	case *ColumnDef:
		p.columnDef(n)
	case *Gate:
		p.gate(n)
	case *Watermark:
		p.watermark(n)

	case *Constraint:
		p.constraint(n)
	case *Property:
		p.property(n)
	case *CreateFlow:
		p.createFlow(n)
	case *AutoCDC:
		p.autoCDC(n)
	case *ColumnSelection:
		p.columnSelection(n)
	case *InsertInto:
		p.insertInto(n)
	case *Query:
		p.query(n)
	case *CTE:
		p.cte(n)
	case *OrderBy:
		p.orderBy(n)
	case *OrderItem:
		p.orderItem(n)
	case *Limit:
		p.s("LIMIT ")
		p.expr(n.Count, 0)
	case *Select:
		p.selectBlock(n)
	case *SelectItem:
		p.selectItem(n)
	case *SetOp:
		p.setExpr(n, false)
	case TableRef:
		p.tableRef(n, false)
	case *When:
		p.when(n)
	case *Window:
		p.window(n)
	case *DataType:
		p.dataType(n)
	case *StructField:
		p.ident(n.Name.Name)
		p.s(": ")
		p.dataType(n.Type)
	case Expr:
		p.expr(n, 0)
	case nil:
	default:
		panic("ast.String: unexpected node type " + typeName(n))
	}
}

func typeName(n Node) string { return fmt.Sprintf("%T", n) }

// ident prints a name, quoting it with backquotes when it is not a plain
// word or when it is a reserved word.
func (p *printer) ident(name string) {
	if needsQuote(name) {
		p.s("`")
		p.s(strings.ReplaceAll(name, "`", "``"))
		p.s("`")
		return
	}
	p.s(name)
}

func needsQuote(name string) bool {
	if name == "" || token.IsReserved(name) {
		return true
	}
	for i, r := range name {
		switch {
		case r == '_' || 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z':
		case '0' <= r && r <= '9':
			if i == 0 {
				return true
			}
		default:
			// Non-ASCII letters are valid in bare words, but quoting them keeps
			// the rule simple and the output safe for any reader.
			return true
		}
	}
	return false
}

// QuoteIdent returns name as it would appear in printed SQL: bare if it is a
// plain, non-reserved word, else in backquotes.
func QuoteIdent(name string) string {
	var p printer
	p.ident(name)
	return p.b.String()
}

func (p *printer) dotted(ids []*Ident) {
	for i, id := range ids {
		if i > 0 {
			p.s(".")
		}
		p.ident(id.Name)
	}
}

func (p *printer) identList(ids []*Ident) {
	p.s("(")
	for i, id := range ids {
		if i > 0 {
			p.s(", ")
		}
		p.ident(id.Name)
	}
	p.s(")")
}

// QuoteString returns s as a single-quoted SQL string literal that the lexer
// reads back as s.
func QuoteString(s string) string {
	var p printer
	p.str(s)
	return p.b.String()
}

func (p *printer) str(s string) {
	p.b.WriteByte('\'')
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == '\'':
			p.s(`\'`)
		case r == '\\':
			p.s(`\\`)
		case r == '\n':
			p.s(`\n`)
		case r == '\t':
			p.s(`\t`)
		case r == '\r':
			p.s(`\r`)
		case r < 0x20 || r == 0x7F:
			fmt.Fprintf(&p.b, `\u%04X`, r)
		default:
			p.s(s[i : i+size])
		}
		i += size
	}
	p.b.WriteByte('\'')
}

func (p *printer) literal(l *Literal) {
	switch l.Kind {
	case LitString:
		p.str(l.Value)
	case LitDate:
		p.s("DATE ")
		p.str(l.Value)
	case LitTimestamp:
		p.s("TIMESTAMP ")
		p.str(l.Value)
	case LitTimestampNTZ:
		p.s("TIMESTAMP_NTZ ")
		p.str(l.Value)
	case LitInterval:
		p.s("INTERVAL ")
		p.str(l.Value)
	default:
		p.s(l.Value)
	}
}

// ---------------------------------------------------------------------------
// Statements

func (p *printer) createTable(n *CreateTable) {
	p.s("CREATE ")
	if n.OrRefresh {
		p.s("OR REFRESH ")
	}
	if n.Private {
		p.s("PRIVATE ")
	}
	p.s(n.Kind.String())
	p.s(" ")
	p.dotted(n.Name)
	if len(n.Columns)+len(n.Constraints)+len(n.Gates) > 0 || n.Watermark != nil {
		p.s(" (")
		first := true
		for _, c := range n.Columns {
			if !first {
				p.s(", ")
			}
			first = false
			p.columnDef(c)
		}
		for _, c := range n.Constraints {
			if !first {
				p.s(", ")
			}
			first = false
			p.constraint(c)
		}
		for _, gate := range n.Gates {
			if !first {
				p.s(", ")
			}
			first = false
			p.gate(gate)
		}
		if n.Watermark != nil {
			if !first {
				p.s(", ")
			}
			p.watermark(n.Watermark)
		}
		p.s(")")
	}
	if n.Comment != nil {
		p.s(" COMMENT ")
		p.literal(n.Comment)
	}
	if len(n.PartitionBy) > 0 {
		p.s(" PARTITIONED BY ")
		p.identList(n.PartitionBy)
	}
	if len(n.ClusterBy) > 0 {
		p.s(" CLUSTER BY ")
		p.identList(n.ClusterBy)
	}
	if len(n.Properties) > 0 {
		p.s(" TBLPROPERTIES (")
		for i, pr := range n.Properties {
			if i > 0 {
				p.s(", ")
			}
			p.property(pr)
		}
		p.s(")")
	}
	if n.Contract != nil {
		p.contract(n.Contract)
	}
	if n.Query != nil {
		p.s(" AS ")
		p.query(n.Query)
	}
}

// contract prints the CONTRACT clause, items in the order they are stored.
func (printer *printer) contract(contract *Contract) {
	printer.s(" CONTRACT (")
	first := true
	item := func() {
		if !first {
			printer.s(", ")
		}
		first = false
	}
	for _, col := range contract.Columns {
		item()
		printer.columnDef(col)
	}
	if contract.Version != nil {
		item()
		printer.s("VERSION ")
		printer.literal(contract.Version)
	}
	if len(contract.Keys) > 0 {
		item()
		printer.s("KEYS ")
		printer.identList(contract.Keys)
	}
	item()
	printer.s("ON VIOLATION " + contract.Mode.String())
	if contract.AllowRescued {
		item()
		printer.s("ALLOW RESCUED DATA")
	}
	if len(contract.Freshness) > 0 {
		item()
		printer.s("FRESHNESS (")
		for index, property := range contract.Freshness {
			if index > 0 {
				printer.s(", ")
			}
			printer.property(property)
		}
		printer.s(")")
	}
	for _, req := range contract.Requires {
		item()
		printer.s("REQUIRES ")
		printer.ident(req.Input.Name)
		printer.s(" (")
		for i, col := range req.Columns {
			if i > 0 {
				printer.s(", ")
			}
			printer.columnDef(col)
		}
		printer.s(")")
		if len(req.Keys) > 0 {
			printer.s(" KEYS ")
			printer.identList(req.Keys)
		}
	}
	printer.s(")")
}

func (p *printer) columnDef(c *ColumnDef) {
	p.ident(c.Name.Name)
	p.s(" ")
	p.dataType(c.Type)
	if c.NotNull {
		p.s(" NOT NULL")
	}
	if c.Comment != nil {
		p.s(" COMMENT ")
		p.literal(c.Comment)
	}
}

func (p *printer) constraint(c *Constraint) {
	p.s("CONSTRAINT ")
	p.ident(c.Name.Name)
	p.s(" EXPECT (")
	p.expr(c.Expect, 0)
	p.s(")")
	if c.OnViolation != ViolationWarn {
		p.s(" ON VIOLATION ")
		p.s(c.OnViolation.String())
	}
}

func (print *printer) watermark(mark *Watermark) {
	print.s("WATERMARK FOR ")
	print.ident(mark.Column.Name)
	print.s(" AS ")
	print.expr(mark.Delay, 0)
}

func (print *printer) gate(gate *Gate) {
	print.s("CONSTRAINT ")
	print.ident(gate.Name.Name)
	print.s(" GATE (")
	print.expr(gate.Rule, 0)
	print.s(")")
	if gate.OnViolation != ViolationWarn {
		print.s(" ON VIOLATION ")
		print.s(gate.OnViolation.String())
	}
	for _, level := range gate.Levels {
		print.s(" " + level.Severity + " AT ")
		print.literal(level.Threshold)
		if level.Action != "" {
			print.s(" THEN " + level.Action)
		}
	}
	if gate.NonBlocking {
		print.s(" NON BLOCKING")
	}
	if gate.Retries != nil {
		print.s(" RETRIES ")
		print.literal(gate.Retries)
	}
}

func (p *printer) property(pr *Property) {
	p.str(pr.Key)
	p.s(" = ")
	p.literal(pr.Value)
}

func (p *printer) createFlow(n *CreateFlow) {
	p.s("CREATE FLOW ")
	p.dotted(n.Name)
	if n.Comment != nil {
		p.s(" COMMENT ")
		p.literal(n.Comment)
	}
	p.s(" AS ")
	p.node(n.Body)
}

func (p *printer) autoCDC(n *AutoCDC) {
	p.s("AUTO CDC INTO ")
	p.dotted(n.Target)
	p.s(" FROM ")
	p.tableRef(n.Source, false)
	p.s(" KEYS ")
	p.identList(n.Keys)
	if n.IgnoreNullUpdates {
		p.s(" IGNORE NULL UPDATES")
	}
	if n.DeleteWhen != nil {
		p.s(" APPLY AS DELETE WHEN ")
		p.expr(n.DeleteWhen, 0)
	}
	if n.TruncateWhen != nil {
		p.s(" APPLY AS TRUNCATE WHEN ")
		p.expr(n.TruncateWhen, 0)
	}
	p.s(" SEQUENCE BY ")
	p.expr(n.SequenceBy, 0)
	if n.Columns != nil {
		p.s(" COLUMNS ")
		p.columnSelection(n.Columns)
	}
	for index, rule := range n.OnUpdate {
		if index == 0 {
			p.s(" ON UPDATE SET ")
		} else {
			p.s(", ")
		}
		p.ident(rule.Column.Name)
		p.s(" = ")
		p.expr(rule.Value, 0)
	}
	p.s(" STORED AS SCD TYPE ")
	p.s(strconv.Itoa(n.SCDType))
	if n.TrackHistory != nil {
		p.s(" TRACK HISTORY ON ")
		p.columnSelection(n.TrackHistory)
	}
}

func (p *printer) columnSelection(s *ColumnSelection) {
	if !s.Star {
		p.identList(s.Columns)
		return
	}
	p.s("*")
	if len(s.Except) > 0 {
		p.s(" EXCEPT ")
		p.identList(s.Except)
	}
}

func (p *printer) insertInto(n *InsertInto) {
	p.s("INSERT INTO ")
	if n.Once {
		p.s("ONCE ")
	}
	p.dotted(n.Target)
	p.s(" BY NAME ")
	p.query(n.Query)
}

// ---------------------------------------------------------------------------
// Queries

func (p *printer) query(q *Query) {
	if len(q.With) > 0 {
		p.s("WITH ")
		for i, c := range q.With {
			if i > 0 {
				p.s(", ")
			}
			p.cte(c)
		}
		p.s(" ")
	}
	p.setExpr(q.Body, false)
	if q.OrderBy != nil {
		p.s(" ")
		p.orderBy(q.OrderBy)
	}
	if q.Limit != nil {
		p.s(" LIMIT ")
		p.expr(q.Limit.Count, 0)
	}
}

func (p *printer) cte(c *CTE) {
	p.ident(c.Name.Name)
	if len(c.Columns) > 0 {
		p.s(" ")
		p.identList(c.Columns)
	}
	p.s(" AS (")
	p.query(c.Query)
	p.s(")")
}

func (p *printer) orderBy(o *OrderBy) {
	p.s("ORDER BY ")
	for i, it := range o.Items {
		if i > 0 {
			p.s(", ")
		}
		p.orderItem(it)
	}
}

func (p *printer) orderItem(it *OrderItem) {
	p.expr(it.Expr, 0)
	if it.Desc {
		p.s(" DESC")
	}
	switch it.Nulls {
	case NullsFirst:
		p.s(" NULLS FIRST")
	case NullsLast:
		p.s(" NULLS LAST")
	}
}

// setExpr prints a query body. paren asks for parentheses around a set
// operation or a nested query, as needed on the right of UNION.
func (p *printer) setExpr(s SetExpr, paren bool) {
	switch s := s.(type) {
	case *Select:
		p.selectBlock(s)
	case *SetOp:
		if paren {
			p.s("(")
		}
		p.setExpr(s.Left, false)
		p.s(" UNION ")
		if s.All {
			p.s("ALL ")
		}
		p.setExpr(s.Right, true)
		if paren {
			p.s(")")
		}
	case *Query:
		p.s("(")
		p.query(s)
		p.s(")")
	}
}

func (p *printer) selectBlock(s *Select) {
	p.s("SELECT ")
	if s.Distinct {
		p.s("DISTINCT ")
	}
	for i, it := range s.Items {
		if i > 0 {
			p.s(", ")
		}
		p.selectItem(it)
	}
	if s.From != nil {
		p.s(" FROM ")
		p.tableRef(s.From, false)
	}
	for _, view := range s.Lateral {
		p.s(" LATERAL VIEW ")
		if view.Outer {
			p.s("OUTER ")
		}
		p.expr(view.Call, 0)
		if view.Table != nil {
			p.s(" ")
			p.ident(view.Table.Name)
		}
		for index, column := range view.Columns {
			if index == 0 {
				p.s(" AS ")
			} else {
				p.s(", ")
			}
			p.ident(column.Name)
		}
	}
	if s.Where != nil {
		p.s(" WHERE ")
		p.expr(s.Where, 0)
	}
	if s.GroupByAll {
		p.s(" GROUP BY ALL")
	} else if len(s.GroupBy) > 0 {
		p.s(" GROUP BY ")
		p.exprList(s.GroupBy)
	}
	if s.Having != nil {
		p.s(" HAVING ")
		p.expr(s.Having, 0)
	}
	if s.Qualify != nil {
		p.s(" QUALIFY ")
		p.expr(s.Qualify, 0)
	}
}

func (p *printer) selectItem(it *SelectItem) {
	p.expr(it.Expr, 0)
	if it.Alias != nil {
		p.s(" AS ")
		p.ident(it.Alias.Name)
	}
}

func (p *printer) alias(a *Ident) {
	if a != nil {
		p.s(" AS ")
		p.ident(a.Name)
	}
}

// tableRef prints a FROM item. paren asks for parentheses around a join, as
// needed on the right side of another join.
func (p *printer) tableRef(t TableRef, paren bool) {
	switch t := t.(type) {
	case *TableName:
		if t.Stream {
			p.s("STREAM(")
			p.dotted(t.Name)
			p.s(")")
		} else {
			p.dotted(t.Name)
		}
		if t.Travel != nil {
			p.s(" AT (")
			p.s(t.Travel.Kind)
			p.s(" => ")
			p.expr(t.Travel.Value, 0)
			p.s(")")
		}
		p.alias(t.Alias)
	case *TableFunc:
		if t.Stream {
			p.s("STREAM ")
		}
		p.ident(t.Name) // in FROM, left and right are not names
		p.s("(")
		p.exprList(t.Args)
		p.s(")")
		p.alias(t.Alias)
	case *Subquery:
		p.s("(")
		p.query(t.Query)
		p.s(")")
		p.alias(t.Alias)
	case *Join:
		if paren {
			p.s("(")
		}
		p.tableRef(t.Left, false)
		p.s(" ")
		p.s(t.Type.String())
		p.s(" ")
		p.tableRef(t.Right, true)
		if t.On != nil {
			p.s(" ON ")
			p.expr(t.On, 0)
		} else if len(t.Using) > 0 {
			p.s(" USING ")
			p.identList(t.Using)
		}
		if paren {
			p.s(")")
		}
	}
}

// funcName prints a function name. Names are stored in lower case. LEFT and
// RIGHT are reserved, but the parser reads them as function names before
// "(", so they print bare; any other name is quoted when needed.
func (p *printer) funcName(name string) {
	if name == "left" || name == "right" {
		p.s(name)
		return
	}
	p.ident(name)
}

// ---------------------------------------------------------------------------
// Expressions

// precOf returns the binding strength of an expression, for parentheses.
func precOf(e Expr) int {
	switch e := e.(type) {
	case *Binary:
		return e.Op.Precedence()
	case *Unary:
		if e.Op == OpNot {
			return PrecNot
		}
		return PrecUnary
	case *IsNull, *InList, *InSubquery, *Between, *Like:
		return PrecCompare
	}
	return PrecAtom
}

// expr prints e, in parentheses if it binds less tightly than min.
func (p *printer) expr(e Expr, min int) {
	if precOf(e) < min {
		p.s("(")
		p.expr(e, 0)
		p.s(")")
		return
	}
	switch e := e.(type) {
	case *Subquery:
		p.tableRef(e, false)
	case *ColumnRef:
		p.dotted(e.Parts)
	case *Subscript:
		p.expr(e.Collection, PrecAtom)
		p.s("[")
		p.expr(e.Index, 0)
		p.s("]")
	case *FieldAccess:
		if _, column := e.Struct.(*ColumnRef); column {
			// (a).b: without the parentheses it would read as a
			// two-part column reference.
			p.s("(")
			p.expr(e.Struct, 0)
			p.s(")")
		} else {
			p.expr(e.Struct, PrecAtom)
		}
		p.s(".")
		p.dotted([]*Ident{e.Name})
	case *Star:
		if len(e.Qualifier) > 0 {
			p.dotted(e.Qualifier)
			p.s(".")
		}
		p.s("*")
		if len(e.Except) > 0 {
			p.s(" EXCEPT (")
			for i, c := range e.Except {
				if i > 0 {
					p.s(", ")
				}
				p.dotted(c.Parts)
			}
			p.s(")")
		}
	case *Literal:
		p.literal(e)
	case *Unary:
		if e.Op == OpNot {
			p.s("NOT ")
			p.expr(e.X, PrecCompare)
			return
		}
		p.s(e.Op.String())
		var sub printer
		sub.expr(e.X, PrecUnary)
		x := sub.b.String()
		// "- -x" must not become "--x", which starts a comment.
		if e.Op == OpNeg && strings.HasPrefix(x, "-") {
			p.s(" ")
		}
		p.s(x)
	case *Binary:
		prec := e.Op.Precedence()
		p.expr(e.X, prec)
		p.s(" ")
		p.s(e.Op.String())
		p.s(" ")
		p.expr(e.Y, prec+1)
	case *IsNull:
		p.expr(e.X, PrecCompare)
		if e.Not {
			p.s(" IS NOT NULL")
		} else {
			p.s(" IS NULL")
		}
	case *InList:
		p.expr(e.X, PrecCompare)
		p.not(e.Not)
		p.s(" IN (")
		p.exprList(e.List)
		p.s(")")
	case *InSubquery:
		p.expr(e.Value, PrecCompare)
		p.not(e.Not)
		p.s(" IN (")
		p.query(e.Query)
		p.s(")")
	case *Exists:
		p.s("EXISTS (")
		p.query(e.Query)
		p.s(")")
	case *Between:
		p.expr(e.X, PrecCompare)
		p.not(e.Not)
		p.s(" BETWEEN ")
		p.expr(e.Lo, PrecBitOr)
		p.s(" AND ")
		p.expr(e.Hi, PrecBitOr)
	case *Like:
		p.expr(e.X, PrecCompare)
		p.not(e.Not)
		p.s(" ")
		p.s(e.Op.String())
		p.s(" ")
		p.expr(e.Pattern, PrecBitOr)
		if e.Escape != nil {
			p.s(" ESCAPE ")
			p.literal(e.Escape)
		}
	case *Case:
		p.s("CASE")
		if e.Operand != nil {
			p.s(" ")
			p.expr(e.Operand, 0)
		}
		for _, w := range e.Whens {
			p.s(" ")
			p.when(w)
		}
		if e.Else != nil {
			p.s(" ELSE ")
			p.expr(e.Else, 0)
		}
		p.s(" END")
	case *Cast:
		if e.Try {
			p.s("try_cast(")
		} else {
			p.s("CAST(")
		}
		p.expr(e.X, 0)
		p.s(" AS ")
		p.dataType(e.Type)
		p.s(")")
	case *FuncCall:
		if mode, ok := trimModes[e.Name]; ok && len(e.Args) == 2 && !e.Distinct && !isNamed(e.Args[0]) && !isNamed(e.Args[1]) {
			// trim(s, c) is printed in the SQL-standard form that Databricks
			// documents: trim(BOTH c FROM s).
			p.s("trim(")
			p.s(mode)
			p.s(" ")
			p.expr(e.Args[1], 0)
			p.s(" FROM ")
			p.expr(e.Args[0], 0)
			p.s(")")
			return
		}
		p.funcName(e.Name)
		p.s("(")
		if e.Star {
			p.s("*")
		} else {
			if e.Distinct {
				p.s("DISTINCT ")
			}
			p.exprList(e.Args)
		}
		p.s(")")
		if e.Over != nil {
			p.window(e.Over)
		}
	case *NamedArg:
		p.ident(e.Name.Name)
		p.s(" => ")
		p.expr(e.Value, 0)
	default:
		panic("ast.String: unexpected expression type " + typeName(e))
	}
}

// window prints the OVER clause of a window function.
func (printer *printer) window(window *Window) {
	printer.s(" OVER (")
	if len(window.PartitionBy) > 0 {
		printer.s("PARTITION BY ")
		printer.exprList(window.PartitionBy)
	}
	if len(window.OrderBy) > 0 {
		if len(window.PartitionBy) > 0 {
			printer.s(" ")
		}
		printer.s("ORDER BY ")
		for index, item := range window.OrderBy {
			if index > 0 {
				printer.s(", ")
			}
			printer.orderItem(item)
		}
	}
	printer.s(")")
}

// createView prints CREATE TEMPORARY VIEW.
func (printer *printer) createView(view *CreateView) {
	printer.s("CREATE TEMPORARY VIEW ")
	printer.dotted(view.Name)
	if len(view.Columns) > 0 {
		printer.s(" ")
		printer.identList(view.Columns)
	}
	if view.Comment != nil {
		printer.s(" COMMENT ")
		printer.literal(view.Comment)
	}
	printer.s(" AS ")
	printer.query(view.Query)
}

func isNamed(e Expr) bool {
	_, ok := e.(*NamedArg)
	return ok
}

var trimModes = map[string]string{"trim": "BOTH", "ltrim": "LEADING", "rtrim": "TRAILING"}

func (p *printer) not(not bool) {
	if not {
		p.s(" NOT")
	}
}

func (p *printer) exprList(list []Expr) {
	for i, e := range list {
		if i > 0 {
			p.s(", ")
		}
		p.expr(e, 0)
	}
}

func (p *printer) when(w *When) {
	p.s("WHEN ")
	p.expr(w.Cond, 0)
	p.s(" THEN ")
	p.expr(w.Result, 0)
}

func (p *printer) dataType(t *DataType) {
	p.s(t.Name)
	switch {
	case len(t.Params) > 0:
		p.s("(")
		for i, n := range t.Params {
			if i > 0 {
				p.s(", ")
			}
			p.s(strconv.Itoa(n))
		}
		p.s(")")
	case t.Name == "STRUCT":
		p.s("<")
		for i, f := range t.Fields {
			if i > 0 {
				p.s(", ")
			}
			p.ident(f.Name.Name)
			p.s(": ")
			p.dataType(f.Type)
		}
		p.s(">")
	case len(t.Elem) > 0:
		p.s("<")
		for i, e := range t.Elem {
			if i > 0 {
				p.s(", ")
			}
			p.dataType(e)
		}
		p.s(">")
	}
}

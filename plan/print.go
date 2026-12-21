package plan

import (
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/uhstray-io/stream/row"
)

// The String methods print canonical SQL: fully parenthesized, upper-case
// keywords, lower-case function names (aliases resolved), and identifiers
// quoted with backticks only when needed. Equal expressions print equally,
// whatever the front end or formatting they came from.

func lower(s string) string { return strings.ToLower(s) }

func timeOf(x any) (time.Time, bool) {
	t, ok := x.(time.Time)
	return t, ok
}

// quoteIdent returns name, in backticks if it is not a plain identifier.
func quoteIdent(name string) string {
	plain := name != ""
	for i, r := range name {
		if !(r == '_' || unicode.IsLetter(r) || (i > 0 && unicode.IsDigit(r))) {
			plain = false
			break
		}
	}
	if plain && !reserved[strings.ToUpper(name)] {
		return name
	}
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

var reserved = map[string]bool{
	"SELECT": true, "FROM": true, "WHERE": true, "AND": true, "OR": true, "NOT": true, "NULL": true,
	"TRUE": true, "FALSE": true, "AS": true, "CASE": true, "WHEN": true, "THEN": true, "ELSE": true,
	"END": true, "IN": true, "IS": true, "LIKE": true, "BETWEEN": true, "JOIN": true, "ON": true,
	"GROUP": true, "BY": true, "UNION": true, "ALL": true, "DISTINCT": true, "CAST": true,
}

// quoteString returns s as a SQL string literal.
func quoteString(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// sqlType returns the SQL type name of a kind.
func sqlType(k row.Kind) string {
	switch k {
	case row.KindNull:
		return "VOID"
	case row.KindBool:
		return "BOOLEAN"
	case row.KindInt:
		return "BIGINT"
	case row.KindFloat:
		return "DOUBLE"
	case row.KindString:
		return "STRING"
	case row.KindBytes:
		return "BINARY"
	case row.KindTimestamp:
		return "TIMESTAMP"
	case row.KindDate:
		return "DATE"
	case row.KindDecimal:
		return "DECIMAL"
	}
	return strings.ToUpper(k.String())
}

// literal returns the SQL text of a value.
func literal(v row.Value) string {
	switch v.Kind() {
	case row.KindNull:
		return "NULL"
	case row.KindBool:
		if v.Bool() {
			return "TRUE"
		}
		return "FALSE"
	case row.KindInt:
		return strconv.FormatInt(v.Int(), 10)
	case row.KindFloat:
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return "CAST(" + quoteString(v.String()) + " AS DOUBLE)"
		}
		return v.String()
	case row.KindString:
		return quoteString(v.Str())
	case row.KindBytes:
		return "X'" + hex.EncodeToString([]byte(v.Str())) + "'"
	case row.KindTimestamp:
		return "TIMESTAMP " + quoteString(v.String())
	case row.KindDate:
		return "DATE " + quoteString(v.String())
	case row.KindDecimal:
		// SQL reads digits with a point as a DECIMAL with that scale. A
		// whole number needs a CAST, or it would be read as a BIGINT.
		if _, _, scale := v.Decimal(); scale > 0 {
			return v.String()
		}
		return "CAST(" + v.String() + " AS " + literalType(v).String() + ")"
	}
	return "NULL"
}

func joinExprs(es []Expr) string {
	parts := make([]string, len(es))
	for i, e := range es {
		parts[i] = str(e)
	}
	return strings.Join(parts, ", ")
}

func str(e Expr) string {
	if e == nil {
		return "NULL"
	}
	return e.String()
}

// String implements Expr.
func (c Col) String() string {
	if c.Table != "" {
		return quoteIdent(c.Table) + "." + quoteIdent(c.Name)
	}
	return quoteIdent(c.Name)
}

// String implements Expr.
func (l Lit) String() string { return literal(l.Value) }

// String implements Expr.
func (c Call) String() string { return canonicalFunc(c.Name) + "(" + joinExprs(c.Args) + ")" }

// String implements Expr.
func (c Cast) String() string {
	if c.To.Nested() {
		if target, err := row.ParseType(c.Nested); err == nil && target.Kind == c.To {
			return "CAST(" + str(c.X) + " AS " + target.SQL() + ")"
		}
	}
	if c.To == row.KindDecimal {
		return "CAST(" + str(c.X) + " AS " + decimalType{precision: c.Precision, scale: c.Scale}.String() + ")"
	}
	return "CAST(" + str(c.X) + " AS " + sqlType(c.To) + ")"
}

// String implements Expr.
func (c Case) String() string {
	var b strings.Builder
	b.WriteString("CASE")
	if c.Operand != nil {
		b.WriteString(" " + c.Operand.String())
	}
	for _, w := range c.Whens {
		b.WriteString(" WHEN " + str(w.Cond) + " THEN " + str(w.Then))
	}
	if c.Else != nil {
		b.WriteString(" ELSE " + c.Else.String())
	}
	b.WriteString(" END")
	return b.String()
}

// String implements Expr.
func (u Unary) String() string {
	switch u.Op {
	case OpIsNull, OpIsNotNull:
		return "(" + str(u.X) + " " + u.Op.String() + ")"
	case OpNeg:
		return "(-" + str(u.X) + ")"
	}
	return "(" + u.Op.String() + " " + str(u.X) + ")"
}

// String implements Expr.
func (b Binary) String() string { return "(" + str(b.L) + " " + b.Op.String() + " " + str(b.R) + ")" }

// String implements Expr.
func (in In) String() string {
	not := ""
	if in.Not {
		not = "NOT "
	}
	return "(" + str(in.X) + " " + not + "IN (" + joinExprs(in.List) + "))"
}

// String implements Expr.
func (b Between) String() string {
	not := ""
	if b.Not {
		not = "NOT "
	}
	return "(" + str(b.X) + " " + not + "BETWEEN " + str(b.Lo) + " AND " + str(b.Hi) + ")"
}

// String implements Expr.
func (l Like) String() string {
	op := "LIKE"
	if l.Fold {
		op = "ILIKE"
	}
	if l.Not {
		op = "NOT " + op
	}
	return "(" + str(l.X) + " " + op + " " + str(l.Pattern) + ")"
}

// String implements Expr.
func (u UDF) String() string {
	name := "udf"
	if u.Fn != nil {
		name = u.Fn.Name
	}
	return quoteIdent(name) + "(" + joinExprs(u.Args) + ")"
}

// String returns the item as a SELECT-list entry.
func (it Item) String() string {
	if it.Star {
		s := "*"
		if it.Table != "" {
			s = quoteIdent(it.Table) + ".*"
		}
		if len(it.Except) > 0 {
			names := make([]string, len(it.Except))
			for i, n := range it.Except {
				names[i] = quoteIdent(n)
			}
			s += " EXCEPT (" + strings.Join(names, ", ") + ")"
		}
		if len(it.Replace) > 0 {
			parts := make([]string, len(it.Replace))
			for i, r := range it.Replace {
				parts[i] = str(r.Expr) + " AS " + quoteIdent(r.Name)
			}
			s += " REPLACE (" + strings.Join(parts, ", ") + ")"
		}
		if len(it.Rename) > 0 {
			parts := make([]string, len(it.Rename))
			for i, r := range it.Rename {
				parts[i] = quoteIdent(r.From) + " AS " + quoteIdent(r.To)
			}
			s += " RENAME (" + strings.Join(parts, ", ") + ")"
		}
		return s
	}
	s := str(it.Expr)
	if it.Table != "" {
		s += " " + quoteIdent(it.Table)
	}
	if len(it.Generated) > 0 {
		names := make([]string, len(it.Generated))
		for index, name := range it.Generated {
			names[index] = quoteIdent(name)
		}
		s += " AS (" + strings.Join(names, ", ") + ")"
	}
	if it.Name != "" {
		s += " AS " + quoteIdent(it.Name)
	}
	return s
}

// String returns the aggregate call, such as count(DISTINCT x) AS n.
func (a Agg) String() string {
	s := a.call()
	if a.Name != "" {
		s += " AS " + quoteIdent(a.Name)
	}
	return s
}

func (a Agg) call() string {
	args := joinExprs(a.Args)
	if a.Func == AggCount && len(a.Args) == 0 {
		args = "*"
	}
	if a.Distinct {
		args = "DISTINCT " + args
	}
	return a.Func.String() + "(" + args + ")"
}

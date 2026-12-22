package parser

import (
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/token"
)

var exprCandidates = []string{"NULL", "TRUE", "FALSE", "CASE", "CAST", "NOT"}

func (p *parser) parseExpr() ast.Expr { return p.parseBinary(ast.PrecOr) }

// binaryOp returns the binary operator at token t, if t is one.
func binaryOp(t token.Token) (ast.BinaryOp, bool) {
	switch t.Kind {
	case token.Punct:
		switch t.Text {
		case "=", "==":
			return ast.OpEq, true
		case "<>", "!=":
			return ast.OpNe, true
		case "<":
			return ast.OpLt, true
		case "<=":
			return ast.OpLe, true
		case ">":
			return ast.OpGt, true
		case ">=":
			return ast.OpGe, true
		case "<=>":
			return ast.OpNullSafeEq, true
		case "|":
			return ast.OpBitOr, true
		case "^":
			return ast.OpBitXor, true
		case "&":
			return ast.OpBitAnd, true
		case "+":
			return ast.OpAdd, true
		case "-":
			return ast.OpSub, true
		case "||":
			return ast.OpConcat, true
		case "*":
			return ast.OpMul, true
		case "/":
			return ast.OpDiv, true
		case "%":
			return ast.OpMod, true
		}
	case token.Word:
		switch {
		case t.Is("OR"):
			return ast.OpOr, true
		case t.Is("AND"):
			return ast.OpAnd, true
		case t.Is("DIV"):
			return ast.OpIntDiv, true
		}
	}
	return 0, false
}

// isPredicateStart reports whether the current token starts a postfix
// predicate: IS, IN, BETWEEN, LIKE, ILIKE, RLIKE, or NOT before one of the
// last four.
func (p *parser) isPredicateStart() bool {
	t := p.tok()
	if t.Is("NOT") {
		t = p.peek(1)
		return t.Is("IN") || t.Is("BETWEEN") || t.Is("LIKE") || t.Is("ILIKE") || t.Is("RLIKE")
	}
	return t.Is("IS") || t.Is("IN") || t.Is("BETWEEN") || t.Is("LIKE") || t.Is("ILIKE") || t.Is("RLIKE")
}

// parseBinary parses an expression whose operators bind at least as tightly
// as min (precedence climbing). All binary operators are left-associative.
func (p *parser) parseBinary(min int) ast.Expr {
	p.enter()
	defer p.leave()
	left := p.parsePrefix()
	for {
		if min <= ast.PrecCompare && p.isPredicateStart() {
			left = p.parsePredicate(left)
			continue
		}
		t := p.tok()
		op, ok := binaryOp(t)
		if !ok || op.Precedence() < min {
			return left
		}
		p.next()
		right := p.parseBinary(op.Precedence() + 1)
		left = &ast.Binary{OpPos: t.Pos, Op: op, X: left, Y: right}
	}
}

func (p *parser) parsePredicate(x ast.Expr) ast.Expr {
	if p.isKw("IS") {
		p.next()
		not := p.acceptKw("NOT")
		if !p.isKw("NULL") {
			t := p.tok()
			if t.Is("TRUE") || t.Is("FALSE") || t.Is("DISTINCT") || t.Is("UNKNOWN") {
				p.failAt(t, "IS "+strings.ToUpper(t.Text)+" is not supported", "use = TRUE, = FALSE, IS NULL or <=>")
			}
			p.errExpected("NULL", "NULL")
		}
		p.next()
		return &ast.IsNull{X: x, Not: not}
	}
	not := p.acceptKw("NOT")
	t := p.next()
	switch {
	case t.Is("IN"):
		lp := p.expectPunct("(")
		if p.isKw("SELECT") || p.isKw("WITH") {
			test := &ast.InSubquery{Value: x, Not: not, Lparen: lp.Pos, Query: p.parseQuery()}
			p.expectPunct(")")
			return test
		}
		if p.isPunct(")") {
			p.failAt(lp, "IN needs at least one value", "")
		}
		in := &ast.InList{X: x, Not: not}
		for {
			in.List = append(in.List, p.parseExpr())
			if !p.acceptPunct(",") {
				break
			}
		}
		p.expectPunct(")")
		return in
	case t.Is("BETWEEN"):
		b := &ast.Between{X: x, Not: not}
		b.Lo = p.parseBinary(ast.PrecBitOr)
		p.expectKw("AND")
		b.Hi = p.parseBinary(ast.PrecBitOr)
		return b
	default: // LIKE, ILIKE, RLIKE
		l := &ast.Like{X: x, Not: not, Op: ast.OpLike}
		switch {
		case t.Is("ILIKE"):
			l.Op = ast.OpILike
		case t.Is("RLIKE"):
			l.Op = ast.OpRLike
		}
		if p.isKw("ANY") || p.isKw("ALL") || p.isKw("SOME") {
			p.failAt(p.tok(), "LIKE "+strings.ToUpper(p.tok().Text)+" is not supported", "")
		}
		l.Pattern = p.parseBinary(ast.PrecBitOr)
		if p.isKw("ESCAPE") && l.Op != ast.OpRLike {
			p.next()
			l.Escape = p.parseStringLit("escape character string")
		}
		return l
	}
}

// parsePrefix parses a unary operation, or a primary expression with its
// postfix casts.
func (p *parser) parsePrefix() ast.Expr {
	t := p.tok()
	switch {
	case t.Is("NOT"):
		p.next()
		return &ast.Unary{OpPos: t.Pos, Op: ast.OpNot, X: p.parseBinary(ast.PrecCompare)}
	case t.IsPunct("-"), t.IsPunct("+"), t.IsPunct("~"):
		p.next()
		op := map[string]ast.UnaryOp{"-": ast.OpNeg, "+": ast.OpPlus, "~": ast.OpBitNot}[t.Text]
		return &ast.Unary{OpPos: t.Pos, Op: op, X: p.parseBinary(ast.PrecUnary)}
	}
	x := p.parsePrimary()
	for {
		switch {
		case p.isPunct("::"):
			p.next()
			x = &ast.Cast{CastPos: x.Pos(), X: x, Type: p.parseType()}
		case p.isPunct("["):
			lbrack := p.next()
			index := p.parseExpr()
			p.expectPunct("]")
			x = &ast.Subscript{Collection: x, Lbrack: lbrack.Pos, Index: index}
		case p.isPunct(".") && (p.peek(1).Kind == token.Word || p.peek(1).Kind == token.QuotedIdent):
			// After a column reference this is (col).field: parseColumnRef
			// takes the dotted parts of a reference itself.
			p.next()
			x = &ast.FieldAccess{Struct: x, Name: p.parseNamePart("field name")}
		case p.isPunct(":") && (p.peek(1).Kind == token.Word || p.peek(1).Kind == token.QuotedIdent):
			p.failAt(p.tok(), "the : JSON path operator is not supported", "use get_json_object(column, '$.path'), or from_json(column, 'a INT, ...').a")
		default:
			return x
		}
	}
}

func (p *parser) parsePrimary() ast.Expr {
	t := p.tok()
	switch t.Kind {
	case token.Number:
		return p.parseNumber()
	case token.String:
		p.next()
		return &ast.Literal{ValuePos: t.Pos, Kind: ast.LitString, Value: t.Text}
	case token.Punct:
		switch t.Text {
		case "(":
			if p.peek(1).Is("SELECT") || p.peek(1).Is("WITH") {
				p.next()
				scalar := &ast.Subquery{Lparen: t.Pos, Query: p.parseQuery()}
				p.expectPunct(")")
				return scalar
			}
			p.next()
			x := p.parseExpr()
			if p.isPunct(",") {
				p.failAt(p.tok(), "row values such as (a, b) are not supported", "")
			}
			p.expectPunct(")")
			return x
		case "*":
			p.failAt(t, "* is only allowed in a select list and in count(*)", "")
		}
	case token.QuotedIdent:
		if p.peek(1).IsPunct("(") {
			return p.parseCall()
		}
		return p.parseColumnRef()
	case token.Word:
		return p.parseWordExpr()
	}
	p.errExpected("an expression", exprCandidates...)
	return nil
}

// parseWordExpr parses an expression that starts with a word: a keyword
// literal, CASE, CAST, a typed literal, a function call or a column.
func (p *parser) parseWordExpr() ast.Expr {
	t := p.tok()
	nx := p.peek(1)
	switch {
	case t.Is("NULL"):
		p.next()
		return &ast.Literal{ValuePos: t.Pos, Kind: ast.LitNull, Value: "NULL"}
	case t.Is("TRUE"), t.Is("FALSE"):
		p.next()
		return &ast.Literal{ValuePos: t.Pos, Kind: ast.LitBool, Value: strings.ToUpper(t.Text)}
	case t.Is("CASE"):
		return p.parseCase()
	case t.Is("CAST"), t.Is("TRY_CAST") && nx.IsPunct("("):
		return p.parseCast()
	case nx.Kind == token.String && (t.Is("DATE") || t.Is("TIMESTAMP") || t.Is("TIMESTAMP_NTZ") || t.Is("TIMESTAMP_LTZ")):
		p.next()
		p.next()
		kind := ast.LitTimestamp
		switch {
		case t.Is("DATE"):
			kind = ast.LitDate
		case t.Is("TIMESTAMP_NTZ"):
			kind = ast.LitTimestampNTZ
		}
		return &ast.Literal{ValuePos: t.Pos, Kind: kind, Value: nx.Text}
	case t.Is("INTERVAL") && (nx.Kind == token.String || nx.Kind == token.Number):
		return p.parseInterval()
	case t.Is("EXISTS") && nx.IsPunct("(") && (p.peek(2).Is("SELECT") || p.peek(2).Is("WITH")):
		p.next()
		p.next()
		exists := &ast.Exists{ExistsPos: t.Pos, Query: p.parseQuery()}
		p.expectPunct(")")
		return exists
	case (t.Is("CURRENT_DATE") || t.Is("CURRENT_TIMESTAMP")) && !nx.IsPunct("("):
		p.next()
		return &ast.FuncCall{NamePos: t.Pos, Name: strings.ToLower(t.Text)}
	case nx.IsPunct("("):
		if token.IsReserved(t.Text) && !t.Is("LEFT") && !t.Is("RIGHT") {
			p.errExpected("an expression", exprCandidates...)
		}
		return p.parseCall()
	case token.IsReserved(t.Text):
		p.errExpected("an expression", exprCandidates...)
	}
	return p.parseColumnRef()
}

func (p *parser) parseColumnRef() ast.Expr {
	t := p.next()
	c := &ast.ColumnRef{Parts: []*ast.Ident{{NamePos: t.Pos, Name: t.Text}}}
	for p.isPunct(".") {
		if p.peek(1).IsPunct("*") {
			p.failAt(p.peek(1), "t.* is only allowed in a select list", "")
		}
		p.next()
		c.Parts = append(c.Parts, p.parseNamePart("column or field name"))
	}
	return c
}

// parseNumber parses a numeric literal and puts it in canonical form.
func (p *parser) parseNumber() *ast.Literal {
	t := p.next()
	up := strings.ToUpper(t.Text)
	suffix := ""
	switch {
	case strings.HasSuffix(up, "BD"):
		suffix = "BD"
	case strings.ContainsAny(up[len(up)-1:], "LSYDF"):
		suffix = up[len(up)-1:]
	}
	body := up[:len(up)-len(suffix)]
	mant, exp, hasExp := strings.Cut(body, "E")
	intPart, frac, hasDot := strings.Cut(mant, ".")
	intPart = strings.TrimLeft(intPart, "0")
	if intPart == "" {
		intPart = "0"
	}
	var b strings.Builder
	b.WriteString(intPart)
	if hasDot {
		b.WriteByte('.')
		b.WriteString(frac)
	}
	if hasExp {
		b.WriteByte('E')
		neg := strings.HasPrefix(exp, "-")
		exp = strings.TrimLeft(exp, "+-")
		exp = strings.TrimLeft(exp, "0")
		if exp == "" {
			exp = "0"
		}
		if neg && exp != "0" {
			b.WriteByte('-')
		}
		b.WriteString(exp)
	}
	b.WriteString(suffix)

	kind := ast.LitInt
	switch suffix {
	case "BD":
		kind = ast.LitDecimal
	case "D", "F":
		kind = ast.LitFloat
	case "L", "S", "Y":
		if hasDot || hasExp {
			p.failAt(t, "invalid number "+t.Text+": the "+suffix+" suffix needs an integer", "")
		}
	default:
		switch {
		case hasExp:
			kind = ast.LitFloat
		case hasDot:
			kind = ast.LitDecimal
		}
	}
	return &ast.Literal{ValuePos: t.Pos, Kind: kind, Value: b.String()}
}

func (p *parser) parseCase() ast.Expr {
	t := p.expectKw("CASE")
	c := &ast.Case{Case: t.Pos}
	if p.isKw("END") {
		p.errExpected("WHEN", "WHEN")
	}
	if !p.isKw("WHEN") {
		c.Operand = p.parseExpr()
	}
	for p.isKw("WHEN") {
		w := p.next()
		cond := p.parseExpr()
		p.expectKw("THEN")
		c.Whens = append(c.Whens, &ast.When{When: w.Pos, Cond: cond, Result: p.parseExpr()})
	}
	if len(c.Whens) == 0 {
		p.errExpected("WHEN", "WHEN")
	}
	if p.acceptKw("ELSE") {
		c.Else = p.parseExpr()
	}
	if !p.isKw("END") {
		p.errExpected("END", "END", "WHEN", "ELSE")
	}
	p.next()
	return c
}

func (p *parser) parseCast() ast.Expr {
	t := p.next()
	c := &ast.Cast{CastPos: t.Pos, Try: t.Is("TRY_CAST")}
	p.expectPunct("(")
	c.X = p.parseExpr()
	p.expectKw("AS")
	c.Type = p.parseType()
	p.expectPunct(")")
	return c
}

// parseCall parses a function call. The name is the current token and the
// next token is "(".
func (p *parser) parseCall() ast.Expr {
	t := p.next()
	name := strings.ToLower(t.Text)
	p.expectPunct("(")
	f := &ast.FuncCall{NamePos: t.Pos, Name: name}
	switch {
	case p.isPunct("*"):
		star := p.next()
		if name != "count" {
			p.failAt(star, name+"(*) is not valid; only count(*) takes *", "")
		}
		f.Star = true
	case p.isPunct(")"):
	case t.Kind == token.Word && name == "extract":
		return p.finishCall(p.parseExtract(f))
	case t.Kind == token.Word && name == "trim" && p.hasFromBeforeClose():
		return p.finishCall(p.parseTrim(f))
	default:
		if p.acceptKw("DISTINCT") {
			f.Distinct = true
		} else if p.isKw("ALL") && !p.peek(1).IsPunct(")") && !p.peek(1).IsPunct(",") {
			p.next()
		}
		for {
			f.Args = append(f.Args, p.parseArg())
			if (name == "substring" || name == "substr") && len(f.Args) == 1 && p.isKw("FROM") {
				p.next()
				f.Args = append(f.Args, p.parseExpr())
				if p.acceptKw("FOR") {
					f.Args = append(f.Args, p.parseExpr())
				}
				break
			}
			if !p.acceptPunct(",") {
				break
			}
		}
	}
	if !p.isPunct(")") {
		p.errExpected(`"," or ")"`)
	}
	p.next()
	return p.finishCall(f)
}

// hasFromBeforeClose reports whether a FROM keyword appears at this nesting
// level before the closing parenthesis of the current call: the
// trim(chars FROM str) form.
func (p *parser) hasFromBeforeClose() bool {
	depth := 0
	for n := 0; ; n++ {
		t := p.peek(n)
		switch {
		case t.Kind == token.EOF:
			return false
		case t.IsPunct("("):
			depth++
		case t.IsPunct(")"):
			if depth == 0 {
				return false
			}
			depth--
		case depth == 0 && t.Is("FROM"):
			return true
		case depth == 0 && t.IsPunct(","):
			return false
		}
	}
}

// finishCall parses the OVER clause of a window function after a call,
// and rejects the clauses the grammar does not have.
func (p *parser) finishCall(f *ast.FuncCall) ast.Expr {
	switch {
	case p.isKw("OVER"):
		f.Over = p.parseWindow()
	case p.isKw("FILTER") && p.peek(1).IsPunct("("):
		p.failAt(p.tok(), "aggregate FILTER (WHERE ...) is not supported", "use count_if or CASE WHEN inside the aggregate")
	case p.isKw("WITHIN") && p.peek(1).Is("GROUP"):
		p.failAt(p.tok(), "WITHIN GROUP is not supported", "")
	}
	return f
}

// parseWindow parses OVER ([PARTITION BY exprs] [ORDER BY items]).
func (parser *parser) parseWindow() *ast.Window {
	over := parser.next()
	window := &ast.Window{OverPos: over.Pos}
	if !parser.isPunct("(") {
		parser.failAt(parser.tok(), "named windows (OVER name) are not supported", "write the window in the OVER clause: OVER (PARTITION BY k ORDER BY t DESC)")
	}
	parser.next()
	if parser.isKw("PARTITION") || parser.isKw("DISTRIBUTE") {
		parser.next()
		parser.expectKw("BY")
		for {
			window.PartitionBy = append(window.PartitionBy, parser.parseExpr())
			if !parser.acceptPunct(",") {
				break
			}
		}
	}
	if parser.isKw("ORDER") || parser.isKw("SORT") {
		parser.next()
		parser.expectKw("BY")
		for {
			window.OrderBy = append(window.OrderBy, parser.parseOrderItem())
			if !parser.acceptPunct(",") {
				break
			}
		}
	}
	if parser.isKw("ROWS") || parser.isKw("RANGE") {
		parser.failAt(parser.tok(), "window frames ("+strings.ToUpper(parser.tok().Text)+" BETWEEN ...) are not supported", "")
	}
	if !parser.isPunct(")") {
		parser.errExpected(`PARTITION BY, ORDER BY or ")"`, "PARTITION", "ORDER")
	}
	parser.next()
	return window
}

// parseExtract parses "field FROM source)" after "extract(" and returns
// date_part('FIELD', source).
func (p *parser) parseExtract(f *ast.FuncCall) *ast.FuncCall {
	field := p.tok()
	if field.Kind != token.Word && field.Kind != token.String {
		p.errExpected("a date or time field such as YEAR")
	}
	p.next()
	p.expectKw("FROM")
	src := p.parseExpr()
	p.expectPunct(")")
	return &ast.FuncCall{NamePos: f.NamePos, Name: "date_part", Args: []ast.Expr{
		&ast.Literal{ValuePos: field.Pos, Kind: ast.LitString, Value: strings.ToUpper(field.Text)},
		src,
	}}
}

// parseTrim parses the SQL-standard forms after "trim(":
// [BOTH | LEADING | TRAILING] [chars] FROM str. It returns trim, ltrim or
// rtrim with the arguments (str) or (str, chars).
func (p *parser) parseTrim(f *ast.FuncCall) *ast.FuncCall {
	switch {
	case p.acceptKw("LEADING"):
		f.Name = "ltrim"
	case p.acceptKw("TRAILING"):
		f.Name = "rtrim"
	default:
		p.acceptKw("BOTH")
	}
	var chars ast.Expr
	if !p.isKw("FROM") {
		chars = p.parseExpr()
	}
	p.expectKw("FROM")
	f.Args = []ast.Expr{p.parseExpr()}
	if chars != nil {
		f.Args = append(f.Args, chars)
	}
	p.expectPunct(")")
	return f
}

// typeAliases maps accepted type names to canonical names.
var typeAliases = map[string]string{
	"BOOLEAN": "BOOLEAN", "BOOL": "BOOLEAN",
	"TINYINT": "TINYINT", "BYTE": "TINYINT",
	"SMALLINT": "SMALLINT", "SHORT": "SMALLINT",
	"INT": "INT", "INTEGER": "INT",
	"BIGINT": "BIGINT", "LONG": "BIGINT",
	"FLOAT": "FLOAT", "REAL": "FLOAT",
	"DOUBLE":  "DOUBLE",
	"DECIMAL": "DECIMAL", "DEC": "DECIMAL", "NUMERIC": "DECIMAL",
	"STRING": "STRING", "VARCHAR": "VARCHAR", "CHAR": "CHAR",
	"BINARY":    "BINARY",
	"DATE":      "DATE",
	"TIMESTAMP": "TIMESTAMP", "TIMESTAMP_LTZ": "TIMESTAMP",
	"TIMESTAMP_NTZ": "TIMESTAMP_NTZ",
	"ARRAY":         "ARRAY", "MAP": "MAP", "STRUCT": "STRUCT",
	"VOID": "VOID",
}

func typeNames() []string {
	out := make([]string, 0, len(typeAliases))
	for k := range typeAliases {
		out = append(out, k)
	}
	return out
}

// parseType parses a type name such as BIGINT, DECIMAL(10, 2),
// ARRAY<STRING>, MAP<STRING, INT> or STRUCT<a: INT, b STRING>.
func (p *parser) parseType() *ast.DataType {
	p.enter()
	defer p.leave()
	t := p.tok()
	if t.Kind != token.Word {
		p.errExpected("a type name")
	}
	canon, ok := typeAliases[strings.ToUpper(t.Text)]
	if !ok {
		hint := ""
		if s := token.Suggest(t.Text, typeNames()...); s != "" {
			hint = "did you mean " + s + "?"
		}
		p.failAt(t, "unknown type "+strconv.Quote(t.Text), hint)
	}
	p.next()
	dt := &ast.DataType{TypePos: t.Pos, Name: canon}
	switch canon {
	case "DECIMAL":
		dt.Params = []int{10, 0}
		if p.acceptPunct("(") {
			dt.Params[0] = p.parseTypeInt()
			if p.acceptPunct(",") {
				dt.Params[1] = p.parseTypeInt()
			}
			p.expectPunct(")")
			if dt.Params[0] < 1 || dt.Params[0] > 38 || dt.Params[1] > dt.Params[0] {
				p.failAt(t, "invalid DECIMAL precision or scale: precision must be 1 to 38 and scale at most the precision", "")
			}
		}
	case "VARCHAR", "CHAR":
		p.expectPunct("(")
		dt.Params = []int{p.parseTypeInt()}
		p.expectPunct(")")
	case "ARRAY":
		p.expectPunct("<")
		dt.Elem = []*ast.DataType{p.parseType()}
		p.expectPunct(">")
	case "MAP":
		p.expectPunct("<")
		k := p.parseType()
		p.expectPunct(",")
		v := p.parseType()
		p.expectPunct(">")
		dt.Elem = []*ast.DataType{k, v}
	case "STRUCT":
		if p.acceptPunct("<>") { // STRUCT<> lexes as one token
			return dt
		}
		p.expectPunct("<")
		if !p.isPunct(">") {
			for {
				f := &ast.StructField{Name: p.parseNamePart("field name")}
				p.acceptPunct(":")
				f.Type = p.parseType()
				if p.isKw("NOT") || p.isKw("COMMENT") {
					p.failAt(p.tok(), "NOT NULL and COMMENT on struct fields are not supported", "")
				}
				dt.Fields = append(dt.Fields, f)
				if !p.acceptPunct(",") {
					break
				}
			}
		}
		p.expectPunct(">")
	}
	return dt
}

func (p *parser) parseTypeInt() int {
	t := p.tok()
	if t.Kind != token.Number {
		p.errExpected("an integer")
	}
	n, err := strconv.Atoi(t.Text)
	if err != nil || n < 0 || n > 1<<20 {
		p.failAt(t, "invalid type parameter "+t.Text, "")
	}
	p.next()
	return n
}

// parseInterval parses an interval literal: INTERVAL '10 minutes', INTERVAL
// '10' MINUTE or INTERVAL 10 MINUTES. The binder reads the length from
// Value, which is the quoted text, or the number and the unit word.
func (parser *parser) parseInterval() ast.Expr {
	start := parser.next()
	value := parser.next()
	text := value.Text
	if value.Kind == token.Number || isIntervalUnit(parser.tok()) {
		unit := parser.tok()
		if !isIntervalUnit(unit) {
			parser.errExpected("an interval unit such as SECOND, MINUTE, HOUR or DAY", "SECOND", "MINUTE", "HOUR", "DAY")
		}
		parser.next()
		text += " " + strings.ToUpper(unit.Text)
	}
	return &ast.Literal{ValuePos: start.Pos, Kind: ast.LitInterval, Value: text}
}

// isIntervalUnit reports whether t is a unit word of an interval literal.
// Months and years are words too, so that the binder can say why it
// refuses them.
func isIntervalUnit(word token.Token) bool {
	switch strings.ToUpper(word.Text) {
	case "MICROSECOND", "MICROSECONDS", "MILLISECOND", "MILLISECONDS", "SECOND", "SECONDS",
		"MINUTE", "MINUTES", "HOUR", "HOURS", "DAY", "DAYS", "WEEK", "WEEKS",
		"MONTH", "MONTHS", "YEAR", "YEARS":
		return word.Kind != token.String && word.Kind != token.Number
	}
	return false
}

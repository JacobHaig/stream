// Package parser parses SQL pipeline definitions into the syntax tree of
// package ast.
//
// It is a hand-written recursive-descent parser. Expressions are parsed by
// precedence climbing; the levels are listed in ast.BinaryOp.Precedence.
// The grammar is the Databricks pipeline subset described in package ast and
// in plans/development/2026-12-07-dynamic-rows-and-sql.md §4.5.
//
// Entry points:
//
//	ParseFile(name, src)       a .sql file: statements separated by ";"
//	ParseQuery(name, src)      one query (for p.SQL(name, query))
//	ParseExpr(name, src)       one expression (for SQL fragments in Go: Where("..."))
//	ParseSelectItem(name, src) one select-list item ("lower(page) AS page", "* EXCEPT (x)")
//
// Every error is a *token.Error with the file name, line and column, the
// source line with a caret, and, when a word looks like a misspelled keyword,
// a suggestion.
package parser

import (
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/lexer"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// maxDepth bounds the nesting of expressions, queries and FROM items, so
// that hostile input cannot exhaust the stack.
const maxDepth = 400

// ParseFile parses a file of statements separated by semicolons. Empty
// statements are allowed. name is used in error messages.
func ParseFile(name, src string) (f *ast.File, err error) {
	p, err := newParser(name, src)
	if err != nil {
		return nil, err
	}
	defer p.recover(&err)
	f = &ast.File{Name: name, Src: src}
	for {
		for p.acceptPunct(";") {
		}
		if p.tok().Kind == token.EOF {
			break
		}
		f.Statements = append(f.Statements, p.parseStatement())
		if p.acceptPunct(";") {
			continue
		}
		if p.tok().Kind != token.EOF {
			p.errExpected(`";" or end of input`, statementEndWords...)
		}
	}
	return f, nil
}

// ParseQuery parses a single query, such as "SELECT a FROM t WHERE b > 1".
// A trailing semicolon is allowed.
func ParseQuery(name, src string) (q *ast.Query, err error) {
	p, err := newParser(name, src)
	if err != nil {
		return nil, err
	}
	defer p.recover(&err)
	q = p.parseQuery()
	p.acceptPunct(";")
	p.expectEOF()
	return q, nil
}

// ParseExpr parses a single scalar expression, such as "user_id IS NOT NULL".
func ParseExpr(name, src string) (e ast.Expr, err error) {
	p, err := newParser(name, src)
	if err != nil {
		return nil, err
	}
	defer p.recover(&err)
	e = p.parseExpr()
	p.expectEOF()
	return e, nil
}

// ParseSelectItem parses one item of a select list: an expression with an
// optional alias ("lower(page) AS page"), "*", "t.*" or "* EXCEPT (a, b)".
func ParseSelectItem(name, src string) (it *ast.SelectItem, err error) {
	p, err := newParser(name, src)
	if err != nil {
		return nil, err
	}
	defer p.recover(&err)
	it = p.parseSelectItem()
	p.expectEOF()
	return it, nil
}

// Words that may follow a complete statement or clause. A word that is a
// close misspelling of one of them is reported as that keyword.
var statementEndWords = []string{
	"FROM", "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "UNION", "JOIN",
	"INNER", "LEFT", "RIGHT", "FULL", "CROSS", "ON", "USING", "AS", "SELECT",
	"CREATE", "COMMENT", "TBLPROPERTIES", "PARTITIONED", "CLUSTER", "KEYS",
	"SEQUENCE", "COLUMNS", "STORED", "APPLY", "IGNORE", "TRACK", "AND", "OR",
	"NOT", "IS", "IN", "BETWEEN", "LIKE", "THEN", "ELSE", "END", "WHEN",
}

type parser struct {
	file  string
	src   string
	toks  []token.Token
	i     int
	depth int
	// noAlias holds words, in upper case, that may not be read as an
	// implicit alias in the current context (the AUTO CDC clause words after
	// the FROM source).
	noAlias map[string]bool
}

// bailout carries a parse error up the stack in a panic.
type bailout struct{ err *token.Error }

func newParser(name, src string) (*parser, error) {
	toks, err := lexer.Tokenize(name, src)
	if err != nil {
		return nil, err
	}
	return &parser{file: name, src: src, toks: toks}, nil
}

func (p *parser) recover(err *error) {
	if r := recover(); r != nil {
		b, ok := r.(bailout)
		if !ok {
			panic(r)
		}
		*err = b.err
	}
}

// ---------------------------------------------------------------------------
// Token helpers

func (p *parser) tok() token.Token { return p.toks[p.i] }

func (p *parser) peek(n int) token.Token {
	if p.i+n < len(p.toks) {
		return p.toks[p.i+n]
	}
	return p.toks[len(p.toks)-1]
}

func (p *parser) next() token.Token {
	t := p.toks[p.i]
	if p.i < len(p.toks)-1 {
		p.i++
	}
	return t
}

func (p *parser) isKw(kw string) bool { return p.tok().Is(kw) }

func (p *parser) acceptKw(kw string) bool {
	if p.isKw(kw) {
		p.next()
		return true
	}
	return false
}

// expectKw consumes the keywords kws in order, or fails.
func (p *parser) expectKw(kws ...string) token.Token {
	var first token.Token
	for i, kw := range kws {
		if !p.isKw(kw) {
			p.errExpected(kw, kw)
		}
		t := p.next()
		if i == 0 {
			first = t
		}
	}
	return first
}

func (p *parser) isPunct(s string) bool { return p.tok().IsPunct(s) }

func (p *parser) acceptPunct(s string) bool {
	if p.isPunct(s) {
		p.next()
		return true
	}
	return false
}

func (p *parser) expectPunct(s string) token.Token {
	if !p.isPunct(s) {
		p.errExpected(`"` + s + `"`)
	}
	return p.next()
}

func (p *parser) expectEOF() {
	if p.tok().Kind != token.EOF {
		p.errExpected("end of input", statementEndWords...)
	}
}

func (p *parser) enter() {
	p.depth++
	if p.depth > maxDepth {
		p.failAt(p.tok(), "query is nested too deeply", "")
	}
}

func (p *parser) leave() { p.depth-- }

// ---------------------------------------------------------------------------
// Errors

func (p *parser) failAt(t token.Token, msg, hint string) {
	panic(bailout{token.NewError(p.file, p.src, t.Pos, msg, hint)})
}

func (p *parser) failPos(pos token.Pos, msg, hint string) {
	panic(bailout{token.NewError(p.file, p.src, pos, msg, hint)})
}

// errExpected reports that the current token is not what was expected. If
// the token is a word close to one of candidates, the message names that
// keyword and the hint asks whether it was meant.
func (p *parser) errExpected(what string, candidates ...string) {
	t := p.tok()
	p.failUnsupported()
	hint := ""
	if t.Kind == token.Word {
		if s := token.Suggest(t.Text, candidates...); s != "" {
			what, hint = s, "did you mean "+s+"?"
		} else if token.IsReserved(t.Text) && strings.Contains(what, "name") {
			hint = strings.ToUpper(t.Text) + " is a reserved word; to use it as a name, quote it: `" + t.Text + "`"
		}
	}
	p.failAt(t, "expected "+what+", found "+describe(t), hint)
}

// describe returns a token as it appears in error messages.
func describe(t token.Token) string {
	switch t.Kind {
	case token.EOF:
		return "end of input"
	case token.String:
		s := t.Text
		if len(s) > 30 {
			s = s[:27] + "..."
		}
		return "string " + ast.QuoteString(s)
	case token.QuotedIdent:
		return "`" + t.Text + "`"
	case token.Number:
		return "number " + t.Text
	}
	return strconv.Quote(t.Text)
}

// ---------------------------------------------------------------------------
// Names

// isName reports whether t can be a bare name: a non-reserved word or a
// quoted identifier.
func isName(t token.Token) bool {
	return t.Kind == token.QuotedIdent || t.Kind == token.Word && !token.IsReserved(t.Text)
}

// parseIdent parses a name. what describes it in errors ("column name").
func (p *parser) parseIdent(what string) *ast.Ident {
	t := p.tok()
	if !isName(t) {
		p.errExpected(what)
	}
	p.next()
	return &ast.Ident{NamePos: t.Pos, Name: t.Text}
}

func (p *parser) parseObjectName(what string) ast.ObjectName {
	name := ast.ObjectName{p.parseIdent(what)}
	for p.isPunct(".") {
		p.next()
		name = append(name, p.parseNamePart(what))
	}
	return name
}

// parseNamePart parses a name after a dot, where reserved words are allowed
// because they cannot be mistaken for a clause.
func (p *parser) parseNamePart(what string) *ast.Ident {
	t := p.tok()
	if t.Kind != token.Word && t.Kind != token.QuotedIdent {
		p.errExpected(what)
	}
	p.next()
	return &ast.Ident{NamePos: t.Pos, Name: t.Text}
}

// parseIdentList parses "(a, b, c)".
func (p *parser) parseIdentList(what string) []*ast.Ident {
	p.expectPunct("(")
	var ids []*ast.Ident
	for {
		ids = append(ids, p.parseIdent(what))
		if !p.acceptPunct(",") {
			break
		}
	}
	p.expectPunct(")")
	return ids
}

func (p *parser) parseStringLit(what string) *ast.Literal {
	t := p.tok()
	if t.Kind != token.String {
		p.errExpected(what)
	}
	p.next()
	return &ast.Literal{ValuePos: t.Pos, Kind: ast.LitString, Value: t.Text}
}

// implicitAlias reports whether the current token can be read as an alias
// written without AS. It refuses reserved words, words with a meaning in
// the current context, and words that look like a misspelled keyword
// followed by something an alias cannot be followed by; in that last case it
// reports the misspelling, which gives a far better message than the error
// that would come later.
func (p *parser) implicitAlias(candidates []string) bool {
	t := p.tok()
	if t.Kind == token.QuotedIdent {
		return true
	}
	if t.Kind != token.Word || token.IsReserved(t.Text) {
		return false
	}
	up := strings.ToUpper(t.Text)
	if p.noAlias[up] || up == "DIV" {
		return false
	}
	nx := p.peek(1)
	if up == "LATERAL" && nx.Is("VIEW") {
		return false
	}
	if (up == "SEMI" || up == "ANTI") && nx.Is("JOIN") {
		return false
	}
	if up == "OVER" || up == "FILTER" && nx.IsPunct("(") {
		return false
	}
	// QUALIFY is an alias only where an alias can end: FROM t qualify.
	// Followed by anything else it starts the clause.
	if up == "QUALIFY" && nx.Kind != token.EOF && !nx.IsPunct(",") && !nx.IsPunct(")") && !nx.IsPunct(";") &&
		!(nx.Kind == token.Word && aliasFollowers[strings.ToUpper(nx.Text)]) {
		return false
	}
	// What may follow an alias: a comma, a closing parenthesis, a
	// semicolon, the end, a word that starts a clause or a join, or a
	// context word.
	legal := nx.Kind == token.EOF || nx.IsPunct(",") || nx.IsPunct(")") || nx.IsPunct(";") ||
		nx.Kind == token.Word && (aliasFollowers[strings.ToUpper(nx.Text)] || p.noAlias[strings.ToUpper(nx.Text)])
	if !legal {
		p.failUnsupported()
		if s := token.Suggest(t.Text, candidates...); s != "" {
			p.failAt(t, "expected "+s+", found "+describe(t), "did you mean "+s+"?")
		}
	}
	return true
}

// unsupported lists Databricks clauses the parser knows but the engine does
// not run, so that each gets its own message rather than a generic "expected
// ...". The words are not reserved: they are looked up only where the parser
// is about to report an error, or where an alias could go but the word is
// followed by something an alias cannot be followed by.
var unsupported = map[string]struct{ msg, hint string }{
	"WINDOW":      {"WINDOW clauses are not supported", "write the window in the OVER clause: row_number() OVER (PARTITION BY k ORDER BY t DESC)"},
	"PIVOT":       {"PIVOT is not supported", "write one aggregate per value: sum(CASE WHEN k = 'a' THEN v END) AS a"},
	"UNPIVOT":     {"UNPIVOT is not supported", "UNION ALL one SELECT per column"},
	"TABLESAMPLE": {"TABLESAMPLE is not supported", "a pipeline table keeps every row; filter with WHERE"},
	"WATERMARK":   {"WATERMARK in a query is not supported", "declare it on the streaming table: CREATE STREAMING TABLE t (WATERMARK FOR ts AS ts - INTERVAL '5' MINUTE) AS ..."},
	"DISTRIBUTE":  {"DISTRIBUTE BY is not supported", "a table is an unordered set of rows; remove it"},
	"SORT":        {"SORT BY is not supported", "a table is an unordered set of rows; remove it"},
	"ROLLUP":      {"GROUP BY ROLLUP is not supported", "write one GROUP BY per grouping and UNION ALL the results"},
	"CUBE":        {"GROUP BY CUBE is not supported", "write one GROUP BY per grouping and UNION ALL the results"},
	"GROUPING":    {"GROUPING SETS is not supported", "write one GROUP BY per grouping and UNION ALL the results"},
}

// failUnsupported reports the current token if it starts a clause listed
// in unsupported, and returns otherwise.
func (p *parser) failUnsupported() {
	t := p.tok()
	if t.Kind != token.Word {
		return
	}
	if u, ok := unsupported[strings.ToUpper(t.Text)]; ok {
		p.failAt(t, u.msg, u.hint)
	}
}

// aliasFollowers are the words that may come right after an alias.
var aliasFollowers = map[string]bool{
	"FROM": true, "WHERE": true, "GROUP": true, "HAVING": true, "ORDER": true,
	"LIMIT": true, "UNION": true, "INTERSECT": true, "EXCEPT": true,
	"JOIN": true, "INNER": true, "LEFT": true, "RIGHT": true, "FULL": true,
	"CROSS": true, "NATURAL": true, "SEMI": true, "ANTI": true, "ON": true,
	"USING": true, "WINDOW": true, "QUALIFY": true, "LATERAL": true,
}

func (p *parser) parseAlias(candidates []string) *ast.Ident {
	if p.acceptKw("AS") {
		return p.parseIdent("alias name")
	}
	if p.implicitAlias(candidates) {
		return p.parseIdent("alias name")
	}
	return nil
}

// ---------------------------------------------------------------------------
// Statements

func (p *parser) parseStatement() ast.Statement {
	t := p.tok()
	if !t.Is("CREATE") {
		hint := ""
		if t.Is("SELECT") || t.Is("WITH") {
			hint = "a pipeline file holds CREATE statements; to define a dataset from this query, write CREATE MATERIALIZED VIEW name AS SELECT ..."
		}
		if s := token.Suggest(t.Text, "CREATE"); t.Kind == token.Word && s != "" {
			hint = "did you mean CREATE?"
		}
		p.failAt(t, "expected CREATE, found "+describe(t), hint)
	}
	create := p.next()
	orRefresh := false
	if p.isKw("OR") && p.peek(1).Is("REPLACE") && (p.peek(2).Is("TEMPORARY") || p.peek(2).Is("TEMP")) {
		p.next()
		p.next()
		return p.parseCreateView(create)
	}
	if p.acceptKw("OR") {
		p.expectKw("REFRESH")
		orRefresh = true
	}
	if (p.isKw("TEMPORARY") || p.isKw("TEMP")) && !orRefresh {
		return p.parseCreateView(create)
	}
	private := p.acceptKw("PRIVATE")
	switch {
	case p.isKw("STREAMING"):
		p.next()
		p.acceptKw("LIVE") // CREATE STREAMING LIVE TABLE, the older spelling
		p.expectKw("TABLE")
		return p.parseCreateTable(create, ast.StreamingTable, orRefresh, private)
	case p.isKw("MATERIALIZED"):
		p.next()
		p.expectKw("VIEW")
		return p.parseCreateTable(create, ast.MaterializedView, orRefresh, private)
	case p.isKw("LIVE"):
		p.next()
		p.expectKw("TABLE") // CREATE LIVE TABLE, the older spelling of a materialized view
		return p.parseCreateTable(create, ast.MaterializedView, orRefresh, private)
	case p.isKw("FLOW"):
		if orRefresh || private {
			p.failAt(p.tok(), "CREATE FLOW does not take OR REFRESH or PRIVATE", "write CREATE FLOW name AS ...")
		}
		p.next()
		return p.parseCreateFlow(create)
	case p.isKw("TEMPORARY") || p.isKw("TEMP"):
		p.failAt(p.tok(), "a temporary view takes neither OR REFRESH nor PRIVATE", "write CREATE TEMPORARY VIEW name AS ...")
	case p.isKw("VIEW"):
		p.failAt(p.tok(), "CREATE VIEW is not supported in a pipeline",
			"write CREATE TEMPORARY VIEW for a named query that is not stored, or CREATE MATERIALIZED VIEW for one that is")
	case p.isKw("TABLE"):
		p.failAt(p.tok(), "CREATE TABLE is not supported in a pipeline",
			"use CREATE STREAMING TABLE or CREATE MATERIALIZED VIEW")
	}
	p.errExpected("STREAMING TABLE, MATERIALIZED VIEW, TEMPORARY VIEW or FLOW", "STREAMING", "MATERIALIZED", "TEMPORARY", "FLOW", "PRIVATE", "OR")
	return nil
}

// parseCreateView parses the rest of CREATE [OR REPLACE] TEMPORARY [LIVE]
// VIEW from TEMPORARY (or TEMP) on.
func (parser *parser) parseCreateView(create token.Token) *ast.CreateView {
	parser.next() // TEMPORARY or TEMP
	parser.acceptKw("LIVE")
	parser.expectKw("VIEW")
	view := &ast.CreateView{Create: create.Pos, Name: parser.parseObjectName("view name")}
	if parser.isPunct("(") {
		view.Columns = parser.parseIdentList("column name")
	}
	if parser.acceptKw("COMMENT") {
		view.Comment = parser.parseStringLit("comment string")
	}
	if !parser.isKw("AS") {
		parser.errExpected("AS", "AS", "COMMENT")
	}
	parser.next()
	view.Query = parser.parseQuery()
	return view
}

func (p *parser) parseCreateTable(create token.Token, kind ast.TableKind, orRefresh, private bool) *ast.CreateTable {
	ct := &ast.CreateTable{Create: create.Pos, OrRefresh: orRefresh, Private: private, Kind: kind}
	ct.Name = p.parseObjectName("table name")
	if p.isPunct("(") {
		p.parseTableElements(ct)
	}
	seen := map[string]bool{}
	once := func(clause string) {
		if seen[clause] {
			p.failAt(p.tok(), "duplicate "+clause+" clause", "")
		}
		seen[clause] = true
	}
	for {
		switch {
		case p.isKw("COMMENT"):
			once("COMMENT")
			p.next()
			ct.Comment = p.parseStringLit("comment string")
		case p.isKw("PARTITIONED"):
			once("PARTITIONED BY")
			p.next()
			p.expectKw("BY")
			ct.PartitionBy = p.parseIdentList("column name")
		case p.isKw("CLUSTER"):
			once("CLUSTER BY")
			p.next()
			p.expectKw("BY")
			ct.ClusterBy = p.parseIdentList("column name")
		case p.isKw("TBLPROPERTIES"):
			once("TBLPROPERTIES")
			p.next()
			ct.Properties = p.parseProperties()
		case p.isKw("CONTRACT"):
			once("CONTRACT")
			ct.Contract = p.parseContract()
		case p.isKw("AS"):
			p.next()
			ct.Query = p.parseQuery()
			return ct
		default:
			if kind == ast.MaterializedView {
				p.errExpected("AS", "AS", "COMMENT", "CONTRACT", "TBLPROPERTIES", "PARTITIONED", "CLUSTER")
			}
			t := p.tok()
			if t.Kind != token.EOF && !t.IsPunct(";") {
				p.errExpected(`AS, ";" or end of input`, "AS", "COMMENT", "CONTRACT", "TBLPROPERTIES", "PARTITIONED", "CLUSTER")
			}
			return ct
		}
	}
}

// parseTableElements parses "(column definitions and constraints)".
func (p *parser) parseTableElements(ct *ast.CreateTable) {
	p.expectPunct("(")
	for {
		if p.isKw("CONSTRAINT") && p.peek(2).Is("EXPECT") {
			ct.Constraints = append(ct.Constraints, p.parseConstraint())
		} else if p.isKw("CONSTRAINT") && p.peek(2).Is("GATE") {
			ct.Gates = append(ct.Gates, p.parseGate())
		} else if p.isKw("WATERMARK") && p.peek(1).Is("FOR") {
			if ct.Watermark != nil {
				p.failAt(p.tok(), "a table has at most one WATERMARK", "")
			}
			ct.Watermark = p.parseWatermark()
		} else if p.isKw("CONSTRAINT") && isName(p.peek(1)) && (p.peek(2).Is("CHECK") || p.peek(2).Is("PRIMARY") || p.peek(2).Is("FOREIGN")) {
			p.failAt(p.peek(2), strings.ToUpper(p.peek(2).Text)+" constraints are not supported", "use CONSTRAINT name EXPECT (condition)")
		} else {
			ct.Columns = append(ct.Columns, p.parseColumnDef())
		}
		if !p.acceptPunct(",") {
			break
		}
	}
	p.expectPunct(")")
}

func (p *parser) parseColumnDef() *ast.ColumnDef {
	c := &ast.ColumnDef{Name: p.parseIdent("column name or CONSTRAINT")}
	c.Type = p.parseType()
	for {
		switch {
		case p.isKw("NOT"):
			p.next()
			p.expectKw("NULL")
			c.NotNull = true
		case p.isKw("COMMENT"):
			p.next()
			c.Comment = p.parseStringLit("comment string")
		default:
			return c
		}
	}
}

func (p *parser) parseConstraint() *ast.Constraint {
	t := p.expectKw("CONSTRAINT")
	c := &ast.Constraint{Constraint: t.Pos, Name: p.parseIdent("constraint name")}
	p.expectKw("EXPECT")
	p.expectPunct("(")
	c.Expect = p.parseExpr()
	p.expectPunct(")")
	c.OnViolation = p.parseOnViolation()
	return c
}

// parseContract parses the CONTRACT clause of a table definition. Its
// items are comma-separated and may come in any order: column definitions,
// VERSION, KEYS, ON VIOLATION, ALLOW RESCUED DATA and REQUIRES.
//
// None of these words is reserved, so each clause is recognised by the word
// that follows it: a column named "keys" is "keys INT", never "KEYS (...)".
func (parser *parser) parseContract() *ast.Contract {
	start := parser.expectKw("CONTRACT")
	contract := &ast.Contract{ContractPos: start.Pos}
	parser.expectPunct("(")
	seen := map[string]bool{}
	once := func(clause string) {
		if seen[clause] {
			parser.failAt(parser.tok(), "duplicate "+clause+" in CONTRACT", "")
		}
		seen[clause] = true
	}
	for {
		switch {
		case parser.isKw("VERSION") && parser.peek(1).Kind == token.String:
			once("VERSION")
			parser.next()
			contract.Version = parser.parseStringLit("contract version, such as '1.0'")
		case parser.isKw("KEYS") && parser.peek(1).IsPunct("("):
			once("KEYS")
			parser.next()
			contract.Keys = parser.parseIdentList("key column name")
		case parser.isKw("ON") && parser.peek(1).Is("VIOLATION"):
			once("ON VIOLATION")
			contract.ModePos = parser.tok().Pos
			parser.next()
			parser.expectKw("VIOLATION")
			contract.Mode = parser.parseContractMode()
		// FRESHNESS declares how late this table's data may be. Its keys
		// are the freshness vocabulary, written bare here and with the
		// freshness. prefix in TBLPROPERTIES; the binder turns one into
		// the other, so there is one spelling of each.
		//
		// A column named "freshness" is "freshness TYPE", so a bracket
		// straight after the word is this clause and nothing else: a
		// column definition always names a type first.
		case parser.isKw("FRESHNESS") && parser.peek(1).IsPunct("("):
			once("FRESHNESS")
			contract.FreshnessPos = parser.tok().Pos
			parser.next()
			contract.Freshness = parser.parseProperties()
		case parser.isKw("ALLOW") && parser.peek(1).Is("RESCUED"):
			once("ALLOW RESCUED DATA")
			parser.next()
			parser.expectKw("RESCUED")
			parser.expectKw("DATA")
			contract.AllowRescued = true
		// A requirement is REQUIRES name (name TYPE, ...), so it takes
		// four tokens to tell it from a column called "requires": the
		// type of such a column may itself be parenthesised, as in
		// "requires DECIMAL(10, 2)", but what follows the bracket there
		// is a number, not a column name.
		case parser.isKw("REQUIRES") && isName(parser.peek(1)) && parser.peek(2).IsPunct("(") && isName(parser.peek(3)):
			contract.Requires = append(contract.Requires, parser.parseContractRequirement())
		default:
			contract.Columns = append(contract.Columns, parser.parseColumnDef())
		}
		if !parser.acceptPunct(",") {
			break
		}
	}
	parser.expectPunct(")")
	return contract
}

// parseContractMode parses FAIL, QUARANTINE or DROP after ON VIOLATION.
func (parser *parser) parseContractMode() ast.ContractMode {
	switch {
	case parser.acceptKw("FAIL"):
		return ast.ContractFail
	case parser.acceptKw("QUARANTINE"):
		return ast.ContractQuarantine
	case parser.acceptKw("DROP"):
		return ast.ContractDrop
	default:
		parser.errExpected("FAIL, QUARANTINE or DROP", "FAIL", "QUARANTINE", "DROP")
		return ast.ContractFail
	}
}

// parseContractRequirement parses one REQUIRES item of a CONTRACT clause:
// REQUIRES input (column definitions) [KEYS (cols)].
func (parser *parser) parseContractRequirement() *ast.ContractRequirement {
	start := parser.expectKw("REQUIRES")
	requirement := &ast.ContractRequirement{RequiresPos: start.Pos, Input: parser.parseIdent("the name of an input table or source")}
	parser.expectPunct("(")
	for {
		requirement.Columns = append(requirement.Columns, parser.parseColumnDef())
		if !parser.acceptPunct(",") {
			break
		}
	}
	parser.expectPunct(")")
	if parser.isKw("KEYS") && parser.peek(1).IsPunct("(") {
		parser.next()
		requirement.Keys = parser.parseIdentList("key column name")
	}
	return requirement
}

// parseOnViolation parses "[ON VIOLATION DROP ROW | FAIL UPDATE |
// QUARANTINE]" after a row-level rule. No clause is the warn form.
func (parse *parser) parseOnViolation() ast.Violation {
	if !parse.acceptKw("ON") {
		return ast.ViolationWarn
	}
	parse.expectKw("VIOLATION")
	switch {
	case parse.isKw("DROP"):
		parse.next()
		parse.expectKw("ROW")
		return ast.ViolationDropRow
	case parse.isKw("FAIL"):
		parse.next()
		parse.expectKw("UPDATE")
		return ast.ViolationFailUpdate
	case parse.isKw("QUARANTINE"):
		parse.next()
		return ast.ViolationQuarantine
	}
	parse.errExpected("DROP ROW, FAIL UPDATE or QUARANTINE", "DROP", "FAIL", "QUARANTINE")
	return ast.ViolationWarn
}

// parseGate parses a table-level rule (see ast.Gate):
// CONSTRAINT name GATE (rule) [ON VIOLATION FAIL UPDATE] [levels]
// [NON BLOCKING] [RETRIES n].
func (parse *parser) parseGate() *ast.Gate {
	start := parse.expectKw("CONSTRAINT")
	gate := &ast.Gate{Constraint: start.Pos, Name: parse.parseIdent("constraint name")}
	parse.expectKw("GATE")
	parse.expectPunct("(")
	gate.Rule = parse.parseExpr()
	parse.expectPunct(")")
	gate.OnViolation = parse.parseGateViolation()
	for {
		switch {
		case parse.isKw("WARN") || parse.isKw("ERROR") || parse.isKw("CRITICAL"):
			gate.Levels = append(gate.Levels, parse.parseGateLevel())
		case parse.isKw("NON") && parse.peek(1).Is("BLOCKING"):
			parse.next()
			parse.next()
			gate.NonBlocking = true
		case parse.isKw("BLOCKING"):
			parse.next()
		case parse.isKw("RETRIES"):
			parse.next()
			if parse.tok().Kind != token.Number {
				parse.errExpected("a number of retries")
			}
			gate.Retries = parse.parseNumber()
		default:
			return gate
		}
	}
}

// parseGateLevel parses one level of a graded gate:
// WARN | ERROR | CRITICAL AT threshold [THEN action].
func (parse *parser) parseGateLevel() *ast.GateLevel {
	word := parse.next()
	level := &ast.GateLevel{Start: word.Pos, Severity: strings.ToUpper(word.Text)}
	parse.expectKw("AT")
	if parse.tok().Kind != token.Number {
		parse.errExpected("a count such as 1 or a fraction such as 0.05")
	}
	level.Threshold = parse.parseNumber()
	if !parse.acceptKw("THEN") {
		return level
	}
	switch {
	case parse.acceptKw("LOG"):
		level.Action = "LOG"
	case parse.isKw("FAIL"):
		parse.next()
		parse.expectKw("UPDATE")
		level.Action = "FAIL UPDATE"
	case parse.acceptKw("QUARANTINE"):
		level.Action = "QUARANTINE"
	case parse.isKw("PAUSE"):
		parse.next()
		parse.expectKw("PIPELINE")
		level.Action = "PAUSE PIPELINE"
	default:
		parse.errExpected("LOG, FAIL UPDATE, QUARANTINE or PAUSE PIPELINE", "LOG", "FAIL", "QUARANTINE", "PAUSE")
	}
	return level
}

// parseGateViolation parses "[ON VIOLATION FAIL UPDATE]" after a gate. A
// gate is about a number over the whole table, so there is no row to drop
// or to quarantine, and no clause is the warn form.
func (parse *parser) parseGateViolation() ast.Violation {
	if !parse.acceptKw("ON") {
		return ast.ViolationWarn
	}
	parse.expectKw("VIOLATION")
	if parse.isKw("FAIL") {
		parse.next()
		parse.expectKw("UPDATE")
		return ast.ViolationFailUpdate
	}
	parse.errExpected("FAIL UPDATE; a gate measures the whole table, so it cannot drop or quarantine a row", "FAIL")
	return ast.ViolationWarn
}

// parseWatermark parses WATERMARK FOR column AS expression.
func (parser *parser) parseWatermark() *ast.Watermark {
	start := parser.expectKw("WATERMARK")
	parser.expectKw("FOR")
	mark := &ast.Watermark{Start: start.Pos, Column: parser.parseIdent("watermark column")}
	parser.expectKw("AS")
	mark.Delay = parser.parseExpr()
	return mark
}

// parseProperties parses "(key = value, ...)" after TBLPROPERTIES.
func (p *parser) parseProperties() []*ast.Property {
	p.expectPunct("(")
	var props []*ast.Property
	for {
		t := p.tok()
		pr := &ast.Property{KeyPos: t.Pos}
		switch t.Kind {
		case token.String:
			p.next()
			pr.Key = t.Text
		case token.Word, token.QuotedIdent:
			parts := []string{p.next().Text}
			for p.acceptPunct(".") {
				parts = append(parts, p.parseNamePart("property key").Name)
			}
			pr.Key = strings.Join(parts, ".")
		default:
			p.errExpected("property key")
		}
		p.acceptPunct("=")
		pr.Value = p.parsePropertyValue()
		props = append(props, pr)
		if !p.acceptPunct(",") {
			break
		}
	}
	p.expectPunct(")")
	return props
}

func (p *parser) parsePropertyValue() *ast.Literal {
	t := p.tok()
	switch {
	case t.Kind == token.String:
		p.next()
		return &ast.Literal{ValuePos: t.Pos, Kind: ast.LitString, Value: t.Text}
	case t.Kind == token.Number:
		return p.parseNumber()
	case t.IsPunct("-") && p.peek(1).Kind == token.Number:
		p.next()
		l := p.parseNumber()
		l.ValuePos = t.Pos
		l.Value = "-" + l.Value
		return l
	case t.Is("TRUE") || t.Is("FALSE"):
		p.next()
		return &ast.Literal{ValuePos: t.Pos, Kind: ast.LitBool, Value: strings.ToUpper(t.Text)}
	}
	p.errExpected("a string, number or boolean property value")
	return nil
}

func (p *parser) parseCreateFlow(create token.Token) *ast.CreateFlow {
	f := &ast.CreateFlow{Create: create.Pos, Name: p.parseObjectName("flow name")}
	if p.acceptKw("COMMENT") {
		f.Comment = p.parseStringLit("comment string")
	}
	p.expectKw("AS")
	switch {
	case p.isKw("AUTO"):
		t := p.next()
		p.expectKw("CDC")
		f.Body = p.parseAutoCDC(t)
	case p.isKw("APPLY"):
		t := p.next()
		p.expectKw("CHANGES")
		f.Body = p.parseAutoCDC(t)
	case p.isKw("INSERT"):
		f.Body = p.parseInsertInto()
	default:
		p.errExpected("AUTO CDC or INSERT INTO", "AUTO", "INSERT", "APPLY")
	}
	return f
}

var cdcClauseWords = map[string]bool{
	"KEYS": true, "IGNORE": true, "APPLY": true, "SEQUENCE": true,
	"COLUMNS": true, "STORED": true, "TRACK": true, "ON": true,
}

var cdcCandidates = []string{"KEYS", "IGNORE", "APPLY", "SEQUENCE", "COLUMNS", "ON", "STORED", "TRACK"}

func (p *parser) parseAutoCDC(start token.Token) *ast.AutoCDC {
	c := &ast.AutoCDC{Auto: start.Pos, SCDType: 1}
	p.expectKw("INTO")
	c.Target = p.parseObjectName("target table name")
	p.expectKw("FROM")
	saved := p.noAlias
	p.noAlias = cdcClauseWords
	c.Source = p.parseTableFactor(cdcCandidates)
	p.noAlias = saved

	seen := map[string]bool{}
	once := func(t token.Token, clause string) {
		if seen[clause] {
			p.failAt(t, "duplicate "+clause+" clause", "")
		}
		seen[clause] = true
	}
	for {
		t := p.tok()
		switch {
		case t.Is("KEYS"):
			once(t, "KEYS")
			p.next()
			c.Keys = p.parseIdentList("key column name")
		case t.Is("IGNORE"):
			once(t, "IGNORE NULL UPDATES")
			p.next()
			p.expectKw("NULL", "UPDATES")
			c.IgnoreNullUpdates = true
		case t.Is("APPLY"):
			p.next()
			p.expectKw("AS")
			switch {
			case p.isKw("DELETE"):
				once(t, "APPLY AS DELETE WHEN")
				p.next()
				p.expectKw("WHEN")
				c.DeleteWhen = p.parseExpr()
			case p.isKw("TRUNCATE"):
				once(t, "APPLY AS TRUNCATE WHEN")
				p.next()
				p.expectKw("WHEN")
				c.TruncateWhen = p.parseExpr()
			default:
				p.errExpected("DELETE or TRUNCATE", "DELETE", "TRUNCATE")
			}
		case t.Is("SEQUENCE"):
			once(t, "SEQUENCE BY")
			p.next()
			p.expectKw("BY")
			c.SequenceBy = p.parseExpr()
		case t.Is("COLUMNS"):
			once(t, "COLUMNS")
			p.next()
			c.Columns = p.parseColumnSelection()
			if c.Columns.Star && len(c.Columns.Except) == 0 {
				c.Columns = nil // COLUMNS * means all columns, the default
			}
		case t.Is("STORED"):
			once(t, "STORED AS")
			p.next()
			p.expectKw("AS", "SCD", "TYPE")
			n := p.tok()
			if n.Kind != token.Number || (n.Text != "1" && n.Text != "2") {
				p.errExpected("1 or 2")
			}
			p.next()
			c.SCDType = int(n.Text[0] - '0')
		case t.Is("ON"):
			once(t, "ON UPDATE SET")
			p.next()
			p.expectKw("UPDATE", "SET")
			c.OnUpdate = p.parseMergeRules()
		case t.Is("TRACK"):
			once(t, "TRACK HISTORY ON")
			p.next()
			p.expectKw("HISTORY", "ON")
			c.TrackHistory = p.parseColumnSelection()
		default:
			if c.Keys == nil {
				p.errExpected("KEYS", cdcCandidates...)
			}
			if c.SequenceBy == nil {
				p.errExpected("SEQUENCE BY", cdcCandidates...)
			}
			if t.Kind != token.EOF && !t.IsPunct(";") {
				p.errExpected(`";" or end of input`, cdcCandidates...)
			}
			if c.TrackHistory != nil && c.SCDType != 2 {
				p.failPos(c.TrackHistory.SelPos, "TRACK HISTORY ON needs STORED AS SCD TYPE 2", "")
			}
			return c
		}
	}
}

// parseMergeRules parses the list after ON UPDATE SET: "col = expr, ...".
func (parser *parser) parseMergeRules() []*ast.MergeRule {
	var rules []*ast.MergeRule
	for {
		rule := &ast.MergeRule{Column: parser.parseIdent("column name")}
		if parser.isPunct(".") {
			parser.failAt(parser.tok(), "expected \"=\", found \".\"",
				"name the column alone on the left of =; use target.c and source.c on the right")
		}
		parser.expectPunct("=")
		rule.Value = parser.parseExpr()
		rules = append(rules, rule)
		if !parser.acceptPunct(",") {
			return rules
		}
	}
}

// parseColumnSelection parses "(a, b)", "*" or "* EXCEPT (a, b)".
func (p *parser) parseColumnSelection() *ast.ColumnSelection {
	t := p.tok()
	s := &ast.ColumnSelection{SelPos: t.Pos}
	if p.acceptPunct("*") {
		s.Star = true
		if p.acceptKw("EXCEPT") {
			s.Except = p.parseIdentList("column name")
		}
		return s
	}
	if !t.IsPunct("(") {
		p.errExpected(`"(" or "*"`)
	}
	s.Columns = p.parseIdentList("column name")
	return s
}

func (p *parser) parseInsertInto() *ast.InsertInto {
	t := p.expectKw("INSERT")
	p.expectKw("INTO")
	ins := &ast.InsertInto{Insert: t.Pos}
	if p.isKw("ONCE") && (isName(p.peek(1))) {
		p.next()
		ins.Once = true
	}
	ins.Target = p.parseObjectName("target table name")
	if !p.isKw("BY") {
		p.failAt(p.tok(), "expected BY NAME, found "+describe(p.tok()),
			"an append flow matches columns by name: INSERT INTO target BY NAME SELECT ...")
	}
	p.next()
	p.expectKw("NAME")
	ins.Query = p.parseQuery()
	return ins
}

// ---------------------------------------------------------------------------
// Queries

func (p *parser) parseQuery() *ast.Query {
	p.enter()
	defer p.leave()
	q := &ast.Query{}
	if p.acceptKw("WITH") {
		for {
			cte := &ast.CTE{Name: p.parseIdent("CTE name")}
			if p.isPunct("(") {
				cte.Columns = p.parseIdentList("column name")
			}
			p.expectKw("AS")
			p.expectPunct("(")
			cte.Query = p.parseQuery()
			p.expectPunct(")")
			q.With = append(q.With, cte)
			if !p.acceptPunct(",") {
				break
			}
		}
	}
	q.Body = p.parseSetExpr()
	if p.isKw("ORDER") {
		t := p.next()
		p.expectKw("BY")
		ob := &ast.OrderBy{Order: t.Pos}
		for {
			ob.Items = append(ob.Items, p.parseOrderItem())
			if !p.acceptPunct(",") {
				break
			}
		}
		q.OrderBy = ob
	}
	if p.isKw("LIMIT") {
		t := p.next()
		q.Limit = &ast.Limit{Limit: t.Pos, Count: p.parseExpr()}
	}
	return q
}

func (p *parser) parseOrderItem() *ast.OrderItem {
	it := &ast.OrderItem{Expr: p.parseExpr()}
	if p.acceptKw("DESC") {
		it.Desc = true
	} else {
		p.acceptKw("ASC")
	}
	if p.acceptKw("NULLS") {
		switch {
		case p.acceptKw("FIRST"):
			it.Nulls = ast.NullsFirst
		case p.acceptKw("LAST"):
			it.Nulls = ast.NullsLast
		default:
			p.errExpected("FIRST or LAST", "FIRST", "LAST")
		}
		// An explicit default is stored as the default.
		if it.Nulls == ast.NullsFirst && !it.Desc || it.Nulls == ast.NullsLast && it.Desc {
			it.Nulls = ast.NullsDefault
		}
	}
	return it
}

func (p *parser) parseSetExpr() ast.SetExpr {
	left := p.parseSetPrimary()
	for {
		t := p.tok()
		switch {
		case t.Is("UNION"):
			p.next()
			op := &ast.SetOp{OpPos: t.Pos, Op: ast.Union, Left: left}
			if p.acceptKw("ALL") {
				op.All = true
			} else {
				p.acceptKw("DISTINCT")
			}
			op.Right = p.parseSetPrimary()
			left = op
		case t.Is("INTERSECT") || t.Is("EXCEPT") || t.Is("MINUS"):
			p.failAt(t, strings.ToUpper(t.Text)+" is not supported", "UNION ALL is the supported set operation")
		default:
			return left
		}
	}
}

func (p *parser) parseSetPrimary() ast.SetExpr {
	t := p.tok()
	switch {
	case t.Is("SELECT"):
		return p.parseSelect()
	case t.IsPunct("("):
		p.next()
		q := p.parseQuery()
		p.expectPunct(")")
		if len(q.With) == 0 && q.OrderBy == nil && q.Limit == nil {
			return q.Body
		}
		return q
	case t.Is("VALUES"):
		p.failAt(t, "VALUES is not supported", "")
	}
	p.errExpected("SELECT", "SELECT", "WITH")
	return nil
}

var selectListEnd = []string{"FROM", "WHERE", "GROUP", "HAVING", "QUALIFY", "ORDER", "LIMIT", "UNION"}

var afterTableWords = []string{
	"WHERE", "GROUP", "HAVING", "QUALIFY", "ORDER", "LIMIT", "UNION", "JOIN", "INNER",
	"LEFT", "RIGHT", "FULL", "CROSS", "ON", "USING",
}

func (p *parser) parseSelect() *ast.Select {
	t := p.expectKw("SELECT")
	s := &ast.Select{Select: t.Pos}
	if p.acceptKw("DISTINCT") {
		s.Distinct = true
	} else {
		p.acceptKw("ALL")
	}
	for {
		s.Items = append(s.Items, p.parseSelectItem())
		if !p.acceptPunct(",") {
			break
		}
	}
	if p.acceptKw("FROM") {
		s.From = p.parseFrom()
		for p.acceptKw("LATERAL") {
			s.Lateral = append(s.Lateral, p.parseLateralView())
		}
	}
	if p.acceptKw("WHERE") {
		s.Where = p.parseExpr()
	}
	if p.acceptKw("GROUP") {
		p.expectKw("BY")
		if p.isKw("ALL") {
			p.next()
			s.GroupByAll = true
		} else {
			for {
				if (p.isKw("ROLLUP") || p.isKw("CUBE")) && p.peek(1).IsPunct("(") || p.isKw("GROUPING") && p.peek(1).Is("SETS") {
					p.failUnsupported()
				}
				s.GroupBy = append(s.GroupBy, p.parseExpr())
				if !p.acceptPunct(",") {
					break
				}
			}
		}
	}
	if p.acceptKw("HAVING") {
		s.Having = p.parseExpr()
	}
	if p.isKw("QUALIFY") {
		p.next()
		s.Qualify = p.parseExpr()
	}
	return s
}

// parseLateralView reads [table_alias] [AS] column_alias [, ...].
// A single bare name is a column alias.
func (parser *parser) parseLateralView() ast.LateralView {
	parser.expectKw("VIEW")
	view := ast.LateralView{Outer: parser.acceptKw("OUTER")}
	if !isName(parser.tok()) || !parser.peek(1).IsPunct("(") {
		parser.errExpected("a generator call such as explode(items)")
	}
	call := parser.parseCall()
	generator, ok := call.(*ast.FuncCall)
	if !ok {
		parser.errExpected("a generator call")
	}
	view.Call = generator
	if !parser.acceptKw("AS") {
		if !parser.lateralAlias() {
			return view
		}
		first := parser.parseIdent("alias")
		if parser.acceptKw("AS") || parser.lateralAlias() {
			view.Table = first
		} else {
			view.Columns = append(view.Columns, first)
		}
	}
	if len(view.Columns) == 0 {
		view.Columns = append(view.Columns, parser.parseIdent("column alias"))
	}
	for parser.acceptPunct(",") {
		view.Columns = append(view.Columns, parser.parseIdent("column alias"))
	}
	return view
}

func (parser *parser) lateralAlias() bool {
	current := parser.tok()
	return isName(current) && !(current.Kind == token.Word && aliasFollowers[strings.ToUpper(current.Text)])
}

func (p *parser) parseSelectItem() *ast.SelectItem {
	t := p.tok()
	if t.IsPunct("*") {
		p.next()
		return &ast.SelectItem{Expr: p.parseStarRest(t.Pos, nil)}
	}
	// A qualified star: name(.name)*.*
	if isName(t) {
		n := 1
		for p.peek(n).IsPunct(".") && (p.peek(n+1).Kind == token.Word || p.peek(n+1).Kind == token.QuotedIdent) {
			n += 2
		}
		if p.peek(n).IsPunct(".") && p.peek(n+1).IsPunct("*") {
			qual := []*ast.Ident{p.parseIdent("table name")}
			for len(qual) < (n+1)/2 {
				p.expectPunct(".")
				qual = append(qual, p.parseNamePart("table name"))
			}
			p.expectPunct(".")
			p.expectPunct("*")
			return &ast.SelectItem{Expr: p.parseStarRest(t.Pos, qual)}
		}
	}
	it := &ast.SelectItem{Expr: p.parseExpr()}
	it.Alias = p.parseAlias(selectListEnd)
	return it
}

// parseStarRest parses the optional EXCEPT list after * or t.*.
func (p *parser) parseStarRest(pos token.Pos, qual []*ast.Ident) *ast.Star {
	st := &ast.Star{StarPos: pos, Qualifier: qual}
	if p.acceptKw("EXCEPT") {
		p.expectPunct("(")
		for {
			cr := &ast.ColumnRef{Parts: []*ast.Ident{p.parseIdent("column name")}}
			for p.acceptPunct(".") {
				cr.Parts = append(cr.Parts, p.parseNamePart("column name"))
			}
			st.Except = append(st.Except, cr)
			if !p.acceptPunct(",") {
				break
			}
		}
		p.expectPunct(")")
	}
	if p.isKw("AS") {
		p.failAt(p.tok(), "* cannot have an alias", "")
	}
	return st
}

// parseFrom parses a FROM list: join chains separated by commas, which are
// cross joins.
func (p *parser) parseFrom() ast.TableRef {
	left := p.parseJoinChain()
	for p.acceptPunct(",") {
		right := p.parseJoinChain()
		left = &ast.Join{Type: ast.CrossJoin, Left: left, Right: right}
	}
	return left
}

func (p *parser) parseJoinChain() ast.TableRef {
	left := p.parseTableFactor(afterTableWords)
	for {
		jt, ok := p.parseJoinType()
		if !ok {
			return left
		}
		j := &ast.Join{Type: jt, Left: left, Right: p.parseTableFactor(afterTableWords)}
		switch {
		case jt == ast.CrossJoin:
			if p.isKw("ON") || p.isKw("USING") {
				p.failAt(p.tok(), "CROSS JOIN cannot have "+strings.ToUpper(p.tok().Text), "use INNER JOIN ... ON")
			}
		case p.acceptKw("ON"):
			j.On = p.parseExpr()
		case p.acceptKw("USING"):
			j.Using = p.parseIdentList("column name")
		default:
			p.errExpected("ON or USING", "ON", "USING")
		}
		left = j
	}
}

// parseJoinType consumes a join operator, if there is one.
func (p *parser) parseJoinType() (ast.JoinType, bool) {
	t := p.tok()
	switch {
	case t.Is("JOIN"):
		p.next()
		return ast.InnerJoin, true
	case t.Is("INNER"):
		p.next()
		p.expectKw("JOIN")
		return ast.InnerJoin, true
	case t.Is("CROSS"):
		p.next()
		p.expectKw("JOIN")
		return ast.CrossJoin, true
	case t.Is("LEFT"):
		p.next()
		jt := ast.LeftJoin
		switch {
		case p.acceptKw("SEMI"):
			jt = ast.LeftSemiJoin
		case p.acceptKw("ANTI"):
			jt = ast.LeftAntiJoin
		default:
			p.acceptKw("OUTER")
		}
		p.expectKw("JOIN")
		return jt, true
	case t.Is("SEMI") && p.peek(1).Is("JOIN"):
		p.next()
		p.next()
		return ast.LeftSemiJoin, true
	case t.Is("ANTI") && p.peek(1).Is("JOIN"):
		p.next()
		p.next()
		return ast.LeftAntiJoin, true
	case t.Is("RIGHT"):
		p.next()
		p.acceptKw("OUTER")
		p.expectKw("JOIN")
		return ast.RightJoin, true
	case t.Is("FULL"):
		p.next()
		p.acceptKw("OUTER")
		p.expectKw("JOIN")
		return ast.FullJoin, true
	case t.Is("NATURAL"):
		p.failAt(t, "NATURAL JOIN is not supported", "name the join columns with JOIN ... USING (columns) or ON")
	}
	return 0, false
}

// parseTableFactor parses one FROM item without joins. candidates are the
// keywords that may follow it, used to spot a misspelled keyword where an
// alias would go.
func (p *parser) parseTableFactor(candidates []string) ast.TableRef {
	p.enter()
	defer p.leave()
	t := p.tok()
	if t.Is("STREAM") && (p.peek(1).IsPunct("(") || isName(p.peek(1)) && !p.noAlias[strings.ToUpper(p.peek(1).Text)]) {
		p.next()
		var inner ast.TableRef
		if p.acceptPunct("(") {
			inner = p.parseTableNameOrFunc()
			p.expectPunct(")")
		} else {
			inner = p.parseTableNameOrFunc()
		}
		switch in := inner.(type) {
		case *ast.TableName:
			in.Stream, in.StartPos = true, t.Pos
			in.Travel = p.parseTimeTravel()
			in.Alias = p.parseAlias(candidates)
		case *ast.TableFunc:
			in.Stream, in.StartPos = true, t.Pos
			p.refuseTimeTravel()
			in.Alias = p.parseAlias(candidates)
		}
		return inner
	}
	if t.IsPunct("(") {
		if p.startsSubquery() {
			p.next()
			sq := &ast.Subquery{Lparen: t.Pos, Query: p.parseQuery()}
			p.expectPunct(")")
			sq.Alias = p.parseAlias(candidates)
			return sq
		}
		p.next()
		inner := p.parseFrom()
		p.expectPunct(")")
		return inner
	}
	ref := p.parseTableNameOrFunc()
	switch r := ref.(type) {
	case *ast.TableName:
		r.Travel = p.parseTimeTravel()
		r.Alias = p.parseAlias(candidates)
	case *ast.TableFunc:
		p.refuseTimeTravel()
		r.Alias = p.parseAlias(candidates)
	}
	return ref
}

// timeTravelHint shows the forms of the AT clause.
const timeTravelHint = "AT (VERSION => 2), AT (TIMESTAMP => '2026-12-01 10:00:00') or AT (TAG => 'name')"

// atTimeTravel reports whether the current token starts an AT clause: AT
// followed by "(". AT alone is an alias.
func (parse *parser) atTimeTravel() bool { return parse.tok().Is("AT") && parse.peek(1).IsPunct("(") }

// parseTimeTravel parses AT (VERSION | TIMESTAMP | TAG => value) after a
// table name, or returns nil when there is none.
func (parse *parser) parseTimeTravel() *ast.TimeTravel {
	if !parse.atTimeTravel() {
		return nil
	}
	atWord := parse.tok()
	parse.next()
	parse.expectPunct("(")
	word := parse.tok()
	kind := strings.ToUpper(word.Text)
	if word.Kind != token.Word || kind != "VERSION" && kind != "TIMESTAMP" && kind != "TAG" {
		parse.failAt(word, "expected VERSION, TIMESTAMP or TAG after AT (, found "+describe(word), timeTravelHint)
	}
	parse.next()
	parse.expectPunct("=>")
	travel := &ast.TimeTravel{AtPos: atWord.Pos, Kind: kind, Value: parse.parseExpr()}
	parse.expectPunct(")")
	return travel
}

// refuseTimeTravel reports an AT clause after a table function.
func (parse *parser) refuseTimeTravel() {
	if parse.atTimeTravel() {
		parse.failAt(parse.tok(), "AT (...) reads an older version of a stored table; a table function has no versions",
			"for the changes of a range of versions, use table_changes('table', first, last)")
	}
}

// startsSubquery reports whether the "(" at the current token opens a query
// rather than a parenthesized join.
func (p *parser) startsSubquery() bool {
	n := 0
	for p.peek(n).IsPunct("(") {
		n++
	}
	t := p.peek(n)
	return t.Is("SELECT") || t.Is("WITH")
}

func (p *parser) parseTableNameOrFunc() ast.TableRef {
	t := p.tok()
	name := p.parseObjectName("table name")
	if p.isPunct("(") {
		if len(name) > 1 {
			p.failAt(t, "a table function name cannot be qualified", "")
		}
		args := p.parseCallArgs()
		return &ast.TableFunc{StartPos: t.Pos, Name: strings.ToLower(name[0].Name), Args: args}
	}
	return &ast.TableName{StartPos: t.Pos, Name: name}
}

// parseCallArgs parses "(arg, name => arg, ...)" for a table function.
func (p *parser) parseCallArgs() []ast.Expr {
	p.expectPunct("(")
	var args []ast.Expr
	if p.acceptPunct(")") {
		return args
	}
	for {
		args = append(args, p.parseArg())
		if !p.acceptPunct(",") {
			break
		}
	}
	if !p.isPunct(")") {
		p.errExpected(`"," or ")"`)
	}
	p.next()
	return args
}

// parseArg parses one function argument, which may be named: name => value.
func (p *parser) parseArg() ast.Expr {
	t := p.tok()
	if (t.Kind == token.Word || t.Kind == token.QuotedIdent) && p.peek(1).IsPunct("=>") {
		p.next()
		p.next()
		return &ast.NamedArg{Name: &ast.Ident{NamePos: t.Pos, Name: t.Text}, Value: p.parseExpr()}
	}
	return p.parseExpr()
}

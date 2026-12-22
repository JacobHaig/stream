package bind

import (
	"path/filepath"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/source/manual"
)

// scope holds the CTEs visible in a query, innermost last.
type scope struct {
	parent *scope
	ctes   map[string]plan.Node
}

func (s *scope) lookup(name string) (plan.Node, bool) {
	for ; s != nil; s = s.parent {
		if n, ok := s.ctes[name]; ok {
			return n, true
		}
	}
	return nil, false
}

func (s *scope) names() []string {
	var out []string
	for ; s != nil; s = s.parent {
		out = append(out, sortedKeys(s.ctes)...)
	}
	return out
}

// query binds a query.
func (b *binder) query(q *ast.Query, sc *scope) plan.Node {
	if q.OrderBy != nil {
		b.fail(q.OrderBy.Pos(), "ORDER BY has no meaning in a table definition", "a table is an unordered set of rows; remove ORDER BY")
	}
	if q.Limit != nil {
		b.fail(q.Limit.Pos(), "LIMIT is not supported in a table definition", "remove LIMIT")
	}
	if len(q.With) > 0 {
		sc = &scope{parent: sc, ctes: map[string]plan.Node{}}
		for _, cte := range q.With {
			n := b.query(cte.Query, sc)
			if len(cte.Columns) > 0 {
				n = b.renameColumns(n, cte.Name.Pos(), cte.Columns, "a CTE")
			}
			if _, dup := sc.ctes[cte.Name.Name]; dup {
				b.fail(cte.Name.Pos(), "CTE "+cte.Name.Name+" is defined twice", "")
			}
			sc.ctes[cte.Name.Name] = n
		}
	}
	return b.setExpr(q.Body, sc)
}

// renameColumns applies the column list of WITH name (a, b) AS (...) or
// CREATE TEMPORARY VIEW name (a, b) AS ...; what names which, for errors.
// It works when the query ends in a select list without *.
func (b *binder) renameColumns(n plan.Node, pos ast.Pos, columns []*ast.Ident, what string) plan.Node {
	p, ok := n.(plan.Project)
	if ok {
		for _, it := range p.Items {
			if it.Star {
				ok = false
			}
		}
	}
	if !ok || len(p.Items) != len(columns) {
		b.fail(pos, what+" column list needs a select list of the same length without *", "alias the select items instead: SELECT x AS a, ...")
		return n
	}
	items := make([]plan.Item, len(p.Items))
	copy(items, p.Items)
	for i, c := range columns {
		items[i].Name = c.Name
	}
	return plan.Project{Input: p.Input, Items: items}
}

func (b *binder) setExpr(e ast.SetExpr, sc *scope) plan.Node {
	switch e := e.(type) {
	case *ast.Select:
		return b.selectBlock(e, sc)
	case *ast.Query:
		return b.query(e, sc)
	case *ast.SetOp:
		var inputs []plan.Node
		b.unionInputs(e, sc, &inputs)
		if e.All {
			return plan.Union{Inputs: inputs}
		}
		return plan.Distinct{Input: plan.Union{Inputs: inputs}}
	}
	b.fail(e.Pos(), "unsupported query", "")
	return plan.Union{}
}

// unionInputs flattens a chain of UNION ALL (or of UNION) into one list.
func (b *binder) unionInputs(e *ast.SetOp, sc *scope, out *[]plan.Node) {
	for _, side := range []ast.SetExpr{e.Left, e.Right} {
		if s, ok := side.(*ast.SetOp); ok && s.All == e.All && side == e.Left {
			b.unionInputs(s, sc, out)
			continue
		}
		*out = append(*out, b.setExpr(side, sc))
	}
}

// selectBlock binds one SELECT.
func (b *binder) selectBlock(s *ast.Select, sc *scope) plan.Node {
	if s.From == nil {
		b.fail(s.Pos(), "SELECT without FROM is not supported", "")
		return plan.Union{}
	}
	n := b.from(s.From, sc)
	for _, view := range s.Lateral {
		n = b.lateralView(n, view)
	}
	if s.Where != nil {
		var filters scalarJoins
		filters.collect(b, s.Where, s.From, sc, false)
		n = b.where(filters.apply(n), s, sc)
		if len(filters.hidden) > 0 {
			n = plan.Project{Input: n, Items: []plan.Item{{Star: true, Except: filters.hidden}}}
		}
	}
	grouped := len(s.GroupBy) > 0 || s.GroupByAll || s.Having != nil
	if !grouped {
		for _, it := range s.Items {
			if containsAgg(it.Expr) {
				grouped = true
				break
			}
		}
	}
	var values scalarJoins
	for _, item := range s.Items {
		values.collect(b, item.Expr, s.From, sc, grouped)
	}
	if !grouped {
		n = values.apply(n)
	}
	windows, windowed := b.windowCalls(s)
	switch {
	case grouped && windowed:
		if len(windows) > 0 {
			b.fail(windows[0].call.Pos(), "a window function in a query with GROUP BY or aggregates is not supported", "group in a subquery, and number its rows in the query around it")
		}
	case grouped:
		if s.Qualify != nil {
			b.fail(s.Qualify.Pos(), "QUALIFY needs a window function, such as QUALIFY row_number() OVER (PARTITION BY k ORDER BY t DESC) = 1", "filter groups with HAVING")
		}
		n = b.aggregate(s, n, sc, values)
	case windowed:
		n = b.windowSelect(s, n, windows)
	default:
		if s.Qualify != nil {
			b.fail(s.Qualify.Pos(), "QUALIFY needs a window function, such as QUALIFY row_number() OVER (PARTITION BY k ORDER BY t DESC) = 1", "filter rows with WHERE")
		}
		n = b.project(n, s.Items, "the select list")
	}
	if !grouped && len(values.hidden) > 0 {
		projection, ok := n.(plan.Project)
		if !ok {
			projection = plan.Project{Input: n, Items: []plan.Item{{Star: true}}}
		}
		for index, item := range projection.Items {
			if item.Star && item.Table == "" {
				projection.Items[index].Except = append(item.Except, values.hidden...)
			}
		}
		n = projection
	}
	if s.Distinct {
		n = plan.Distinct{Input: n}
	}
	return n
}

// project binds a select list without aggregates over n. A lone * is n
// itself.
func (b *binder) project(n plan.Node, items []*ast.SelectItem, clause string) plan.Node {
	if len(items) == 1 {
		if st, ok := items[0].Expr.(*ast.Star); ok && len(st.Qualifier) == 0 && len(st.Except) == 0 {
			return n
		}
	}
	c := &exprCtx{b: b, clause: clause}
	out := plan.Project{Input: n}
	for i, it := range items {
		b.atItem(i)
		out.Items = append(out.Items, b.item(c, it))
	}
	return out
}

func (b *binder) item(c *exprCtx, it *ast.SelectItem) plan.Item {
	if st, ok := it.Expr.(*ast.Star); ok {
		return b.star(st)
	}
	c.top = it.Expr
	out := plan.Item{Expr: c.expr(it.Expr)}
	c.top = nil
	if it.Alias != nil {
		out.Name = it.Alias.Name
		if col, ok := out.Expr.(plan.Col); ok && col.Name == out.Name {
			out.Name = ""
		}
	}
	return out
}

func (b *binder) star(st *ast.Star) plan.Item {
	out := plan.Item{Star: true}
	switch len(st.Qualifier) {
	case 0:
	case 1:
		out.Table = st.Qualifier[0].Name
	default:
		b.fail(st.Pos(), "a qualified * may name only one table or alias", "")
	}
	for _, e := range st.Except {
		if len(e.Parts) != 1 {
			b.fail(e.Pos(), "EXCEPT takes plain column names", "")
			continue
		}
		out.Except = append(out.Except, e.Parts[0].Name)
	}
	return out
}

// aggregate binds a SELECT with GROUP BY, HAVING or aggregate calls.
func (b *binder) aggregate(s *ast.Select, n plan.Node, scopes *scope, values scalarJoins) plan.Node {
	sc := newAggScope()
	plain := &exprCtx{b: b, clause: "GROUP BY"}
	for _, it := range s.Items {
		if st, ok := it.Expr.(*ast.Star); ok {
			b.fail(st.Pos(), "* is not valid in a query with GROUP BY or aggregates", "name the columns")
			return n
		}
	}
	// The group keys.
	keyExprs := s.GroupBy
	if s.GroupByAll {
		keyExprs = nil
		for _, it := range s.Items {
			if !containsAgg(it.Expr) {
				keyExprs = append(keyExprs, it.Expr)
			}
		}
	}
	for _, k := range keyExprs {
		if call, isWindow := isTimeWindow(k); isWindow {
			n = b.addTimeWindow(n, call, plain, sc)
			continue
		}
		ke, alias := b.groupKey(k, s.Items)
		if ke == nil {
			continue
		}
		e := plain.expr(ke)
		it := plan.Item{Expr: e, Name: alias}
		if col, ok := e.(plan.Col); ok && col.Name == alias {
			it.Name = ""
		}
		if containsAgg(ke) {
			b.fail(k.Pos(), "GROUP BY cannot contain an aggregate function", "")
			continue
		}
		sc.addKey(it)
	}
	// The select list: aggregates become references.
	post := &exprCtx{b: b, clause: "the select list", agg: sc}
	items := make([]plan.Item, len(s.Items))
	for i, it := range s.Items {
		b.atItem(i)
		sc.top, sc.alias = it.Expr, ""
		if it.Alias != nil {
			sc.alias = it.Alias.Name
		}
		items[i] = plan.Item{Expr: post.expr(it.Expr)}
		if it.Alias != nil {
			items[i].Name = it.Alias.Name
		}
	}
	sc.top, sc.alias = nil, ""
	var having rowTest
	if s.Having != nil {
		hc := &exprCtx{b: b, clause: "HAVING", agg: sc}
		having = hc.predicate(s.Having, s.From, scopes, false)
	}
	var out plan.Node = plan.Aggregate{Input: n, Keys: sc.keys, Aggs: sc.aggs}
	if having != nil {
		out = having(out, false)
	}
	out = values.apply(out)
	if isIdentity(items, sc) {
		return out
	}
	for i := range items {
		if col, ok := items[i].Expr.(plan.Col); ok && col.Table == "" && col.Name == items[i].Name {
			items[i].Name = ""
		}
	}
	return plan.Project{Input: out, Items: items}
}

// isIdentity reports whether the select list is the keys and then the
// aggregates, each under its own name, so that no Project is needed.
func isIdentity(items []plan.Item, sc *aggScope) bool {
	names := append(append([]string{}, sc.keyNames...), aggNames(sc)...)
	if len(items) != len(names) {
		return false
	}
	for i, it := range items {
		col, ok := it.Expr.(plan.Col)
		if !ok || col.Table != "" || col.Name != names[i] || it.Name != "" && it.Name != names[i] {
			return false
		}
	}
	return true
}

func aggNames(sc *aggScope) []string {
	out := make([]string, len(sc.aggs))
	for i, a := range sc.aggs {
		out[i] = sc.aggText[aggCall(a)]
	}
	return out
}

func aggCall(a plan.Agg) string {
	a.Name = ""
	return a.String()
}

// groupKey resolves a GROUP BY entry: an ordinal or an alias of the select
// list stands for that item's expression. It returns the expression and
// the alias of the select item it matches, if any.
func (b *binder) groupKey(k ast.Expr, items []*ast.SelectItem) (ast.Expr, string) {
	if l, ok := k.(*ast.Literal); ok && l.Kind == ast.LitInt {
		v, err := literalValue(l)
		i := 0
		if err == nil {
			i = int(v.Int())
		}
		if i < 1 || i > len(items) {
			b.fail(l.Pos(), "GROUP BY position "+l.Value+" is not in the select list", "")
			return nil, ""
		}
		it := items[i-1]
		return it.Expr, aliasOf(it)
	}
	if ref, ok := k.(*ast.ColumnRef); ok && len(ref.Parts) == 1 {
		for _, it := range items {
			if it.Alias != nil && it.Alias.Name == ref.Parts[0].Name {
				if _, isCol := it.Expr.(*ast.ColumnRef); !isCol {
					return it.Expr, it.Alias.Name
				}
			}
		}
	}
	text := ast.String(k)
	for _, it := range items {
		if ast.String(it.Expr) == text {
			return k, aliasOf(it)
		}
	}
	return k, ""
}

func aliasOf(it *ast.SelectItem) string {
	if it.Alias != nil {
		return it.Alias.Name
	}
	return ""
}

// ---------------------------------------------------------------------------
// FROM

func (b *binder) from(r ast.TableRef, sc *scope) plan.Node {
	switch r := r.(type) {
	case *ast.TableName:
		return b.tableName(r, sc)
	case *ast.TableFunc:
		return b.tableFunc(r)
	case *ast.Subquery:
		n := b.query(r.Query, sc)
		if r.Alias != nil {
			n = b.alias(n, r.Alias)
		}
		return n
	case *ast.Join:
		return b.join(r, sc)
	}
	b.fail(r.Pos(), "unsupported FROM item", "")
	return plan.Union{}
}

// alias qualifies the columns of n with name.
func (b *binder) alias(n plan.Node, id *ast.Ident) plan.Node { return Alias(n, id.Name) }

func (b *binder) tableName(r *ast.TableName, sc *scope) plan.Node {
	name, resolved := b.resolve(r.Name)
	if !resolved {
		return plan.Union{}
	}
	if r.Travel != nil {
		older := b.timeTravel(r, name, sc)
		if r.Alias != nil {
			older = b.alias(older, r.Alias)
		}
		return older
	}
	var n plan.Node
	if cte, ok := sc.lookup(name); ok {
		n = Alias(cte, name)
	} else if view, ok := b.tempView(r.Name.Pos(), name); ok {
		n = Alias(view, name)
	} else if v, ok := b.cfg.Views[name]; ok {
		n = Alias(v, name)
	} else if isLocation(name) {
		n = b.external(r.Name.Pos(), name)
	} else {
		if b.cfg.CheckTables && !b.tables[name] {
			cands := append(sortedKeys(b.tables), sc.names()...)
			cands = append(cands, sortedKeys(b.cfg.Views)...)
			cands = append(cands, sortedKeys(b.shared.views)...)
			b.fail(r.Name.Pos(), "unknown table "+name, DidYouMean(name, cands))
		}
		n = plan.Scan{Table: name}
	}
	if r.Alias != nil {
		n = b.alias(n, r.Alias)
	}
	return n
}

// resolve returns the name to bind for a table named in FROM. An
// unqualified name is itself. A qualified name (schema.table or
// catalog.schema.table) is resolved in two steps:
//
//  1. the whole dotted name, when a view or table carries it: that is how
//     a SQL project offers the tables of its other pipelines;
//  2. with this pipeline's catalog and schema stripped from the front,
//     which is how a query names a table of its own pipeline in full.
//
// It reports the error itself and returns false when neither works.
func (queryBinder *binder) resolve(objectName ast.ObjectName) (string, bool) {
	parts := make([]string, len(objectName))
	for i, ident := range objectName {
		parts[i] = ident.Name
	}
	if len(parts) == 1 {
		return parts[0], true
	}
	full := strings.Join(parts, ".")
	if queryBinder.known(full) {
		return full, true
	}
	rest := parts
	if len(rest) == 3 && queryBinder.cfg.Catalog != "" && rest[0] == queryBinder.cfg.Catalog {
		rest = rest[1:]
	}
	if len(rest) == 2 && queryBinder.cfg.Schema != "" && rest[0] == queryBinder.cfg.Schema {
		rest = rest[1:]
	}
	if len(rest) == 1 {
		return rest[0], true
	}
	hint := "use the table name"
	if queryBinder.cfg.Schema != "" {
		hint = "this pipeline is " + queryBinder.cfg.Catalog + "." + queryBinder.cfg.Schema
		if suggestion := DidYouMean(full, queryBinder.qualified()); suggestion != "" {
			hint = suggestion + " (" + hint + ")"
		}
	}
	queryBinder.fail(objectName.Pos(), "unknown table "+full, hint)
	return "", false
}

// known reports whether a name is a table or a view the binder can bind.
func (queryBinder *binder) known(name string) bool {
	if queryBinder.tables[name] {
		return true
	}
	if _, ok := queryBinder.shared.views[name]; ok {
		return true
	}
	_, ok := queryBinder.cfg.Views[name]
	return ok
}

// qualified lists the three-level names a query may use here: the views
// registered under one, and this pipeline's own tables.
func (queryBinder *binder) qualified() []string {
	var out []string
	for name := range queryBinder.cfg.Views {
		if strings.Contains(name, ".") {
			out = append(out, name)
		}
	}
	if queryBinder.cfg.Schema != "" {
		for name := range queryBinder.tables {
			out = append(out, queryBinder.cfg.Catalog+"."+queryBinder.cfg.Schema+"."+name)
		}
	}
	slices.Sort(out)
	return out
}

// isLocation reports whether a table name is a location (a URL or a path)
// rather than a pipeline table. Keep it the same as isLocation in package
// stream.
func isLocation(name string) bool {
	return strings.Contains(name, "://") || strings.HasPrefix(name, "/") || strings.HasPrefix(name, "./") ||
		isOSPath(name)
}

// isOSPath reports whether s is a path in the form of this system that
// the checks above miss. On Windows that is C:\x, C:/x, \\server\share,
// \x and .\x. On Unix it adds nothing: the checks above cover it.
func isOSPath(s string) bool {
	sep := string(filepath.Separator)
	return filepath.IsAbs(s) || strings.HasPrefix(s, sep) || strings.HasPrefix(s, "."+sep)
}

func (b *binder) external(pos ast.Pos, loc string) plan.Node {
	if b.cfg.Sources == nil {
		b.fail(pos, "cannot read the table at "+loc+": no source factory is configured", "")
		return plan.Union{}
	}
	src, err := b.cfg.Sources.ReadTable(loc)
	if err != nil {
		b.fail(pos, err.Error(), "")
		return plan.Union{}
	}
	return plan.Scan{Source: src}
}

// tableFunc binds a table function in FROM.
func (queryBinder *binder) tableFunc(call *ast.TableFunc) plan.Node {
	switch call.Name {
	case "read_files":
		return queryBinder.readFiles(call)
	case "read_delta", "read_kafka":
		return queryBinder.connector(call)
	case "read_manual":
		return queryBinder.readManual(call)
	case "table_changes":
		return queryBinder.tableChanges(call)
	}
	queryBinder.fail(call.Pos(), "unknown table function "+call.Name, DidYouMean(call.Name, []string{"read_files", "read_manual", "read_delta", "read_kafka", "table_changes"}))
	return plan.Union{}
}

// readManual binds read_manual('CSV text with a header').
func (queryBinder *binder) readManual(call *ast.TableFunc) plan.Node {
	place := call.Pos()
	var text *ast.Literal
	if len(call.Args) == 1 {
		place = call.Args[0].Pos()
		text, _ = call.Args[0].(*ast.Literal)
	}
	if text == nil || text.Kind != ast.LitString {
		queryBinder.fail(place, "read_manual takes one string, the CSV text with its header", "read_manual('code,name\\nUS,United States')")
		return plan.Union{}
	}
	source, err := manual.New(queryBinder.sourceName("_manual"), text.Value)
	if err != nil {
		queryBinder.fail(place, "read_manual: "+err.Error(), "")
		return plan.Union{}
	}
	var scan plan.Node = plan.Scan{Source: source}
	if call.Alias != nil {
		scan = queryBinder.alias(scan, call.Alias)
	}
	return scan
}

// readFiles binds read_files(path, option => value, ...).
func (b *binder) readFiles(r *ast.TableFunc) plan.Node {
	var url string
	opts := map[string]string{}
	for i, a := range r.Args {
		if na, ok := a.(*ast.NamedArg); ok {
			l, ok := na.Value.(*ast.Literal)
			if !ok {
				b.fail(na.Value.Pos(), "the option "+na.Name.Name+" must be a constant", "")
				continue
			}
			opts[strings.ToLower(na.Name.Name)] = l.Value
			continue
		}
		l, ok := a.(*ast.Literal)
		if i != 0 || !ok || l.Kind != ast.LitString {
			b.fail(a.Pos(), "read_files takes a path string, then name => value options", "read_files('s3://bucket/dir/', format => 'json')")
			continue
		}
		url = l.Value
	}
	if url == "" {
		b.fail(r.Pos(), "read_files needs a path", "read_files('s3://bucket/dir/', format => 'json')")
		return plan.Union{}
	}
	if b.cfg.Sources == nil {
		b.fail(r.Pos(), "read_files needs a source factory (bind.Config.Sources)", "")
		return plan.Union{}
	}
	if hints, found := b.fileHints[r]; found {
		if _, given := opts["schemahints"]; !given {
			opts["schemahints"] = hints
		}
	}
	name := b.sourceName("_files")
	src, err := b.cfg.Sources.ReadFiles(name, url, opts)
	if err != nil {
		b.fail(r.Pos(), err.Error(), "")
		return plan.Union{}
	}
	var n plan.Node = plan.Scan{Source: src}
	if r.Alias != nil {
		n = b.alias(n, r.Alias)
	}
	return n
}

var joinKinds = map[ast.JoinType]plan.JoinKind{
	ast.InnerJoin: plan.InnerJoin, ast.LeftJoin: plan.LeftJoin, ast.RightJoin: plan.RightJoin,
	ast.FullJoin: plan.FullJoin, ast.LeftSemiJoin: plan.SemiJoin, ast.LeftAntiJoin: plan.AntiJoin,
}

func (b *binder) join(j *ast.Join, sc *scope) plan.Node {
	left := b.from(j.Left, sc)
	right := b.from(j.Right, sc)
	kind, ok := joinKinds[j.Type]
	if !ok {
		b.fail(j.Pos(), j.Type.String()+" is not supported", "join ON an equality: a JOIN b ON a.k = b.k")
		return left
	}
	if len(j.Using) > 0 {
		b.fail(j.Using[0].Pos(), "JOIN ... USING is not supported", "write ON left.col = right.col")
		return left
	}
	c := &exprCtx{b: b, clause: "a join condition"}
	return plan.Join{Left: left, Right: right, Kind: kind, On: c.expr(j.On)}
}

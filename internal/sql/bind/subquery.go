package bind

import (
	"strconv"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// Subqueries in conditions. A condition of WHERE, joined to the rest with
// AND, may test a subquery:
//
//	x IN (SELECT v FROM s)                   a semi join ON x = v
//	EXISTS (SELECT ... FROM s WHERE s.k = t.k) a semi join ON s.k = t.k
//	NOT EXISTS (...)                         an anti join
//	x NOT IN (SELECT v FROM s)               two anti joins (see notIn)
//
// A subquery of EXISTS, or of IN with a correlated condition, reads the
// outer query's columns in its WHERE: the conditions that name a table of
// the outer query (t.k), and no table of the subquery's own FROM, are the
// correlated ones, and they become the condition of the join. The other
// conditions stay in the subquery.

// subqueryValue is the name of the column of an IN subquery, under the
// subquery's own alias, so that it cannot clash with a column of the
// outer query.
const subqueryValue = "__value"

// where binds the WHERE clause of s over n.
func (queryBinder *binder) where(input plan.Node, selection *ast.Select, scopes *scope) plan.Node {
	return queryBinder.filter(input, astConjuncts(selection.Where), selection.From, scopes)
}

// filter binds the conditions of a WHERE clause over n, which from reads.
func (queryBinder *binder) filter(input plan.Node, conditions []ast.Expr, from ast.TableRef, scopes *scope) plan.Node {
	var plain []ast.Expr
	var tests []ast.Expr
	for _, condition := range conditions {
		if _, _, isTest := subqueryTest(condition); isTest {
			tests = append(tests, condition)
			continue
		}
		plain = append(plain, condition)
	}
	if len(plain) > 0 {
		exprBinder := &exprCtx{b: queryBinder, clause: "WHERE"}
		conditions := make([]plan.Expr, len(plain))
		for index, condition := range plain {
			conditions[index] = exprBinder.expr(condition)
		}
		input = plan.Filter{Input: input, Cond: plan.And(conditions...)}
	}
	for _, test := range tests {
		input = queryBinder.subqueryJoin(input, test, from, scopes)
	}
	return input
}

// astConjuncts splits a condition at its top-level ANDs.
func astConjuncts(condition ast.Expr) []ast.Expr {
	if binary, isAnd := condition.(*ast.Binary); isAnd && binary.Op == ast.OpAnd {
		return append(astConjuncts(binary.X), astConjuncts(binary.Y)...)
	}
	return []ast.Expr{condition}
}

// subqueryTest reads a condition that tests a subquery: IN or EXISTS, under
// any number of NOTs. It returns the test and whether it is negated.
func subqueryTest(condition ast.Expr) (ast.Expr, bool, bool) {
	negated := false
	for {
		switch typed := condition.(type) {
		case *ast.Unary:
			if typed.Op != ast.OpNot {
				return nil, false, false
			}
			negated = !negated
			condition = typed.X
		case *ast.InSubquery:
			return typed, negated != typed.Not, true
		case *ast.Exists:
			return typed, negated, true
		default:
			return nil, false, false
		}
	}
}

// subqueryJoin binds one test of a subquery as a join of n with it.
func (queryBinder *binder) subqueryJoin(input plan.Node, condition ast.Expr, outerFrom ast.TableRef, scopes *scope) plan.Node {
	test, negated, _ := subqueryTest(condition)
	queryBinder.subqueries++
	alias := "__subquery" + strconv.Itoa(queryBinder.subqueries)
	var query *ast.Query
	var value ast.Expr // IN: the outer value
	switch typed := test.(type) {
	case *ast.InSubquery:
		query, value = typed.Query, typed.Value
	case *ast.Exists:
		query = typed.Query
	}
	kind := plan.SemiJoin
	if negated {
		kind = plan.AntiJoin
	}
	outer := qualifiers(outerFrom)
	selection, correlated, rest := queryBinder.correlation(query, outer)
	if queryBinder.outerReferences(query, outer, selection) {
		return input
	}
	outerCtx := &exprCtx{b: queryBinder, clause: "WHERE"}
	if len(correlated) == 0 {
		if value == nil {
			// EXISTS of a subquery that does not read the outer query: every
			// row of n, or none, by whether it has a row.
			return plan.Join{Left: input, Right: queryBinder.query(query, scopes), Kind: kind}
		}
		named, valid := queryBinder.singleColumn(query)
		if !valid {
			return input
		}
		right := Alias(queryBinder.query(named, scopes), alias)
		match := plan.Eq(outerCtx.expr(value), plan.Col{Table: alias, Name: subqueryValue})
		if kind == plan.AntiJoin {
			return queryBinder.notIn(input, right, outerCtx.expr(value), match, alias)
		}
		return plan.Join{Left: input, Right: right, Kind: kind, On: match}
	}
	if value != nil && negated {
		queryBinder.fail(test.Pos(), "NOT IN over a subquery that reads the outer query is not supported", "write NOT EXISTS (SELECT ... WHERE v = x AND ...), which has no NULL rule")
		return input
	}
	if value != nil {
		if _, valid := queryBinder.nameColumn(selection); !valid {
			return input
		}
	}
	// Names that no qualifier says the side of are the subquery's own
	// when its FROM is one table, and the outer query's when its FROM is.
	innerName, outerName := single(selection.From), single(outerFrom)
	right := queryBinder.filter(queryBinder.from(selection.From, scopes), rest, selection.From, scopes)
	onBinder := &exprCtx{b: queryBinder, clause: "WHERE"}
	var conditions []plan.Expr
	for _, condition := range correlated {
		conditions = append(conditions, onBinder.expr(qualify(condition, innerName)))
	}
	if value != nil {
		conditions = append(conditions, plan.Eq(onBinder.expr(qualify(value, outerName)), onBinder.expr(qualify(selection.Items[0].Expr, innerName))))
	}
	return plan.Join{Left: input, Right: right, Kind: kind, On: plan.And(conditions...)}
}

// notIn binds x NOT IN (subquery), with the subquery's column under alias.
// A row is kept when the subquery has no row; else only when x is not NULL,
// x is not in the subquery, and the subquery has no NULL, because x NOT IN
// a list with a NULL is never true. So: an anti join on x = value, then an
// anti join on whether x is NULL with a list that has 0 when the subquery
// has a row, and 1 when it has a NULL.
func (queryBinder *binder) notIn(input, subquery plan.Node, value, match plan.Expr, alias string) plan.Node {
	absent := plan.Join{Left: input, Right: subquery, Kind: plan.AntiJoin, On: match}
	blocks := alias + "_nulls"
	column := plan.Col{Table: alias, Name: subqueryValue}
	blockers := Alias(plan.Union{Inputs: []plan.Node{
		plan.Project{Input: subquery, Items: []plan.Item{{Expr: plan.Lit{Value: row.Int(0)}, Name: "blocks"}}},
		plan.Project{Input: plan.Filter{Input: subquery, Cond: plan.IsNull(column)},
			Items: []plan.Item{{Expr: plan.Lit{Value: row.Int(1)}, Name: "blocks"}}},
	}}, blocks)
	nullness := plan.Case{Whens: []plan.When{{Cond: plan.IsNull(value), Then: plan.Lit{Value: row.Int(0)}}}, Else: plan.Lit{Value: row.Int(1)}}
	return plan.Join{Left: absent, Right: blockers, Kind: plan.AntiJoin, On: plan.Eq(nullness, plan.Col{Table: blocks, Name: "blocks"})}
}

// correlation splits the WHERE of a subquery into the conditions that read
// the outer query and the rest. It returns the subquery's SELECT when it is
// one; a correlated subquery must be a plain SELECT.
func (queryBinder *binder) correlation(query *ast.Query, outer map[string]bool) (*ast.Select, []ast.Expr, []ast.Expr) {
	selection, isSelect := query.Body.(*ast.Select)
	if !isSelect || len(query.With) > 0 || selection.From == nil {
		return nil, nil, nil
	}
	inner := qualifiers(selection.From)
	var correlated, rest []ast.Expr
	if selection.Where != nil {
		for _, condition := range astConjuncts(selection.Where) {
			if readsOuter(condition, outer, inner) {
				correlated = append(correlated, condition)
			} else {
				rest = append(rest, condition)
			}
		}
	}
	if len(correlated) == 0 {
		return selection, nil, nil
	}
	if len(selection.GroupBy) > 0 || selection.GroupByAll || selection.Having != nil || selection.Qualify != nil || hasAggregate(selection.Items) {
		queryBinder.fail(correlated[0].Pos(), "a subquery that reads the outer query cannot group or aggregate", "group in a temporary view or a CTE, and test that")
		return selection, nil, nil
	}
	return selection, correlated, rest
}

// outerReferences reports a subquery that reads the outer query anywhere
// but in the correlated conditions of its WHERE, and returns whether it
// did.
func (queryBinder *binder) outerReferences(query *ast.Query, outer map[string]bool, selection *ast.Select) bool {
	inner := map[string]bool{}
	if selection != nil {
		inner = qualifiers(selection.From)
	}
	found := false
	check := func(node ast.Node) {
		ast.Inspect(node, func(node ast.Node) bool {
			if found {
				return false
			}
			if reference, isColumn := node.(*ast.ColumnRef); isColumn && len(reference.Parts) == 2 &&
				outer[reference.Parts[0].Name] && !inner[reference.Parts[0].Name] {
				queryBinder.fail(reference.Pos(), "a subquery can read the outer query's columns only in its WHERE, in conditions joined with AND",
					"move the condition on "+ast.String(reference)+" to the subquery's WHERE")
				found = true
			}
			return true
		})
	}
	if selection == nil {
		check(query)
		return found
	}
	for _, item := range selection.Items {
		check(item.Expr)
	}
	check(selection.From)
	for _, key := range selection.GroupBy {
		check(key)
	}
	if selection.Having != nil {
		check(selection.Having)
	}
	if selection.Where != nil {
		for _, condition := range astConjuncts(selection.Where) {
			if !readsOuter(condition, outer, inner) {
				continue
			}
			// A correlated condition may read the outer query, but not in
			// a subquery of its own.
			ast.Inspect(condition, func(node ast.Node) bool {
				if nested, isQuery := node.(*ast.Query); isQuery && !found {
					check(nested)
					return false
				}
				return true
			})
		}
	}
	return found
}

// singleColumn returns the query of an IN subquery with its one column
// named subqueryValue.
func (queryBinder *binder) singleColumn(query *ast.Query) (*ast.Query, bool) {
	named := *query
	body, valid := queryBinder.nameColumn(query.Body)
	named.Body = body
	return &named, valid
}

func (queryBinder *binder) nameColumn(body ast.SetExpr) (ast.SetExpr, bool) {
	switch typed := body.(type) {
	case *ast.Select:
		if len(typed.Items) != 1 {
			queryBinder.fail(typed.Pos(), "the subquery of IN must select one column", "")
			return body, false
		}
		if _, isStar := typed.Items[0].Expr.(*ast.Star); isStar {
			queryBinder.fail(typed.Items[0].Pos(), "the subquery of IN must name its column", "write SELECT id FROM ..., not SELECT *")
			return body, false
		}
		named := *typed
		named.Items = []*ast.SelectItem{{Expr: typed.Items[0].Expr, Alias: &ast.Ident{NamePos: typed.Items[0].Pos(), Name: subqueryValue}}}
		return &named, true
	case *ast.SetOp:
		left, valid := queryBinder.nameColumn(typed.Left)
		named := *typed
		named.Left = left
		return &named, valid
	case *ast.Query:
		return queryBinder.singleColumn(typed)
	}
	return body, false
}

// qualifiers returns the names a FROM clause gives its tables: aliases,
// and the names of tables read without one.
func qualifiers(from ast.TableRef) map[string]bool {
	names := map[string]bool{}
	var walk func(ast.TableRef)
	walk = func(ref ast.TableRef) {
		switch typed := ref.(type) {
		case *ast.TableName:
			if typed.Alias != nil {
				names[typed.Alias.Name] = true
			} else {
				names[typed.Name.Last()] = true
			}
		case *ast.TableFunc:
			if typed.Alias != nil {
				names[typed.Alias.Name] = true
			}
		case *ast.Subquery:
			if typed.Alias != nil {
				names[typed.Alias.Name] = true
			}
		case *ast.Join:
			walk(typed.Left)
			walk(typed.Right)
		}
	}
	walk(from)
	return names
}

// single returns the qualifier of a FROM clause of one table, or "".
func single(from ast.TableRef) string {
	if _, isJoin := from.(*ast.Join); isJoin {
		return ""
	}
	for name := range qualifiers(from) {
		return name
	}
	return ""
}

// readsOuter reports whether a condition names a table of the outer query
// that the subquery's own FROM does not name.
func readsOuter(condition ast.Expr, outer, inner map[string]bool) bool {
	found := false
	ast.Inspect(condition, func(node ast.Node) bool {
		if _, isQuery := node.(*ast.Query); isQuery {
			return false
		}
		if reference, isColumn := node.(*ast.ColumnRef); isColumn && len(reference.Parts) == 2 &&
			outer[reference.Parts[0].Name] && !inner[reference.Parts[0].Name] {
			found = true
		}
		return !found
	})
	return found
}

func hasAggregate(items []*ast.SelectItem) bool {
	for _, item := range items {
		if containsAgg(item.Expr) {
			return true
		}
	}
	return false
}

// qualify returns expression with each column that names no table given
// the qualifier, when there is one. It copies what it changes and leaves
// the expression it is given as it is.
func qualify(expression ast.Expr, qualifier string) ast.Expr {
	if qualifier == "" || expression == nil {
		return expression
	}
	switch typed := expression.(type) {
	case *ast.ColumnRef:
		if len(typed.Parts) != 1 {
			return typed
		}
		return &ast.ColumnRef{Parts: []*ast.Ident{{NamePos: typed.Pos(), Name: qualifier}, typed.Parts[0]}}
	case *ast.Binary:
		copied := *typed
		copied.X, copied.Y = qualify(typed.X, qualifier), qualify(typed.Y, qualifier)
		return &copied
	case *ast.Unary:
		copied := *typed
		copied.X = qualify(typed.X, qualifier)
		return &copied
	case *ast.IsNull:
		copied := *typed
		copied.X = qualify(typed.X, qualifier)
		return &copied
	case *ast.InList:
		copied := *typed
		copied.X = qualify(typed.X, qualifier)
		copied.List = qualifyAll(typed.List, qualifier)
		return &copied
	case *ast.Between:
		copied := *typed
		copied.X, copied.Lo, copied.Hi = qualify(typed.X, qualifier), qualify(typed.Lo, qualifier), qualify(typed.Hi, qualifier)
		return &copied
	case *ast.Like:
		copied := *typed
		copied.X, copied.Pattern = qualify(typed.X, qualifier), qualify(typed.Pattern, qualifier)
		return &copied
	case *ast.Cast:
		copied := *typed
		copied.X = qualify(typed.X, qualifier)
		return &copied
	case *ast.Subscript:
		copied := *typed
		copied.Collection, copied.Index = qualify(typed.Collection, qualifier), qualify(typed.Index, qualifier)
		return &copied
	case *ast.FieldAccess:
		copied := *typed
		copied.Struct = qualify(typed.Struct, qualifier)
		return &copied
	case *ast.FuncCall:
		copied := *typed
		copied.Args = qualifyAll(typed.Args, qualifier)
		return &copied
	case *ast.Case:
		copied := *typed
		if typed.Operand != nil {
			copied.Operand = qualify(typed.Operand, qualifier)
		}
		copied.Whens = make([]*ast.When, len(typed.Whens))
		for index, when := range typed.Whens {
			copied.Whens[index] = &ast.When{When: when.When, Cond: qualify(when.Cond, qualifier), Result: qualify(when.Result, qualifier)}
		}
		if typed.Else != nil {
			copied.Else = qualify(typed.Else, qualifier)
		}
		return &copied
	}
	return expression
}

func qualifyAll(expressions []ast.Expr, qualifier string) []ast.Expr {
	out := make([]ast.Expr, len(expressions))
	for index, expression := range expressions {
		out[index] = qualify(expression, qualifier)
	}
	return out
}

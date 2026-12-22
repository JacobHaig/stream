package bind

import (
	"strconv"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// Subqueries in conditions. WHERE and HAVING can test a subquery:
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
		if hasSubquery(condition) {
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
	if len(tests) > 0 {
		ctx := &exprCtx{b: queryBinder, clause: "WHERE"}
		for _, test := range tests {
			input = ctx.predicate(test, from, scopes, false)(input, false)
		}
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

// A rowTest keeps rows for which a predicate is TRUE. Its complement
// keeps FALSE and UNKNOWN. This differs from SQL NOT, which propagates
// UNKNOWN. Bind first so HAVING can register every aggregate before the
// input of the test is built.
type rowTest func(input plan.Node, complement bool) plan.Node

func hasSubquery(condition ast.Expr) bool {
	found := false
	ast.Inspect(condition, func(node ast.Node) bool {
		switch node.(type) {
		case *ast.Query:
			return false
		case *ast.InSubquery, *ast.Exists:
			found = true
		}
		return !found
	})
	return found
}

func (ctx *exprCtx) predicate(condition ast.Expr, from ast.TableRef, scopes *scope, negated bool) rowTest {
	if hasSubquery(condition) {
		switch typed := condition.(type) {
		case *ast.Unary:
			if typed.Op == ast.OpNot {
				return ctx.predicate(typed.X, from, scopes, !negated)
			}
		case *ast.Binary:
			if typed.Op == ast.OpOr || typed.Op == ast.OpAnd {
				// Push SQL NOT down with De Morgan's laws.
				either := (typed.Op == ast.OpOr) != negated
				left := ctx.predicate(typed.X, from, scopes, negated)
				right := ctx.predicate(typed.Y, from, scopes, negated)
				return ctx.combineTests(typed, from, either, left, right)
			}
		case *ast.InSubquery:
			return ctx.subqueryTest(typed, typed.Query, typed.Value, negated != typed.Not, from, scopes)
		case *ast.Exists:
			return ctx.subqueryTest(typed, typed.Query, nil, negated, from, scopes)
		}
	}
	bound := ctx.expr(condition)
	if negated {
		bound = plan.Not(bound)
	}
	return func(input plan.Node, complement bool) plan.Node {
		predicate := bound
		if complement {
			predicate = plan.Or(plan.Not(bound), plan.IsNull(bound))
		}
		return plan.Filter{Input: input, Cond: predicate}
	}
}

// For A OR B, take A plus B over the rows A did not keep. UNION ALL
// then preserves duplicates even when both sides match or one is NULL.
// The complement of an AND needs the same split with both tests reversed.
func (ctx *exprCtx) combineTests(condition *ast.Binary, from ast.TableRef, either bool, left, right rowTest) rowTest {
	return func(input plan.Node, complement bool) plan.Node {
		if len(ctx.b.errs) > 0 {
			return input
		}
		if either == complement {
			return right(left(input, complement), complement)
		}
		if _, joined := from.(*ast.Join); joined {
			ctx.b.fail(condition.Pos(), "OR with a subquery cannot preserve multiple table qualifiers through UNION ALL", "put the join in a CTE and filter the CTE")
			return input
		}
		if !complement {
			if joined, fused := eitherMembership(input, condition.X, condition.Y, left, right); fused {
				return joined
			}
			if joined, fused := eitherMembership(input, condition.Y, condition.X, right, left); fused {
				return joined
			}
		}
		matched := left(input, complement)
		rest := right(left(input, !complement), complement)
		var union plan.Node = plan.Union{Inputs: []plan.Node{matched, rest}}
		// Each split copies its input. A chain of ANDs of ORs can double
		// the plan at every step. Stop before expanding the next copy.
		size := 0
		walkPlan(union, func(plan.Node) { size++ })
		if size > 4096 {
			ctx.b.fail(condition.Pos(), "OR with subqueries expands to more than 4096 plan nodes", "split the filters across materialized views")
			return input
		}
		if name := single(from); name != "" {
			union = Alias(union, name)
		}
		return union
	}
}

// Fuse a plain condition and one keyed membership test. Other shapes
// (including the two anti joins of NOT IN) still need the disjoint split.
func eitherMembership(input plan.Node, plain, test ast.Expr, filter, membershipTest rowTest) (plan.Join, bool) {
	if hasSubquery(plain) {
		return plan.Join{}, false
	}
	switch test.(type) {
	case *ast.InSubquery, *ast.Exists:
	default:
		return plan.Join{}, false
	}
	join, ok := membershipTest(input, false).(plan.Join)
	if !ok || join.Kind != plan.SemiJoin || join.On == nil {
		return plan.Join{}, false
	}
	join.PassIf = filter(input, false).(plan.Filter).Cond
	return join, true
}

func unchanged(input plan.Node, _ bool) plan.Node { return input }

func membership(right plan.Node, match plan.Expr, negated bool) rowTest {
	return func(input plan.Node, complement bool) plan.Node {
		kind := plan.SemiJoin
		if negated != complement {
			kind = plan.AntiJoin
		}
		return plan.Join{Left: input, Right: right, Kind: kind, On: match}
	}
}

// subqueryTest binds a leaf after pushing SQL NOT down to it.
func (outerCtx *exprCtx) subqueryTest(test ast.Expr, query *ast.Query, value ast.Expr, negated bool, outerFrom ast.TableRef, scopes *scope) rowTest {
	queryBinder := outerCtx.b
	queryBinder.subqueries++
	alias := "__subquery" + strconv.Itoa(queryBinder.subqueries)
	outer := qualifiers(outerFrom)
	selection, correlated, rest := queryBinder.correlation(query, outer)
	if queryBinder.outerReferences(query, outer, selection) {
		return unchanged
	}

	if len(correlated) == 0 {
		if value == nil {
			// EXISTS of a subquery that does not read the outer query: every
			// row of n, or none, by whether it has a row.
			return membership(queryBinder.query(query, scopes), nil, negated)
		}
		named, valid := queryBinder.singleColumn(query)
		if !valid {
			return unchanged
		}
		right := Alias(queryBinder.query(named, scopes), alias)
		left, column := outerCtx.expr(value), plan.Col{Table: alias, Name: subqueryValue}
		match := plan.Eq(left, column)
		if !negated {
			return membership(right, match, false)
		}
		return func(input plan.Node, complement bool) plan.Node {
			if complement {
				// NOT IN fails if any comparison is TRUE or UNKNOWN.
				return plan.Join{Left: input, Right: right, Kind: plan.SemiJoin, On: plan.Or(match, plan.IsNull(left), plan.IsNull(column))}
			}
			return queryBinder.notIn(input, right, left, match, alias)
		}
	}
	if query.Limit != nil {
		queryBinder.fail(query.Limit.Pos(), "LIMIT in a correlated subquery would need a separate limit per outer row", "remove LIMIT or rank the inner rows in a CTE")
		return unchanged
	}
	if value != nil && negated {
		queryBinder.fail(test.Pos(), "NOT IN over a subquery that reads the outer query is not supported because NULL blockers depend on each outer row", "write NOT EXISTS (SELECT ... WHERE (v = x OR v IS NULL OR x IS NULL) AND ...)")
		return unchanged
	}
	if value != nil {
		if _, valid := queryBinder.nameColumn(selection); !valid {
			return unchanged
		}
	}
	// Names that no qualifier says the side of are the subquery's own
	// when its FROM is one table, and the outer query's when its FROM is.
	innerName, outerName := single(selection.From), single(outerFrom)
	right := queryBinder.filter(queryBinder.from(selection.From, scopes), rest, selection.From, scopes)
	onBinder := &exprCtx{b: queryBinder, clause: "WHERE", outerGroups: outerCtx.agg, outerTable: outerName}
	var conditions []plan.Expr
	for _, condition := range correlated {
		conditions = append(conditions, onBinder.expr(qualify(condition, innerName)))
	}
	if value != nil {
		var left plan.Expr
		if outerCtx.agg != nil {
			left = outerCtx.expr(value)
			if column, ok := left.(plan.Col); ok {
				column.Table = outerName
				left = column
			}
		} else {
			left = onBinder.expr(qualify(value, outerName))
		}
		conditions = append(conditions, plan.Eq(left, onBinder.expr(qualify(selection.Items[0].Expr, innerName))))
	}
	check := membership(right, plan.And(conditions...), negated)
	if outerCtx.agg != nil && outerName != "" {
		return func(input plan.Node, complement bool) plan.Node { return check(Alias(input, outerName), complement) }
	}
	return check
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
	correlated, rest := splitCorrelation(selection, outer)
	if len(correlated) == 0 {
		return selection, nil, nil
	}
	if len(selection.GroupBy) > 0 || selection.GroupByAll || selection.Having != nil || selection.Qualify != nil || hasAggregate(selection.Items) {
		queryBinder.fail(correlated[0].Pos(), "a subquery that reads the outer query cannot group or aggregate because its WHERE becomes a join after grouping", "group in a temporary view or a CTE, and test that")
		return selection, nil, nil
	}
	return selection, correlated, rest
}

func splitCorrelation(selection *ast.Select, outer map[string]bool) ([]ast.Expr, []ast.Expr) {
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
	return correlated, rest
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

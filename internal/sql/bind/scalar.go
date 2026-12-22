package bind

import (
	"strconv"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// Collect each scalar at its own SELECT level. WHERE reads the joined
// value before filtering. A select item reads it after grouping.
type scalarJoins struct {
	joins  []plan.Join
	hidden []string
}

func (set scalarJoins) apply(input plan.Node) plan.Node {
	for _, join := range set.joins {
		join.Left = input
		input = join
	}
	return input
}

func (set *scalarJoins) collect(queryBinder *binder, expression ast.Expr, from ast.TableRef, scopes *scope, grouped bool) {
	ast.Inspect(expression, func(node ast.Node) bool {
		if _, nested := node.(*ast.Query); nested {
			return false
		}
		scalar, found := node.(*ast.Subquery)
		if !found {
			return true
		}
		if queryBinder.scalars == nil {
			queryBinder.scalars = map[*ast.Subquery]plan.Expr{}
		}
		queryBinder.scalars[scalar] = set.bind(queryBinder, scalar, from, scopes, grouped)
		return false
	})
}

func (set *scalarJoins) bind(queryBinder *binder, scalar *ast.Subquery, from ast.TableRef, scopes *scope, grouped bool) plan.Expr {
	query := scalar.Query
	selection, _ := query.Body.(*ast.Select)
	outer := qualifiers(from)
	if queryBinder.outerReferences(query, outer, selection) {
		return null
	}
	queryBinder.subqueries++
	name := "__scalar" + strconv.Itoa(queryBinder.subqueries)
	var correlated, rest []ast.Expr
	var aggregate *ast.FuncCall
	if selection != nil {
		if len(selection.Items) != 1 {
			queryBinder.fail(selection.Pos(), "a scalar subquery must select one column", "")
			return null
		}
		aggregate, _ = selection.Items[0].Expr.(*ast.FuncCall)
		correlated, rest = splitCorrelation(selection, outer)
	}
	join := plan.Join{Kind: plan.LeftJoin}
	if len(correlated) == 0 {
		join.Right = plan.Scalar{Input: queryBinder.query(query, scopes), Name: name, Pos: queryBinder.pos(scalar.Pos())}
	} else {
		if grouped {
			queryBinder.fail(scalar.Pos(), "a correlated scalar subquery cannot read a grouped outer SELECT", "put the grouped result in a CTE first")
			return null
		}
		if !simpleAggregate(query, selection, aggregate) {
			queryBinder.fail(scalar.Pos(), "a correlated scalar subquery needs a single aggregate and equality keys without grouping or LIMIT", "group the inner query in a CTE and LEFT JOIN it")
			return null
		}
		join = set.groupedJoin(queryBinder, selection, outer, correlated, rest, scopes, name)
		if join.Right == nil {
			return null
		}
	}
	join.Scalar = true
	set.joins = append(set.joins, join)
	set.hidden = append(set.hidden, name)
	value := plan.Col{Name: name, Pos: queryBinder.pos(scalar.Pos())}
	// Empty global groups disappear from the aggregate operator. COUNT
	// alone returns zero for an empty input, including an unmatched key.
	if aggregate != nil && (aggregate.Name == "count" || aggregate.Name == "count_if") && len(selection.GroupBy) == 0 && !selection.GroupByAll && selection.Having == nil {
		return plan.Call{Name: "coalesce", Args: []plan.Expr{value, plan.Lit{Value: row.Int(0)}}}
	}
	return value
}

func simpleAggregate(query *ast.Query, selection *ast.Select, call *ast.FuncCall) bool {
	if call == nil || call.Over != nil {
		return false
	}
	_, aggregate := plan.ParseAggFunc(call.Name)
	return aggregate && len(query.With) == 0 && query.Limit == nil && query.OrderBy == nil &&
		len(selection.GroupBy) == 0 && !selection.GroupByAll && selection.Having == nil && selection.Qualify == nil
}

// Each equality supplies one group key and one join condition. The left
// join keeps unmatched outer rows, including those with a NULL key.
func (set *scalarJoins) groupedJoin(queryBinder *binder, selection *ast.Select, outer map[string]bool, correlated, rest []ast.Expr, scopes *scope, name string) plan.Join {
	grouped := *selection
	grouped.Items = nil
	grouped.Where = nil
	inner := qualifiers(selection.From)
	var conditions []plan.Expr
	for index, condition := range correlated {
		local, remote := correlationKey(condition, outer, inner)
		if local == nil {
			queryBinder.fail(condition.Pos(), "a correlated scalar subquery needs equality between inner and outer columns", "group the inner query and join it explicitly")
			return plan.Join{}
		}
		key := name + "_key" + strconv.Itoa(index)
		grouped.GroupBy = append(grouped.GroupBy, local)
		grouped.Items = append(grouped.Items, &ast.SelectItem{Expr: local, Alias: &ast.Ident{Name: key}})
		set.hidden = append(set.hidden, key)
		column := (&exprCtx{b: queryBinder}).column(remote)
		conditions = append(conditions, plan.Eq(column, plan.Col{Name: key}))
	}
	grouped.Items = append(grouped.Items, &ast.SelectItem{Expr: selection.Items[0].Expr, Alias: &ast.Ident{Name: name}})
	for _, condition := range rest {
		if grouped.Where == nil {
			grouped.Where = condition
		} else {
			grouped.Where = &ast.Binary{Op: ast.OpAnd, X: grouped.Where, Y: condition}
		}
	}
	return plan.Join{Kind: plan.LeftJoin, Right: queryBinder.selectBlock(&grouped, scopes), On: plan.And(conditions...)}
}

func correlationKey(condition ast.Expr, outer, inner map[string]bool) (*ast.ColumnRef, *ast.ColumnRef) {
	equality, ok := condition.(*ast.Binary)
	if !ok || equality.Op != ast.OpEq {
		return nil, nil
	}
	local, localColumn := equality.X.(*ast.ColumnRef)
	remote, outerColumn := equality.Y.(*ast.ColumnRef)
	if !localColumn || !outerColumn {
		return nil, nil
	}
	if readsOuter(local, outer, inner) {
		local, remote = remote, local
	}
	if readsOuter(local, outer, inner) {
		return nil, nil
	}
	return local, remote
}

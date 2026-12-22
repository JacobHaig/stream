package bind

import (
	"strings"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// A filter on a ranking function keeps the first N ranks of a partition:
//
//	SELECT * EXCEPT (rn) FROM (
//	  SELECT *, row_number() OVER (PARTITION BY id ORDER BY ts DESC) AS rn
//	  FROM events
//	) WHERE rn = 1
//
//	SELECT * FROM events QUALIFY row_number() OVER (PARTITION BY id ORDER BY ts DESC) = 1
//
// A SELECT with a ranking function binds to a plan.RowNumber with no limit, and
// the filter, wherever it is written, gives it the limit once the whole
// query is bound (firstRows). A ranking function that no filter limits is an
// error then.

// windowCall is a window function of a SELECT: the call, and the column
// that holds its value.
type windowCall struct {
	call   *ast.FuncCall
	column string
}

// windowCalls returns the window functions of a SELECT's list and QUALIFY
// clause, each once, and whether there is any. It reports the forms the
// engine does not run, and leaves them out.
func (queryBinder *binder) windowCalls(selection *ast.Select) ([]windowCall, bool) {
	var calls []windowCall
	written := false
	seen := map[string]bool{}
	add := func(item *ast.SelectItem, expression ast.Expr) {
		ast.Inspect(expression, func(node ast.Node) bool {
			call, isCall := node.(*ast.FuncCall)
			if _, isQuery := node.(*ast.Query); isQuery {
				return false
			}
			if !isCall || call.Over == nil {
				return true
			}
			written = true
			text := ast.String(call)
			if seen[text] {
				return false
			}
			if !queryBinder.checkWindow(call) {
				seen[text] = true
				return false
			}
			column := text
			if item != nil && item.Expr == ast.Expr(call) && item.Alias != nil {
				column = item.Alias.Name
			}
			seen[text] = true
			calls = append(calls, windowCall{call: call, column: column})
			return false
		})
	}
	for _, item := range selection.Items {
		add(item, item.Expr)
	}
	if selection.Qualify != nil {
		add(nil, selection.Qualify)
	}
	for index, window := range calls {
		if index == 0 {
			continue
		}
		if !isOffset(window.call) || !isOffset(calls[0].call) || ast.String(window.call.Over) != ast.String(calls[0].call.Over) {
			queryBinder.fail(window.call.Pos(), "a SELECT may have one ranking function or lag and lead with the same window", "number the rows in a subquery, and filter them in the query around it")
			return calls[:1], true
		}
	}
	return calls, written
}

func isOffset(call *ast.FuncCall) bool { return call.Name == "lag" || call.Name == "lead" }

// checkWindow reports a window function the engine does not run.
func (queryBinder *binder) checkWindow(call *ast.FuncCall) bool {
	hint := "use row_number(), rank() or dense_rank() with ORDER BY and a filter such as rn <= 3"
	switch {
	case isOffset(call):
		if call.Distinct || call.Star || len(call.Args) < 1 || len(call.Args) > 3 {
			queryBinder.fail(call.Pos(), call.Name+"() needs a value, an optional integer offset and an optional default", "")
		} else if len(call.Over.OrderBy) == 0 {
			queryBinder.fail(call.Pos(), call.Name+"() needs ORDER BY in its window", "")
		} else {
			return true
		}
	case call.Name != "row_number" && call.Name != "rank" && call.Name != "dense_rank":
		queryBinder.fail(call.Pos(), "window function "+call.Name+"() OVER (...) is not supported", hint)
	case len(call.Args) > 0 || call.Star || call.Distinct:
		queryBinder.fail(call.Pos(), call.Name+"() takes no arguments", "")
	case len(call.Over.OrderBy) == 0:
		queryBinder.fail(call.Over.Pos(), call.Name+"() needs ORDER BY in its window: it decides which row is first", call.Name+"() OVER (PARTITION BY id ORDER BY updated_at DESC)")
	default:
		return true
	}
	return false
}

// windowInput binds all calls over the same partition and order.
func (queryBinder *binder) windowInput(input plan.Node, windows []windowCall) plan.Node {
	window := windows[0]
	exprBinder := &exprCtx{b: queryBinder, clause: "a window"}
	number := plan.RowNumber{Input: input, Name: window.column, Pos: queryBinder.pos(window.call.Pos())}
	switch window.call.Name {
	case "rank":
		number.Ranking = plan.Rank
	case "dense_rank":
		number.Ranking = plan.DenseRank
	}
	for _, partition := range window.call.Over.PartitionBy {
		number.Partition = append(number.Partition, exprBinder.expr(partition))
	}
	for _, item := range window.call.Over.OrderBy {
		nullsLast := item.Desc
		switch item.Nulls {
		case ast.NullsFirst:
			nullsLast = false
		case ast.NullsLast:
			nullsLast = true
		}
		number.Order = append(number.Order, plan.SortKey{Expr: exprBinder.expr(item.Expr), Desc: item.Desc, NullsLast: nullsLast})
	}
	if isOffset(window.call) {
		offset := plan.OffsetWindow{Input: input, Partition: number.Partition, Order: number.Order, Pos: number.Pos}
		for _, item := range windows {
			args := item.call.Args
			column := plan.OffsetColumn{Name: item.column, Lead: item.call.Name == "lead", Value: exprBinder.expr(args[0]), Offset: 1, Default: null}
			if len(args) > 1 {
				distance, valid := plan.ConstantOffset(exprBinder.expr(args[1]))
				if !valid {
					queryBinder.fail(args[1].Pos(), item.call.Name+"() needs a constant integer offset", "use an integer literal such as 2")
				} else {
					column.Offset = distance
				}
			}
			if len(args) > 2 {
				column.Default = exprBinder.expr(args[2])
			}
			offset.Columns = append(offset.Columns, column)
		}
		return offset
	}
	if queryBinder.file != nil {
		queryBinder.shared.windows[number.Pos] = windowSite{file: queryBinder.file, pos: window.call.Pos()}
	}
	return number
}

// windowSelect binds a SELECT without grouping that has a window function:
// the rows numbered over the input, the QUALIFY filter, and the select
// list. A * in the list does not take the number's column, which is only
// in the output where the list names it.
func (queryBinder *binder) windowSelect(selection *ast.Select, input plan.Node, windows []windowCall) plan.Node {
	columns := map[string]string{}
	if len(windows) > 0 {
		input = queryBinder.windowInput(input, windows)
	}
	for _, window := range windows {
		columns[ast.String(window.call)] = window.column
	}
	if selection.Qualify != nil {
		exprBinder := &exprCtx{b: queryBinder, clause: "QUALIFY", windows: columns}
		input = plan.Filter{Input: input, Cond: exprBinder.expr(selection.Qualify)}
	}
	exprBinder := &exprCtx{b: queryBinder, clause: "the select list", windows: columns}
	out := plan.Project{Input: input}
	for index, item := range selection.Items {
		queryBinder.atItem(index)
		bound := queryBinder.item(exprBinder, item)
		if bound.Star && bound.Table == "" {
			for _, window := range windows {
				bound.Except = append(bound.Except, window.column)
			}
		}
		out.Items = append(out.Items, bound)
	}
	return out
}

// firstRows gives each ranking function of a bound query the limit a filter
// over it sets, such as WHERE rn = 1, and reports a ranking function that no
// filter limits.
func (queryBinder *binder) firstRows(node plan.Node) plan.Node {
	node = limitRows(node)
	walkPlan(node, func(inner plan.Node) {
		number, isNumber := inner.(plan.RowNumber)
		if !isNumber || number.Limit > 0 {
			return
		}
		message := number.Ranking.String() + "() needs a positive constant upper bound on each partition, such as WHERE " + number.Name + " <= 3"
		hint := "number the rows in a subquery and filter them in the query around it, or write QUALIFY " + number.Ranking.String() + "() OVER (...) <= 3"
		queryBinder.failWindow(number.Pos, message, hint)
	})
	return node
}

// failWindow reports an error at the ranking function written at pos, which
// may be in another file than the one being bound (a temporary view).
func (queryBinder *binder) failWindow(pos plan.Pos, message, hint string) {
	site, known := queryBinder.shared.windows[pos]
	if !known {
		queryBinder.errs = append(queryBinder.errs, queryBinder.file.Error(ast.Pos{}, message, hint))
		return
	}
	queryBinder.errs = append(queryBinder.errs, site.file.Error(site.pos, message, hint))
}

// limitRows applies each filter that keeps the first rows of a
// ranking function to the RowNumber below it, and drops the filter.
func limitRows(node plan.Node) plan.Node {
	switch typed := node.(type) {
	case plan.Filter:
		input := typed.Input
		var kept []plan.Expr
		for _, condition := range splitAnd(typed.Cond) {
			if column, limit, isLimit := rowLimit(condition); isLimit {
				if limited, found := setLimit(input, column, limit); found {
					input = limited
					continue
				}
			}
			kept = append(kept, condition)
		}
		input = limitRows(input)
		if len(kept) == 0 {
			return input
		}
		return plan.Filter{Input: input, Cond: plan.And(kept...)}
	case plan.Project:
		typed.Input = limitRows(typed.Input)
		return typed
	case plan.Aggregate:
		typed.Input = limitRows(typed.Input)
		return typed
	case plan.Distinct:
		typed.Input = limitRows(typed.Input)
		return typed
	case plan.OffsetWindow:
		typed.Input = limitRows(typed.Input)
		return typed
	case plan.Scalar:
		typed.Input = limitRows(typed.Input)
		return typed
	case plan.RowNumber:
		typed.Input = limitRows(typed.Input)
		return typed
	case plan.Join:
		typed.Left, typed.Right = limitRows(typed.Left), limitRows(typed.Right)
		return typed
	case plan.Union:
		inputs := make([]plan.Node, len(typed.Inputs))
		for index, input := range typed.Inputs {
			inputs[index] = limitRows(input)
		}
		typed.Inputs = inputs
		return typed
	}
	return node
}

// rowLimit reads a condition that keeps the rows numbered 1 to limit:
// rn = 1, rn <= n, rn < n + 1, or the same with the sides swapped.
func rowLimit(condition plan.Expr) (string, int, bool) {
	if between, ok := condition.(plan.Between); ok && !between.Not {
		if low, ok := between.Lo.(plan.Lit); ok && low.Value.Kind() == row.KindInt && low.Value.Int() == 1 {
			return rowLimit(plan.Binary{Op: plan.OpLe, L: between.X, R: between.Hi})
		}
	}
	binary, isBinary := condition.(plan.Binary)
	if !isBinary {
		return "", 0, false
	}
	column, isColumn := binary.L.(plan.Col)
	number, isNumber := binary.R.(plan.Lit)
	operator := binary.Op
	if !isColumn || !isNumber {
		column, isColumn = binary.R.(plan.Col)
		number, isNumber = binary.L.(plan.Lit)
		operator = map[plan.Op]plan.Op{plan.OpEq: plan.OpEq, plan.OpGe: plan.OpLe, plan.OpGt: plan.OpLt}[binary.Op]
	}
	if !isColumn || !isNumber || number.Value.Kind() != row.KindInt {
		return "", 0, false
	}
	value := number.Value.Int()
	switch {
	case operator == plan.OpEq && value == 1:
		return column.Name, 1, true
	case operator == plan.OpLe && value >= 1:
		return column.Name, int(value), int64(int(value)) == value
	case operator == plan.OpLt && value >= 2:
		return column.Name, int(value - 1), int64(int(value-1)) == value-1
	}
	return "", 0, false
}

// setLimit finds the RowNumber whose column a filter over node reads,
// through the operators that keep that column as it is, and gives it the
// limit. Filters and DISTINCT on the way keep their place above it: a
// filter of the first N ranks commutes with them.
func setLimit(node plan.Node, column string, limit int) (plan.Node, bool) {
	switch typed := node.(type) {
	case plan.RowNumber:
		if typed.Name != column {
			return node, false
		}
		if typed.Limit == 0 || limit < typed.Limit {
			typed.Limit = limit
		}
		return typed, true
	case plan.Filter:
		input, found := setLimit(typed.Input, column, limit)
		typed.Input = input
		return typed, found
	case plan.Distinct:
		input, found := setLimit(typed.Input, column, limit)
		typed.Input = input
		return typed, found
	case plan.Project:
		if !passesColumn(typed.Items, column) {
			return node, false
		}
		input, found := setLimit(typed.Input, column, limit)
		typed.Input = input
		return typed, found
	}
	return node, false
}

// passesColumn reports whether a select list gives its input's column
// under the same name, unchanged: as the column itself, or through a *
// that does not leave it out, rename it or replace it.
func passesColumn(items []plan.Item, column string) bool {
	passes := false
	for _, item := range items {
		if item.Star {
			for _, rename := range item.Rename {
				if rename.From == column || rename.To == column {
					return false
				}
			}
			for _, replace := range item.Replace {
				if replace.Name == column {
					return false
				}
			}
			passes = passes || !containsFold(item.Except, column)
			continue
		}
		name := item.Name
		reference, isColumn := item.Expr.(plan.Col)
		if name == "" && isColumn {
			name = reference.Name
		}
		if name != column {
			continue
		}
		if !isColumn || reference.Name != column {
			return false
		}
		passes = true
	}
	return passes
}

func containsFold(names []string, name string) bool {
	for _, candidate := range names {
		if strings.EqualFold(candidate, name) {
			return true
		}
	}
	return false
}

// splitAnd splits a condition at its top-level ANDs.
func splitAnd(condition plan.Expr) []plan.Expr {
	if binary, isBinary := condition.(plan.Binary); isBinary && binary.Op == plan.OpAnd {
		return append(splitAnd(binary.L), splitAnd(binary.R)...)
	}
	return []plan.Expr{condition}
}

// walkPlan calls visit for node and every node below it.
func walkPlan(node plan.Node, visit func(plan.Node)) {
	visit(node)
	switch typed := node.(type) {
	case plan.Filter:
		walkPlan(typed.Input, visit)
	case plan.Project:
		walkPlan(typed.Input, visit)
	case plan.Aggregate:
		walkPlan(typed.Input, visit)
	case plan.Distinct:
		walkPlan(typed.Input, visit)
	case plan.OffsetWindow:
		walkPlan(typed.Input, visit)
	case plan.Scalar:
		walkPlan(typed.Input, visit)
	case plan.RowNumber:
		walkPlan(typed.Input, visit)
	case plan.Join:
		walkPlan(typed.Left, visit)
		walkPlan(typed.Right, visit)
	case plan.Union:
		for _, input := range typed.Inputs {
			walkPlan(input, visit)
		}
	}
}

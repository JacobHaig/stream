package bind

import (
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/plan"
)

// Time windows in GROUP BY. GROUP BY window(ts, '1 hour') groups the rows
// by the tumbling window of one hour that holds ts, as Spark does. It is
// two group keys: window_start(ts, '1 hour') and window_end(ts, '1 hour').
// The select list reads them as window.start and window.end, and the
// output columns are named window_start and window_end. As in Spark, a row
// whose time is NULL is in no window, so the grouping drops it.

const (
	windowStartName = "window_start"
	windowEndName   = "window_end"
)

// isTimeWindow reports whether a group key is a call of window().
func isTimeWindow(key ast.Expr) (*ast.FuncCall, bool) {
	call, isCall := key.(*ast.FuncCall)
	if !isCall || call.Over != nil || !strings.EqualFold(call.Name, "window") {
		return nil, false
	}
	return call, true
}

// intervalText returns an INTERVAL literal as the string of its length,
// which window_start and window_end take. Other expressions stay as they
// are.
func intervalText(expression ast.Expr) ast.Expr {
	if literal, isLiteral := expression.(*ast.Literal); isLiteral && literal.Kind == ast.LitInterval {
		return &ast.Literal{ValuePos: literal.ValuePos, Kind: ast.LitString, Value: literal.Value}
	}
	return expression
}

// constantInterval reads a length written as a string or an INTERVAL
// literal.
func (queryBinder *binder) constantInterval(expression ast.Expr) (time.Duration, bool) {
	literal, ok := intervalText(expression).(*ast.Literal)
	if !ok || literal.Kind != ast.LitString {
		queryBinder.fail(expression.Pos(), "window() needs constant intervals", "write a string such as '5 minutes'")
		return 0, false
	}
	duration, err := plan.ParseInterval(literal.Value)
	if err != nil {
		queryBinder.fail(expression.Pos(), err.Error(), "")
		return 0, false
	}
	return duration, true
}

// addTimeWindow gives the aggregate its two keys. Sliding windows expand
// the input first. A tumbling window has just one start and end per row.
func (queryBinder *binder) addTimeWindow(input plan.Node, call *ast.FuncCall, plain *exprCtx, scopes *aggScope) plan.Node {
	if scopes.timeWindow {
		queryBinder.fail(call.Pos(), "GROUP BY can have one window() only", "")
		return input
	}
	if call.Star || call.Distinct || len(call.Args) < 2 || len(call.Args) > 4 {
		queryBinder.fail(call.Pos(), "window() takes a timestamp and a length, such as window(ts, '10 minutes')", "")
		return input
	}
	moment := plain.expr(call.Args[0])
	args := []plan.Expr{moment, plain.expr(intervalText(call.Args[1]))}
	var start, end plan.Expr
	if len(call.Args) >= 3 {
		length, valid := queryBinder.constantInterval(call.Args[1])
		if !valid {
			return input
		}
		slide, valid := queryBinder.constantInterval(call.Args[2])
		if !valid {
			return input
		}
		if slide <= 0 || slide > length {
			queryBinder.fail(call.Args[2].Pos(), "window() needs a positive slide no longer than the window", "use window(ts, '10 minutes', '5 minutes')")
			return input
		}
		if slide < length {
			args = append(args, plain.expr(intervalText(call.Args[2])))
		}
		if len(call.Args) == 4 {
			offset, valid := queryBinder.constantInterval(call.Args[3])
			if !valid {
				return input
			}
			if offset <= -slide || offset >= slide {
				queryBinder.fail(call.Args[3].Pos(), "window() needs a start offset smaller than the slide in absolute value", "")
				return input
			}
			args = append(args, plain.expr(intervalText(call.Args[3])))
		}
		if slide < length {
			input, start, end = plan.SlidingWindow(input, queryBinder.pos(call.Pos()), args...)
		}
	}
	if start == nil {
		input = plan.Filter{Input: input, Cond: plan.IsNotNull(moment)}
		start = plan.Call{Name: windowStartName, Args: args, Pos: queryBinder.pos(call.Pos())}
		end = plan.Call{Name: windowEndName, Args: args, Pos: queryBinder.pos(call.Pos())}
	}
	scopes.timeWindow = true
	scopes.addKey(plan.Item{Expr: start, Name: windowStartName})
	scopes.addKey(plan.Item{Expr: end, Name: windowEndName})
	scopes.keyText[plan.Col{Table: "window", Name: "start"}.String()] = windowStartName
	scopes.keyText[plan.Col{Table: "window", Name: "end"}.String()] = windowEndName
	return input
}

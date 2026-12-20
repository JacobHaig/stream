package bind

import (
	"strings"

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

// timeWindowKeys returns the two group keys of window(ts, length[, slide
// [, start]]), as calls of window_start and window_end.
func (queryBinder *binder) timeWindowKeys(call *ast.FuncCall) (*ast.FuncCall, *ast.FuncCall, bool) {
	if call.Star || call.Distinct || len(call.Args) < 2 || len(call.Args) > 4 {
		queryBinder.fail(call.Pos(), "window() takes a timestamp and a length, such as window(ts, '10 minutes')", "")
		return nil, nil, false
	}
	args := []ast.Expr{call.Args[0], intervalText(call.Args[1])}
	if len(call.Args) >= 3 {
		length, lengthKnown := constantInterval(call.Args[1])
		slide, slideKnown := constantInterval(call.Args[2])
		if !lengthKnown || !slideKnown || length != slide {
			queryBinder.fail(call.Args[2].Pos(), "sliding windows are not supported: the slide of a window must be its length",
				"use window(ts, length) for windows that follow each other")
			return nil, nil, false
		}
	}
	if len(call.Args) == 4 {
		args = append(args, intervalText(call.Args[3]))
	}
	start := &ast.FuncCall{NamePos: call.NamePos, Name: windowStartName, Args: args}
	end := &ast.FuncCall{NamePos: call.NamePos, Name: windowEndName, Args: args}
	return start, end, true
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
func constantInterval(expression ast.Expr) (string, bool) {
	literal, isLiteral := expression.(*ast.Literal)
	if !isLiteral || literal.Kind != ast.LitString && literal.Kind != ast.LitInterval {
		return "", false
	}
	length, err := plan.ParseInterval(literal.Value)
	if err != nil {
		return "", false
	}
	return length.String(), true
}

// addTimeWindow adds the two keys of a window() group key to sc, and lets
// the select list read them as window.start and window.end. It returns the
// time the window is of, or nil.
func (queryBinder *binder) addTimeWindow(call *ast.FuncCall, plain *exprCtx, scopes *aggScope) plan.Expr {
	if scopes.timeWindow {
		queryBinder.fail(call.Pos(), "GROUP BY can have one window() only", "")
		return nil
	}
	start, end, valid := queryBinder.timeWindowKeys(call)
	if !valid {
		return nil
	}
	scopes.timeWindow = true
	for _, key := range []struct {
		call  *ast.FuncCall
		name  string
		field string
	}{{start, windowStartName, "start"}, {end, windowEndName, "end"}} {
		scopes.addKey(plan.Item{Expr: plain.expr(key.call), Name: key.name})
		scopes.keyText[plan.Col{Table: "window", Name: key.field}.String()] = key.name
	}
	return plain.expr(call.Args[0])
}

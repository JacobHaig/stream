package main

import (
	"go/ast"
	"go/token"
	"go/types"
)

// This file holds the whole list of short names the check allows. Nothing
// else is exempt, and the list is closed on purpose: every entry is a name
// whose meaning is the same everywhere it appears, so a reader never has to
// trace it back.
//
//  1. "_", the blank name.
//  2. The counter of a three-clause for loop: for i := 0; i < n; i++.
//  3. The key of a range when the key is an index: over a slice, an array, a
//     pointer to an array, a string, or an integer. A map key is data, not an
//     index, so it needs a name. A channel and an iterator function have no
//     index either.
//  4. "ok" in the comma-ok idiom, as the Go spec defines it: a map index, a
//     type assertion, or a channel receive.
//  5. t *testing.T, b *testing.B and f *testing.F, in _test.go files only.
//
// A range *value* is never allowed. "for _, t := range tables" is the case
// this check exists for: the reader has to look up a line to learn what t is,
// and it gets worse every time t is used further down.

// markAllowed records the identifiers that one of the rules above exempts.
func (scan *scanner) markAllowed() {
	ast.Inspect(scan.file.syntax, func(node ast.Node) bool {
		switch statement := node.(type) {
		case *ast.ForStmt:
			scan.allowLoopCounter(statement)
		case *ast.AssignStmt:
			scan.allowCommaOK(statement)
		case *ast.RangeStmt:
			scan.allowIndexKey(statement)
		}
		return true
	})
}

// allowLoopCounter exempts the names a three-clause for loop declares in its
// init statement. Those names exist to step the loop and nothing else.
func (scan *scanner) allowLoopCounter(loop *ast.ForStmt) {
	assign, isAssign := loop.Init.(*ast.AssignStmt)
	if !isAssign || assign.Tok != token.DEFINE {
		return
	}
	for _, left := range assign.Lhs {
		if ident := identOf(left); ident != nil {
			scan.exempt[ident] = true
		}
	}
}

// allowCommaOK exempts "ok" in the three forms the Go spec calls comma-ok.
// A function that happens to return a bool is not one of them: there the
// second result has a meaning of its own and deserves a name.
func (scan *scanner) allowCommaOK(assign *ast.AssignStmt) {
	if assign.Tok != token.DEFINE || len(assign.Lhs) != 2 || len(assign.Rhs) != 1 {
		return
	}
	switch right := assign.Rhs[0].(type) {
	case *ast.TypeAssertExpr, *ast.IndexExpr:
		// A map index or a type assertion.
	case *ast.UnaryExpr:
		if right.Op != token.ARROW {
			return
		}
	default:
		return
	}
	ident := identOf(assign.Lhs[1])
	if ident != nil && ident.Name == "ok" {
		scan.exempt[ident] = true
	}
}

// allowIndexKey exempts the key of a range when the key really is an index.
func (scan *scanner) allowIndexKey(loop *ast.RangeStmt) {
	if loop.Tok != token.DEFINE {
		return
	}
	ident := identOf(loop.Key)
	if ident == nil || !scan.rangesOverIndexes(loop.X) {
		return
	}
	scan.exempt[ident] = true
}

// rangesOverIndexes says whether ranging over this expression numbers its
// items. An unknown type answers yes: the check would rather miss a map key
// than reject an index because type checking could not see that far.
func (scan *scanner) rangesOverIndexes(ranged ast.Expr) bool {
	if scan.info == nil {
		return true
	}
	rangedType := scan.info.TypeOf(ranged)
	if rangedType == nil {
		return true
	}
	switch resolved := rangedType.Underlying().(type) {
	case *types.Slice, *types.Array:
		return true
	case *types.Pointer:
		_, overArray := resolved.Elem().Underlying().(*types.Array)
		return overArray
	case *types.Basic:
		if resolved.Kind() == types.Invalid {
			return true
		}
		return resolved.Info()&(types.IsString|types.IsInteger) != 0
	case *types.Map, *types.Chan, *types.Signature:
		return false
	}
	return true
}

// isTestingParam says whether this parameter is one of the three the Go
// testing package made universal. Nothing else short is allowed in a test.
func isTestingParam(name string, typeExpr ast.Expr) bool {
	pointer, isPointer := typeExpr.(*ast.StarExpr)
	if !isPointer {
		return false
	}
	selector, isSelector := pointer.X.(*ast.SelectorExpr)
	if !isSelector {
		return false
	}
	pkg := identOf(selector.X)
	if pkg == nil || pkg.Name != "testing" {
		return false
	}
	switch name + " " + selector.Sel.Name {
	case "t T", "b B", "f F":
		return true
	}
	return false
}

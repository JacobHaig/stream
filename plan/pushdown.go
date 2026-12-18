package plan

import (
	"slices"

	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// A WHERE over a SELECT list. The editor writes one for every filter step
// that follows a step with a select list of its own (a new column, a pick
// of columns, a list of SQL expressions), and so does a query that filters
// a subquery. Today's rows go through the projection, and then the filter
// throws some of them away.
//
// A part of the condition that reads only columns the projection passes
// through unchanged gives the same answer on the projection's input, so it
// is applied there, and the projection only computes the rows that pass.
// It then also merges with a filter below the projection into one node.
//
// Nothing that runs changes its answer: a pushed part reads the same
// values below the projection as above it, and every expression involved
// is one that cannot fail. Only which rows some expressions are computed
// for changes, and that is only allowed when none of them can fail (no
// user function) and the pushed parts give a repeatable result. A
// projection a join would fold into keeps that fold: the filter stays above.

// filterOverProject compiles a filter with condition cond over projection,
// whose input compiled to input.
func filterOverProject(cond Expr, projection Project, input *op) (*op, error) {
	below, above := pushBelowProject(cond, projection, input)
	if len(below) == 0 {
		projected, err := projectOp(projection, input)
		if err != nil {
			return nil, err
		}
		return filterOp(projected, cond)
	}
	pushed := cond // all of it: keep the condition as it was written
	if len(above) > 0 {
		pushed = And(below...)
	}
	filtered, err := filterOp(input, pushed)
	if err != nil {
		return nil, err
	}
	projected, err := projectOp(projection, filtered)
	if err != nil {
		return nil, err
	}
	if len(above) == 0 {
		return projected, nil
	}
	kept, err := filterOp(projected, And(above...))
	if err != nil {
		return nil, err
	}
	// Lineage names the condition a column was filtered by as it was
	// written, not the half of it that runs where.
	for _, half := range []*op{filtered, kept} {
		for i := range half.indirect {
			half.indirect[i].text = str(cond)
		}
	}
	return kept, nil
}

// pushBelowProject splits cond, a condition over the output of projection,
// into the parts that can be applied to input, the projection's compiled
// input, instead, and the rest. It pushes nothing when that is not safe,
// or when the condition does not bind: the filter is then compiled as it
// is written, and reports its own error.
func pushBelowProject(cond Expr, projection Project, input *op) (below, above []Expr) {
	if input.fuse != nil {
		// A projection over a join is written by the join itself, which
		// then never builds the whole joined row. A filter between the
		// two would undo that.
		return nil, nil
	}
	for _, item := range projection.Items {
		if hasUDF(item.Expr) || slices.ContainsFunc(item.Replace, func(replace Item) bool { return hasUDF(replace.Expr) }) {
			// A user function may fail on a row the filter would throw
			// away: computed for fewer rows, it would fail less often.
			return nil, nil
		}
	}
	// The projection's columns, bound without building anything: an op
	// with the input's columns and nothing to fold into.
	probe, err := projectOp(projection, &op{rel: input.rel, schema: input.schema, inputs: []*op{input}})
	if err != nil {
		return nil, nil
	}
	whole, err := bindExpr(cond, probe.rel)
	if err != nil || (whole.kind != row.KindBool && whole.kind != row.KindNull) {
		return nil, nil
	}
	parts := conjuncts(cond)
	if slices.ContainsFunc(parts, hasUDF) {
		// Split, a part is tested on fewer rows than in the whole
		// condition, and a user function in it could fail less often.
		return nil, nil
	}
	for _, part := range parts {
		if passesThrough(part, probe, input) {
			below = append(below, part)
		} else {
			above = append(above, part)
		}
	}
	return below, above
}

// passesThrough reports whether part, a condition over the output of the
// projection probe, means the same over input, the projection's input:
// each column it names is a column the projection copies from input
// unchanged, and the same name finds that column in input. The part must
// also give a repeatable result: below the projection it is tested
// alongside other work, on rows the projection has not seen.
func passesThrough(part Expr, probe, input *op) bool {
	bound, err := bindExpr(part, probe.rel)
	if err != nil || bound.volatile {
		return false
	}
	same := true
	walkExpr(part, func(expression Expr) {
		var column Col
		switch reference := expression.(type) {
		case Col:
			column = reference
		case *Col:
			column = *reference
		default:
			return
		}
		output, err := probe.rel.lookup(column)
		if err != nil {
			same = false
			return
		}
		from := probe.columnFrom(output)
		if from.origin != "" || len(from.deps) != 1 || from.deps[0].how != lineage.Identity {
			same = false
			return
		}
		position, err := input.rel.lookup(column)
		if err != nil || position != from.deps[0].col {
			same = false
		}
	})
	return same
}

// hasUDF reports whether expr calls a user function.
func hasUDF(expr Expr) bool {
	found := false
	walkExpr(expr, func(expression Expr) {
		switch expression.(type) {
		case UDF, *UDF:
			found = true
		}
	})
	return found
}

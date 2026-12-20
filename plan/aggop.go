package plan

import (
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// keyFunc returns a function that builds a grouping or join key from the
// bound expressions. It must be called once per graph: the returned
// function keeps an arena, and may reuse a builder. The keys share memory
// with each other, so a node that uses one is told so (SharedKeys).
func keyFunc(keys []bexpr) func(row.Row) row.Row {
	pos := make([]int, len(keys))
	simple := true
	for i, k := range keys {
		pos[i] = k.col
		if k.col < 0 {
			simple = false
		}
	}
	var arena row.Arena
	if simple {
		return func(r row.Row) row.Row { return arena.Key(r, pos) }
	}
	var b row.Builder
	return func(r row.Row) row.Row {
		for i, k := range keys {
			b.Set(i, k.eval(r))
		}
		return arena.Build(&b)
	}
}

// aggregateOp groups in by the keys of a and computes its aggregates.
func aggregateOp(a Aggregate, in *op) (*op, error) {
	var (
		cols     []relCol
		keys     []bexpr
		specs    []aggSpec
		reads    []int
		parts    []string
		from     []colFrom
		grouping []colDep
	)
	for _, it := range a.Keys {
		if it.Star || it.Expr == nil {
			return nil, bindErr("GROUP BY item %s: only expressions can be grouping keys", it)
		}
		b, err := bindExpr(it.Expr, in.rel)
		if err != nil {
			return nil, err
		}
		c := relCol{name: outName(it), kind: b.kind, decimal: b.decimal, nested: b.nested, floor: floorOf(it.Expr, b, in.rel)}
		if b.col >= 0 {
			c.table = in.rel.cols[b.col].table
		}
		cols = append(cols, c)
		keys = append(keys, b)
		from = append(from, exprFrom(b, it.Expr, in.rel, 0))
		// A grouping key is in the output and also decides which rows
		// share a group, so it is a direct edge and an indirect one.
		grouping = append(grouping, condDeps(it.Expr, in.rel, 0, lineage.GroupBy)...)
		reads = append(reads, exprCols(it.Expr, in.rel)...)
		parts = append(parts, it.String())
	}
	for _, ag := range a.Aggs {
		sp, err := bindAgg(ag, in.rel)
		if err != nil {
			return nil, err
		}
		name := ag.Name
		if name == "" {
			name = ag.call()
		}
		cols = append(cols, relCol{name: name, kind: sp.kind, decimal: sp.decimal, nested: sp.nested})
		specs = append(specs, sp)
		from = append(from, aggFrom(ag, in.rel, 0))
		for _, x := range ag.Args {
			reads = append(reads, exprCols(x, in.rel)...)
		}
		parts = append(parts, ag.String())
	}
	if len(cols) == 0 {
		return nil, bindErr("aggregate has no keys and no aggregates")
	}
	o := &op{rel: rel{cols: cols, retracts: "an aggregate updates its rows"}.withEmpty(in.rel), inputs: []*op{in},
		provenance: from, indirect: grouping}
	o.schema = o.rel.schema()
	o.keeps = &stateNote{bound: floorsText(cols[:len(keys)])}
	detail := strings.Join(parts, ", ")
	if len(a.Keys) > 0 {
		var ks []string
		for _, k := range a.Keys {
			ks = append(ks, str(k.Expr))
		}
		detail += " GROUP BY " + strings.Join(ks, ", ")
	}
	o.explain = newExplain("aggregate", detail, o.schema, in)
	wIn, nk := in.rel.width(), len(keys)
	o.needIn = func([]bool) [][]bool { return [][]bool{needOf(wIn, reads)} }
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		// One builder and one list of values for the node: a group node
		// runs its output loop on one goroutine, as the key function next
		// to it already assumes.
		var builder row.Builder
		values := make([]row.Value, len(specs))
		agg := dataflow.Agg[row.Row, *aggAcc, []row.Value]{
			Add: func(acc *aggAcc, r row.Row, w int64) *aggAcc { return addToAcc(specs, acc, r, w) },
			// The values go straight to out, which builds the group's row
			// in one pass. Turning them into a row of their own first, and
			// joining that to the key, built two rows and a builder for
			// every group a batch touched.
			Result: func(acc *aggAcc, _ int64) ([]row.Value, error) {
				for index := range specs {
					value, err := slotValue(&specs[index], &acc.Slots[index])
					if err != nil {
						return nil, err
					}
					values[index] = value
				}
				return values, nil
			},
			Format: sumsFormat(specs),
		}
		out := func(key row.Row, values []row.Value) row.Row {
			for i := range nk {
				builder.Set(i, key.Get(i))
			}
			for index, value := range values {
				builder.Set(nk+index, value)
			}
			return builder.Row()
		}
		n := dataflow.NewGroup(ids[0], keyFunc(keys), agg, out)
		n.SharedKeys()
		if test := expiryTest(g, keyBounds(cols[:nk])); test != nil {
			n.ExpireWith(test)
		}
		return g.node(o.explain, rowNode(n, o.inputs, fixed(o.schema), detail))
	}
	return o, nil
}

// bindAgg binds the arguments of one aggregate call.
func bindAgg(a Agg, r rel) (aggSpec, error) {
	call := a.call()
	sp := aggSpec{fn: a.Func, distinct: a.Distinct, text: call}
	switch a.Func {
	case AggCount:
		if len(a.Args) == 0 && a.Distinct {
			return sp, bindErr("count(DISTINCT *) is not valid; name the columns, such as count(DISTINCT x)")
		}
	case AggSum, AggAvg, AggMin, AggMax, AggCountIf, AggVarPop, AggVarSamp, AggStddevPop, AggStddevSamp:
		if len(a.Args) != 1 {
			return sp, bindErr("%s takes 1 argument, not %d", call, len(a.Args))
		}
	default:
		return sp, bindErr("unknown aggregate function %d", a.Func)
	}
	k := row.KindNull
	for i, x := range a.Args {
		b, err := bindExpr(x, r)
		if err != nil {
			return sp, err
		}
		if i == 0 {
			k, sp.argument = b.kind, b.typ()
		}
		sp.args = append(sp.args, b.eval)
	}
	switch a.Func {
	case AggSum, AggAvg, AggVarPop, AggVarSamp, AggStddevPop, AggStddevSamp:
		if !isNumeric(k) && k != row.KindNull {
			return sp, bindErr("%s: the argument is %s, want a number; CAST it, such as %s(CAST(%s AS DOUBLE))",
				call, sqlType(k), a.Func, str(a.Args[0]))
		}
	case AggCountIf:
		if k != row.KindBool && k != row.KindNull {
			return sp, bindErr("%s: the argument is %s, want a boolean condition", call, sqlType(k))
		}
		if a.Distinct {
			return sp, bindErr("%s: DISTINCT is not valid for count_if", call)
		}
	}
	result := aggType(a.Func, sp.argument)
	sp.kind, sp.decimal, sp.nested = result.kind, result.decimal, result.nested
	return sp, nil
}

// keyBounds returns the bounds of the floored columns of a key: an entry
// is passed when any of them is below its floor, as every change that can
// still come has all of them at or above theirs.
func keyBounds(keys []relCol) []entryBound {
	var bounds []entryBound
	for index, key := range keys {
		if key.floor != nil {
			bounds = append(bounds, entryBound{value: func(entry row.Row) row.Value { return entry.Get(index) }, floor: key.floor})
		}
	}
	return bounds
}

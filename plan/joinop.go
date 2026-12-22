package plan

import (
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// side is where the columns of an expression come from.
type side uint8

const (
	sideNone  side = iota // no columns: a constant
	sideLeft              // left columns only
	sideRight             // right columns only
	sideBoth
)

func sideOf(cols []int, lw int) side {
	s := sideNone
	for _, c := range cols {
		t := sideLeft
		if c >= lw {
			t = sideRight
		}
		if s == sideNone {
			s = t
		} else if s != t {
			return sideBoth
		}
	}
	return s
}

// shift returns cols moved by -by.
func shift(cols []int, by int) []int {
	out := make([]int, len(cols))
	for i, c := range cols {
		out[i] = c - by
	}
	return out
}

// joinPlan is a join after binding: equi-key pairs and a residual.
type joinPlan struct {
	kind         JoinKind
	lookup       bool
	scalar       bool
	passIf       Expr
	pass         func(row.Row) bool
	l, r         *op
	lw, rw       int
	lkeys, rkeys []bexpr // pairs, bound against l and r
	lcols, rcols []int   // columns the keys read
	keyText      []string
	resid        []Expr // bound against the combined relation
	residB       *bexpr
	comb         rel
	// pick, when it is not nil, is a projection of plain columns folded
	// into the join: pick[i] is the column of the joined row that
	// becomes column i, the right side's columns counting from lw. The
	// joined row is then never built.
	pick []int
	// leftBounds and rightBounds say when a row of each side can no longer
	// match: see joinbound.go. Not for a lookup join.
	leftBounds, rightBounds []entryBound
}

// joinOp compiles j. above holds the conjuncts of a WHERE directly over the
// join; those that read one side only are pushed below the join when that
// is safe (filter pushdown). The rest are applied after it.
func (c *compiler) joinOp(j Join, above []Expr) (*op, error) {
	if j.Kind < InnerJoin || j.Kind > AntiJoin {
		return nil, bindErr("unknown join kind %d", j.Kind)
	}
	l, err := c.compile(j.Left)
	if err != nil {
		return nil, err
	}
	r, err := c.compile(j.Right)
	if err != nil {
		return nil, err
	}
	jp := &joinPlan{kind: j.Kind, lookup: j.Lookup, l: l, r: r, lw: l.rel.width(), rw: r.rel.width()}
	if jp.lookup && jp.kind != InnerJoin {
		return nil, bindErr("a lookup join must be an INNER join, not %s", jp.kind)
	}
	jp.comb = rel{cols: append(append([]relCol(nil), l.rel.cols...), r.rel.cols...)}.withEmpty(l.rel, r.rel)
	semi := jp.kind == SemiJoin || jp.kind == AntiJoin

	jp.scalar = j.Scalar
	if j.PassIf != nil {
		if !semi {
			return nil, bindErr("only a semi or anti join can pass rows independently of matches")
		}
		bound, err := bindExpr(j.PassIf, l.rel)
		if err != nil {
			return nil, err
		}
		if bound.kind != row.KindBool && bound.kind != row.KindNull {
			return nil, bindErr("WHERE %s: the condition is %s, want boolean", j.PassIf, sqlType(bound.kind))
		}
		jp.passIf, jp.pass = j.PassIf, bound.pred()
	}
	var pushL, pushR, rest []Expr
	// ON: equi-key pairs, pushdown, residual.
	for _, e := range conjuncts(j.On) {
		cols, err := columnsOf(e, jp.comb)
		if err != nil {
			return nil, err
		}
		if jp.equiPair(e) {
			continue
		}
		switch s := sideOf(cols, jp.lw); {
		case s == sideLeft && (jp.kind == InnerJoin || jp.kind == RightJoin || jp.kind == SemiJoin && jp.pass == nil) && !jp.lookup:
			pushL = append(pushL, e)
		case s == sideRight && (jp.kind == InnerJoin || jp.kind == LeftJoin || semi):
			pushR = append(pushR, e)
		default:
			jp.resid = append(jp.resid, e)
		}
	}
	// WHERE over the join.
	out := jp.comb
	if semi {
		out = l.rel
	}
	for _, e := range above {
		cols, err := columnsOf(e, out)
		if err != nil {
			return nil, err
		}
		switch s := sideOf(cols, jp.lw); {
		case s == sideLeft && jp.kind != RightJoin && jp.kind != FullJoin:
			pushL = append(pushL, e)
		case s == sideRight && (jp.kind == InnerJoin || jp.kind == RightJoin):
			pushR = append(pushR, e)
		default:
			rest = append(rest, e)
		}
	}
	if len(pushL) > 0 {
		if jp.l, err = filterOp(jp.l, And(pushL...)); err != nil {
			return nil, err
		}
	}
	if len(pushR) > 0 {
		if jp.r, err = filterOp(jp.r, And(pushR...)); err != nil {
			return nil, err
		}
	}
	if len(jp.resid) > 0 {
		b, err := bindExpr(And(jp.resid...), jp.comb)
		if err != nil {
			return nil, err
		}
		if b.kind != row.KindBool && b.kind != row.KindNull {
			return nil, bindErr("ON %s: the condition is %s, want boolean", And(jp.resid...), sqlType(b.kind))
		}
		jp.residB = &b
	}
	if !jp.lookup {
		conditions := conjuncts(j.On)
		if jp.kind == InnerJoin {
			conditions = append(conditions, rest...)
		}
		for _, condition := range conditions {
			for _, fact := range timeFacts(condition) {
				jp.addBound(fact[0], fact[1])
			}
		}
	}
	o := jp.op(out)
	if len(rest) > 0 {
		return filterOp(o, And(rest...))
	}
	return o, nil
}

// equiPair records e as a key pair when it is left-expr = right-expr with
// comparable kinds.
func (jp *joinPlan) equiPair(e Expr) bool {
	b, ok := e.(Binary)
	if !ok || b.Op != OpEq {
		return false
	}
	// Each side must read columns of one input only (checked against the
	// combined relation, where a name may be ambiguous).
	lc, err1 := columnsOf(b.L, jp.comb)
	rc, err2 := columnsOf(b.R, jp.comb)
	if err1 != nil || err2 != nil {
		return false
	}
	le, re := b.L, b.R
	switch {
	case sideOf(lc, jp.lw) == sideLeft && sideOf(rc, jp.lw) == sideRight:
	case sideOf(lc, jp.lw) == sideRight && sideOf(rc, jp.lw) == sideLeft:
		le, re = b.R, b.L
	default:
		return false
	}
	lb, err1 := bindExpr(le, jp.l.rel)
	rb, err2 := bindExpr(re, jp.r.rel)
	if err1 != nil || err2 != nil {
		return false
	}
	switch {
	case lb.kind == rb.kind && lb.kind != row.KindNull:
	case isNumeric(lb.kind) && isNumeric(rb.kind):
		lb = asFloat(lb)
		rb = asFloat(rb)
	default:
		return false
	}
	jp.lkeys = append(jp.lkeys, lb)
	jp.rkeys = append(jp.rkeys, rb)
	jp.lcols = append(jp.lcols, exprCols(le, jp.l.rel)...)
	jp.rcols = append(jp.rcols, exprCols(re, jp.r.rel)...)
	jp.keyText = append(jp.keyText, str(e))
	return true
}

func asFloat(b bexpr) bexpr {
	if b.kind == row.KindFloat {
		return b
	}
	f := b.eval
	return bexpr{kind: row.KindFloat, col: -1, text: b.text,
		eval: func(r row.Row) row.Value { return castValue(f(r), row.KindFloat) }}
}

// nullKeyFunc wraps a key function so that a key with a NULL never equals
// a key of the other side (tag 1 for left, 2 for right): SQL never matches
// NULL keys, but outer joins must still emit the row.
func nullKeyFunc(keys []bexpr, tag int64) func(row.Row) row.Row {
	k := keyFunc(keys)
	n := len(keys)
	if n == 0 {
		return k
	}
	marker := row.Concat(row.Row{}, n, row.Make(row.Int(tag)))
	return func(r row.Row) row.Row {
		key := k(r)
		if row.AnyNull(key, span(0, n)) {
			return marker
		}
		return key
	}
}

func (jp *joinPlan) detail() string {
	var b strings.Builder
	b.WriteString(jp.kind.String())
	if jp.lookup {
		b.WriteString(" LOOKUP")
	}
	b.WriteString(" JOIN")
	var on []string
	on = append(on, jp.keyText...)
	for _, e := range jp.resid {
		on = append(on, str(e))
	}
	if len(on) > 0 {
		b.WriteString(" ON " + strings.Join(on, " AND "))
	}
	if len(jp.keyText) == 0 {
		b.WriteString(" (no equality keys: every pair is compared)")
	}
	if jp.passIf != nil {
		b.WriteString(" OR KEEP LEFT IF " + str(jp.passIf))
	}
	return b.String()
}

// op builds the join op; out is its output relation.
func (jp *joinPlan) op(out rel) *op {
	semi := jp.kind == SemiJoin || jp.kind == AntiJoin
	o := &op{rel: out, inputs: []*op{jp.l, jp.r}, keeps: &stateNote{}}
	if len(jp.leftBounds) > 0 && len(jp.rightBounds) > 0 {
		o.keeps.bound = boundsText(append(slices.Clone(jp.leftBounds), jp.rightBounds...))
	}
	switch {
	case semi:
		// A match that arrives or leaves changes old left rows.
		o.rel.cols = clearFloors(out.cols)
		o.rel.live = jp.l.rel.live
		switch {
		case jp.kind == AntiJoin:
			o.rel.retracts = "an anti join retracts a row when a match arrives"
		case jp.l.rel.retracts != "":
			o.rel.retracts = jp.l.rel.retracts
		default:
			o.rel.retracts = jp.r.rel.retracts
		}
		o.schema = jp.l.schema
	default:
		o.rel.live = false
		o.rel.cols = jp.joinFloors(out.cols)
		switch {
		case jp.lookup:
			o.rel.retracts = jp.l.rel.retracts
		case jp.kind != InnerJoin:
			o.rel.retracts = "an outer join retracts null-padded rows when a match arrives"
		case jp.l.rel.retracts != "":
			o.rel.retracts = jp.l.rel.retracts
		default:
			o.rel.retracts = jp.r.rel.retracts
		}
		o.schema = out.schema()
	}
	detail := jp.detail()
	o.explain = newExplain("join", detail, o.schema, jp.l, jp.r)
	jp.lineage(o, semi)

	// Projection pushdown: the columns each side must keep. Unread columns
	// are set to NULL below the join, so its state holds less.
	lw, rw := jp.lw, jp.rw
	lk, rk := jp.lcols, jp.rcols
	var resL, resR []int
	if jp.passIf != nil {
		resL = exprCols(jp.passIf, jp.l.rel)
		o.indirect = append(o.indirect, condDeps(jp.passIf, jp.l.rel, 0, lineage.Filter)...)
	}
	for _, e := range jp.resid {
		for _, c := range exprCols(e, jp.comb) {
			if c < lw {
				resL = append(resL, c)
			} else {
				resR = append(resR, c-lw)
			}
		}
	}
	o.needIn = func(need []bool) [][]bool {
		var ln, rn []bool
		if need != nil {
			ln = needWith(need[:lw], lk, resL)
			if !semi {
				rn = needWith(need[lw:], rk, resR)
			}
		}
		if semi {
			rn = needOf(rw, rk, resR)
		}
		if ln != nil && !needAll(ln) && !jp.lookup {
			o.inputs[0] = narrowOp(o.inputs[0], ln, jp.scalar || jp.pass != nil)
			o.explain.Children[0] = o.inputs[0].explain
		}
		if rn != nil && !needAll(rn) {
			o.inputs[1] = narrowOp(o.inputs[1], rn, false)
			o.explain.Children[1] = o.inputs[1].explain
		}
		return [][]bool{ln, rn}
	}

	// A plain-column projection directly over the join is folded into the
	// join's own row functions, so the wide joined row it would have
	// thrown away is never built. A semi or anti join emits its left row
	// rather than a pair, and a residual predicate reads the joined row
	// by position, so neither takes one.
	o.fuse = func(pick []int) bool {
		if semi || jp.residB != nil {
			return false
		}
		jp.pick = pick
		return true
	}
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		n, after := jp.node(ids[0], ids[1], jp.expiry(g))
		if after == nil {
			return g.node(o.explain, rowNode(n, o.inputs, fixedOrPass(semi, o.schema), detail))
		}
		// The residual of a lookup join is a filter after it.
		id := g.node(nil, rowNode(n, o.inputs, fixed(o.schema), detail))
		f := dataflow.NewFilter(id, after)
		return g.node(o.explain, dataflow.NewRowNode(f, []*row.Schema{o.schema}, passThrough, detail))
	}
	return o
}

// lineage fills in where the join's output columns come from, and which
// input columns decided which rows are there.
//
// A join copies its inputs' columns: the left ones, then the right ones,
// or only the left ones for a semi or anti join. The keys and the residual
// predicate are indirect: they chose the pairs, and their values are not
// in the output unless a column names them too.
func (jp *joinPlan) lineage(joined *op, semi bool) {
	if !semi {
		joined.provenance = make([]colFrom, jp.lw+jp.rw)
		for position := range jp.lw {
			joined.provenance[position] = identityFrom(0, position)
		}
		for position := range jp.rw {
			joined.provenance[jp.lw+position] = identityFrom(1, position)
		}
	}
	keyText := strings.Join(jp.keyText, " AND ")
	for _, column := range jp.lcols {
		joined.indirect = append(joined.indirect, colDep{input: 0, col: column, how: lineage.Join, text: keyText})
	}
	for _, column := range jp.rcols {
		joined.indirect = append(joined.indirect, colDep{input: 1, col: column, how: lineage.Join, text: keyText})
	}
	for _, residual := range jp.resid {
		text := str(residual)
		for _, column := range exprCols(residual, jp.comb) {
			side, position := 0, column
			if column >= jp.lw {
				side, position = 1, column-jp.lw
			}
			joined.indirect = append(joined.indirect, colDep{input: side, col: position, how: lineage.Filter, text: text})
		}
	}
}

func fixedOrPass(semi bool, s *row.Schema) func([]*row.Schema) *row.Schema {
	if semi {
		return passThrough
	}
	return fixed(s)
}

// node returns the dataflow join node over the (possibly narrowed) inputs,
// and for a lookup join with a residual, the filter to run after it.
func (jp *joinPlan) node(li, ri dataflow.NodeID, expire func() (func(row.Row) bool, func(row.Row) bool)) (dataflow.Node, func(row.Row) bool) {
	lw, rw := jp.lw, jp.rw
	tl, tr := truncator(lw), truncator(rw)
	lk, rk := nullKeyFunc(jp.lkeys, 1), nullKeyFunc(jp.rkeys, 2)
	var resid func(row.Row) bool
	if jp.residB != nil {
		resid = jp.residB.pred()
	}
	// A residual predicate reads the joined row by position, so it always
	// gets the whole row; a join with one never folds a projection in.
	joined := func(l, r row.Row) row.Row { return row.Concat(tl(l), lw, tr(r)) }
	match := func(l, r row.Row) bool { return resid(joined(l, r)) }
	pair, leftOnly, rightOnly := joinRows(jp.pick, tl, tr, lw)

	switch jp.kind {
	case SemiJoin, AntiJoin:
		n := dataflow.NewSemiJoin(jp.kind == AntiJoin, li, ri, lk, rk)
		n.SharedKeys()
		n.PassIf(jp.pass)
		switch {
		case resid != nil:
			n.WithMatch(match)
		case expire != nil:
			// Dropping rows of the right side needs the rows, which a
			// semi join without a residual does not keep.
			n.WithMatch(func(row.Row, row.Row) bool { return true })
		}
		if expire != nil {
			n.ExpireWith(expire)
		}
		return n, nil
	}
	if jp.lookup {
		lookup := dataflow.NewLookupJoin(li, ri, lk, rk, pair)
		lookup.SharedKeys()
		return lookup, resid
	}
	// The key functions may keep scratch state: a part of a parallel probe
	// gets keys of its own. The other functions keep none. Volatile keys
	// stay on one goroutine.
	parallel := resid == nil
	for _, k := range append(slices.Clone(jp.lkeys), jp.rkeys...) {
		parallel = parallel && !k.volatile
	}
	switch jp.kind {
	case RightJoin:
		// A right join is a left join with the sides swapped.
		swapped := func(r, l row.Row) row.Row { return pair(l, r) }
		n := dataflow.NewJoin(dataflow.LeftJoin, ri, li, rk, lk, swapped, rightOnly, nil)
		n.SharedKeys()
		if resid != nil {
			n.WithMatch(func(r, l row.Row) bool { return match(l, r) })
		}
		if expire != nil {
			n.ExpireWith(func() (func(row.Row) bool, func(row.Row) bool) {
				leftTest, rightTest := expire()
				return rightTest, leftTest
			})
		}
		if parallel {
			n.Parallel(func() dataflow.JoinFuncs[row.Row, row.Row, row.Row, row.Row] {
				partPair, _, partRight := joinRows(jp.pick, tl, tr, lw)
				swap := func(r, l row.Row) row.Row { return partPair(l, r) }
				return dataflow.JoinFuncs[row.Row, row.Row, row.Row, row.Row]{
					LeftKey: nullKeyFunc(jp.rkeys, 2), RightKey: nullKeyFunc(jp.lkeys, 1), Pair: swap, LeftOnly: partRight}
			})
		}
		return n, nil
	}
	mode := map[JoinKind]dataflow.JoinMode{InnerJoin: dataflow.InnerJoin, LeftJoin: dataflow.LeftJoin, FullJoin: dataflow.FullJoin}[jp.kind]
	n := dataflow.NewJoin(mode, li, ri, lk, rk, pair, leftOnly, rightOnly)
	n.SharedKeys()
	if jp.scalar && jp.kind == LeftJoin && resid == nil {
		n.ScalarRight()
	}
	if expire != nil {
		n.ExpireWith(expire)
	}
	if resid != nil {
		n.WithMatch(match)
	}
	if parallel {
		n.Parallel(func() dataflow.JoinFuncs[row.Row, row.Row, row.Row, row.Row] {
			partPair, partLeft, partRight := joinRows(jp.pick, tl, tr, lw)
			return dataflow.JoinFuncs[row.Row, row.Row, row.Row, row.Row]{
				LeftKey: nullKeyFunc(jp.lkeys, 1), RightKey: nullKeyFunc(jp.rkeys, 2), Pair: partPair, LeftOnly: partLeft, RightOnly: partRight}
		})
	}
	return n, nil
}

// joinRows returns the three functions that build a join's output rows:
// the row for a matched pair, the row for a left row with no match, and
// the row for a right row with no match.
//
// With a projection folded in, pick[i] is the column of the joined row
// that becomes column i, the right side's columns counting from
// leftWidth, and the rows are written straight from the two input rows,
// so the wide joined row is never built. A column past the end of a side
// reads as NULL, which is what the joined row held there, so these are
// the rows the separate projection gave.
//
// Each call gives a set of its own, because a folded set keeps a builder
// and the parts of a parallel probe must not share one.
func joinRows(pick []int, truncLeft, truncRight func(row.Row) row.Row, leftWidth int) (func(row.Row, row.Row) row.Row, func(row.Row) row.Row, func(row.Row) row.Row) {
	if pick == nil {
		return func(left, right row.Row) row.Row { return row.Concat(truncLeft(left), leftWidth, truncRight(right)) },
			truncLeft,
			func(right row.Row) row.Row { return row.Concat(row.Row{}, leftWidth, truncRight(right)) }
	}
	var builder row.Builder
	build := func(left, right row.Row) row.Row {
		for index, column := range pick {
			if column < leftWidth {
				builder.Set(index, left.Get(column))
			} else {
				builder.Set(index, right.Get(column-leftWidth))
			}
		}
		return builder.Row()
	}
	return build,
		func(left row.Row) row.Row { return build(left, row.Row{}) },
		func(right row.Row) row.Row { return build(row.Row{}, right) }
}

// Dropping unused columns can make many outer rows equal. Combine their
// weights before probing and logging them. Cap the scratch index so a
// batch of distinct rows never needs another index as large as the join.
// Output order is first occurrence within each group of distinct rows.
func narrowChanges(batch zset.Batch[row.Row], positions []int) zset.Batch[row.Row] {
	const limit = 4096
	out := make(zset.Batch[row.Row], 0, len(batch))
	seen := make(map[row.Row]int, min(len(batch), limit))
	var arena row.Arena
	for _, change := range batch {
		projected := arena.Key(change.Row, positions)
		if index, ok := seen[projected]; ok {
			out[index].Weight += change.Weight
			continue
		}
		if len(seen) == limit {
			clear(seen)
		}
		// A stored row must not pin the arena of temporary lookup keys.
		change.Row = projected.Clone()
		seen[change.Row] = len(out)
		out = append(out, change)
	}
	return slices.DeleteFunc(out, func(change zset.Change[row.Row]) bool { return change.Weight == 0 })
}

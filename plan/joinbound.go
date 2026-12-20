package plan

import "github.com/uhstray-io/stream/row"

// Bounds of an inner join's state.
//
// A row of one side can be dropped once no row the other side can still
// send can match it. Every condition of the join is necessary for a pair,
// so it is enough that one condition rules out every later row of the
// other side. The conditions that can do so have the form A >= B, where A
// reads one side and B reads the other side and has a floor: a later row
// of B's side has B at or above the floor, so a row whose A is below the
// floor can never satisfy A >= B again. An equality gives this in both
// directions, and so do the comparisons and BETWEEN, turned around as
// needed. Conditions of the WHERE directly above an inner join count too:
// a pair they reject never reaches the table either.

// timeFacts returns the conditions of e of the form A >= B, as pairs.
func timeFacts(expr Expr) [][2]Expr {
	switch expr := expr.(type) {
	case Binary:
		switch expr.Op {
		case OpGe, OpGt:
			return [][2]Expr{{expr.L, expr.R}}
		case OpLe, OpLt:
			return [][2]Expr{{expr.R, expr.L}}
		case OpEq:
			return [][2]Expr{{expr.L, expr.R}, {expr.R, expr.L}}
		case OpAnd:
			return append(timeFacts(expr.L), timeFacts(expr.R)...)
		}
	case Between:
		if !expr.Not {
			return [][2]Expr{{expr.X, expr.Lo}, {expr.Hi, expr.X}}
		}
	}
	return nil
}

// addBound records the bound that A >= B gives, if it gives one: on the
// rows of A's side, from the floor of B on the other side.
func (joining *joinPlan) addBound(above, below Expr) {
	aboveCols, err := columnsOf(above, joining.comb)
	if err != nil {
		return
	}
	belowCols, err := columnsOf(below, joining.comb)
	if err != nil {
		return
	}
	aboveSide, belowSide := sideOf(aboveCols, joining.lw), sideOf(belowCols, joining.lw)
	switch {
	case aboveSide == sideLeft && belowSide == sideRight:
		if bound, found := sideBound(above, joining.l.rel, below, joining.r.rel); found {
			joining.leftBounds = append(joining.leftBounds, bound)
		}
	case aboveSide == sideRight && belowSide == sideLeft:
		if bound, found := sideBound(above, joining.r.rel, below, joining.l.rel); found {
			joining.rightBounds = append(joining.rightBounds, bound)
		}
	}
}

// sideBound binds A >= B: A over the rows the bound drops, B over the
// other side, whose floor it takes.
func sideBound(above Expr, aboveRel rel, below Expr, belowRel rel) (entryBound, bool) {
	belowBound, err := bindExpr(below, belowRel)
	if err != nil {
		return entryBound{}, false
	}
	floor := floorOf(below, belowBound, belowRel)
	if floor == nil {
		return entryBound{}, false
	}
	aboveBound, err := bindExpr(above, aboveRel)
	if err != nil || !comparableTimes(aboveBound.kind, belowBound.kind) {
		return entryBound{}, false
	}
	return entryBound{value: aboveBound.eval, floor: floor, nullPassed: true}, true
}

// comparableTimes reports whether a value of kind above compares with a
// floor of kind below as the time it is.
func comparableTimes(above, below row.Kind) bool {
	isTime := func(kind row.Kind) bool { return kind == row.KindTimestamp || kind == row.KindDate }
	return isTime(above) && isTime(below)
}

// joinFloors sets the floors of an inner join's output. A column of one
// side keeps no floor: a row of the other side can pair it with an old
// row. A pair of key columns that are equal in every pair takes the least
// of their two floors, as a row from either side brings its own.
func (joining *joinPlan) joinFloors(out []relCol) []relCol {
	out = clearFloors(out)
	if joining.lookup {
		// A later right row never pairs an old left row.
		for index := range joining.lw {
			out[index].floor = joining.l.rel.cols[index].floor
		}
		return out
	}
	if joining.kind != InnerJoin {
		return out
	}
	for index, left := range joining.lkeys {
		right := joining.rkeys[index]
		if left.col < 0 || right.col < 0 {
			continue
		}
		floor := lowerOf(joining.l.rel.cols[left.col].floor, joining.r.rel.cols[right.col].floor)
		if floor == nil {
			continue
		}
		out[left.col].floor = floor
		out[joining.lw+right.col].floor = floor
	}
	return out
}

// expiry returns the join's test in the graph being built, or nil when no
// condition bounds either side.
func (joining *joinPlan) expiry(build *gctx) func() (func(row.Row) bool, func(row.Row) bool) {
	leftTest, rightTest := expiryTest(build, joining.leftBounds), expiryTest(build, joining.rightBounds)
	if leftTest == nil && rightTest == nil {
		return nil
	}
	return func() (left func(row.Row) bool, right func(row.Row) bool) {
		if leftTest != nil {
			left = leftTest()
		}
		if rightTest != nil {
			right = rightTest()
		}
		return left, right
	}
}

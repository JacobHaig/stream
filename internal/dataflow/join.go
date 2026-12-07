package dataflow

import (
	"context"
	"io"

	"github.com/uhstray-io/stream/zset"
)

// JoinMode selects inner, left outer or full outer join.
type JoinMode int

// The join modes.
const (
	InnerJoin JoinMode = iota
	LeftJoin
	FullJoin
)

// JoinNode is an incremental equi-join. It keeps both inputs integrated and
// indexed by key, and computes
//
//	Δ(A⋈B) = ΔA⋈B + A⋈ΔB + ΔA⋈ΔB
//
// where A and B are the inputs before this epoch. For outer joins it also
// tracks, per key, whether the other side has rows: a key that gains its
// first match retracts the unmatched rows it emitted before, and a key that
// loses its last match emits them again.
type JoinNode[L, R, K, O comparable] struct {
	nodeBase
	mode      JoinMode
	lk        func(L) K
	rk        func(R) K
	pair      func(L, R) O
	leftOnly  func(L) O
	rightOnly func(R) O
	left      index[K, L]
	right     index[K, R]
	match     func(L, R) bool // residual predicate; nil means none
}

// WithMatch sets a residual predicate: a left and a right row with equal
// keys only join when match returns true. For outer joins, a row is
// unmatched when no row of the other side with its key passes match; that
// status is recomputed for every key a batch touches, at a cost of
// |left rows of the key| x |right rows of the key|. It returns n.
func (n *JoinNode[L, R, K, O]) WithMatch(match func(L, R) bool) *JoinNode[L, R, K, O] {
	n.match = match
	return n
}

// NewJoin returns a join node. pair builds the output row for a matching
// pair. leftOnly (LeftJoin and FullJoin) builds the row for a left row that
// has no match; rightOnly (FullJoin) does the same for a right row. Unused
// builders may be nil.
func NewJoin[L, R, K, O comparable](
	mode JoinMode, left, right NodeID,
	lk func(L) K, rk func(R) K,
	pair func(L, R) O, leftOnly func(L) O, rightOnly func(R) O,
) *JoinNode[L, R, K, O] {
	label := [...]string{InnerJoin: "join", LeftJoin: "left_join", FullJoin: "full_join"}[mode]
	return &JoinNode[L, R, K, O]{
		nodeBase: newBase(label, left, right),
		mode:     mode, lk: lk, rk: rk,
		pair: pair, leftOnly: leftOnly, rightOnly: rightOnly,
		left: index[K, L]{}, right: index[K, R]{},
	}
}

// Stateful implements Node.
func (n *JoinNode[L, R, K, O]) Stateful() bool { return true }

// StateSize implements StateSizer: the keys held on both sides.
func (n *JoinNode[L, R, K, O]) StateSize() int { return len(n.left) + len(n.right) }

// matchFlip records, for one key, whether each side had rows before the
// epoch and has rows after it.
type matchFlip struct{ lOld, lNew, rOld, rNew bool }

// Step implements Node.
func (n *JoinNode[L, R, K, O]) Step(_ context.Context, inputs []any) (any, error) {
	dl, err := batchOf[L](inputs[0])
	if err != nil {
		return nil, err
	}
	dr, err := batchOf[R](inputs[1])
	if err != nil {
		return nil, err
	}
	if n.match != nil {
		return n.stepResidual(dl, dr), nil
	}
	var out zset.Batch[O]
	emit := func(o O, w int64) {
		if w != 0 {
			out = append(out, zset.Change[O]{Row: o, Weight: w})
		}
	}
	outer := n.mode != InnerJoin
	full := n.mode == FullJoin

	var keys keyOrder[K]
	var flips map[K]matchFlip
	if outer {
		flips = n.flips(dl, dr, &keys)
		// Retract unmatched rows that gain a match, using the old state.
		for _, k := range keys.keys {
			f := flips[k]
			if !f.rOld && f.rNew {
				for _, l := range n.left.rows(k) {
					emit(n.leftOnly(l.Row), -l.Weight)
				}
			}
			if full && !f.lOld && f.lNew {
				for _, r := range n.right.rows(k) {
					emit(n.rightOnly(r.Row), -r.Weight)
				}
			}
		}
	}

	// ΔA⋈B, then integrate ΔA, then (A+ΔA)⋈ΔB = A⋈ΔB + ΔA⋈ΔB.
	for _, c := range dl {
		k := n.lk(c.Row)
		for _, r := range n.right.rows(k) {
			emit(n.pair(c.Row, r.Row), c.Weight*r.Weight)
		}
		if outer {
			if f := flips[k]; !f.rOld && !f.rNew {
				emit(n.leftOnly(c.Row), c.Weight)
			}
		}
	}
	for _, c := range dl {
		n.left.add(n.lk(c.Row), c.Row, c.Weight)
	}
	for _, c := range dr {
		k := n.rk(c.Row)
		for _, l := range n.left.rows(k) {
			emit(n.pair(l.Row, c.Row), l.Weight*c.Weight)
		}
		if full {
			if f := flips[k]; !f.lOld && !f.lNew {
				emit(n.rightOnly(c.Row), c.Weight)
			}
		}
	}
	for _, c := range dr {
		n.right.add(n.rk(c.Row), c.Row, c.Weight)
	}

	if outer {
		// Emit rows that lost their last match, using the new state.
		for _, k := range keys.keys {
			f := flips[k]
			if f.rOld && !f.rNew {
				for _, l := range n.left.rows(k) {
					emit(n.leftOnly(l.Row), l.Weight)
				}
			}
			if full && f.lOld && !f.lNew {
				for _, r := range n.right.rows(k) {
					emit(n.rightOnly(r.Row), r.Weight)
				}
			}
		}
	}
	return out, nil
}

// stepResidual is Step with a residual predicate.
func (n *JoinNode[L, R, K, O]) stepResidual(dl zset.Batch[L], dr zset.Batch[R]) zset.Batch[O] {
	var out zset.Batch[O]
	emit := func(o O, w int64) {
		if w != 0 {
			out = append(out, zset.Change[O]{Row: o, Weight: w})
		}
	}
	outer := n.mode != InnerJoin
	var keys keyOrder[K]
	if outer {
		for _, c := range dl {
			keys.add(n.lk(c.Row))
		}
		for _, c := range dr {
			keys.add(n.rk(c.Row))
		}
		for _, k := range keys.keys {
			n.unmatched(k, -1, emit)
		}
	}
	for _, c := range dl {
		for _, r := range n.right.rows(n.lk(c.Row)) {
			if n.match(c.Row, r.Row) {
				emit(n.pair(c.Row, r.Row), c.Weight*r.Weight)
			}
		}
	}
	for _, c := range dl {
		n.left.add(n.lk(c.Row), c.Row, c.Weight)
	}
	for _, c := range dr {
		for _, l := range n.left.rows(n.rk(c.Row)) {
			if n.match(l.Row, c.Row) {
				emit(n.pair(l.Row, c.Row), l.Weight*c.Weight)
			}
		}
	}
	for _, c := range dr {
		n.right.add(n.rk(c.Row), c.Row, c.Weight)
	}
	if outer {
		for _, k := range keys.keys {
			n.unmatched(k, 1, emit)
		}
	}
	return out
}

// unmatched emits, with weights times sign, the rows of key k that have no
// match on the other side (left rows; right rows too for a full join).
func (n *JoinNode[L, R, K, O]) unmatched(k K, sign int64, emit func(O, int64)) {
	ls, rs := n.left.rows(k), n.right.rows(k)
	for _, l := range ls {
		matched := false
		for _, r := range rs {
			if r.Weight > 0 && n.match(l.Row, r.Row) {
				matched = true
				break
			}
		}
		if !matched {
			emit(n.leftOnly(l.Row), sign*l.Weight)
		}
	}
	if n.mode != FullJoin {
		return
	}
	for _, r := range rs {
		matched := false
		for _, l := range ls {
			if l.Weight > 0 && n.match(l.Row, r.Row) {
				matched = true
				break
			}
		}
		if !matched {
			emit(n.rightOnly(r.Row), sign*r.Weight)
		}
	}
}

// flips computes the match status of every key touched by dl or dr, before
// either delta is integrated.
func (n *JoinNode[L, R, K, O]) flips(dl zset.Batch[L], dr zset.Batch[R], keys *keyOrder[K]) map[K]matchFlip {
	dL := map[K]int64{}
	dR := map[K]int64{}
	for _, c := range dl {
		k := n.lk(c.Row)
		dL[k] += c.Weight
		keys.add(k)
	}
	for _, c := range dr {
		k := n.rk(c.Row)
		dR[k] += c.Weight
		keys.add(k)
	}
	flips := make(map[K]matchFlip, len(keys.keys))
	for _, k := range keys.keys {
		lt, rt := n.left.total(k), n.right.total(k)
		flips[k] = matchFlip{lOld: lt > 0, lNew: lt+dL[k] > 0, rOld: rt > 0, rNew: rt+dR[k] > 0}
	}
	return flips
}

type joinState[K, L, R comparable] struct {
	Left  []indexEntry[K, L]
	Right []indexEntry[K, R]
}

// Snapshot implements Node.
func (n *JoinNode[L, R, K, O]) Snapshot(w io.Writer) error {
	return encodeState(w, joinState[K, L, R]{Left: n.left.entries(), Right: n.right.entries()})
}

// Restore implements Node.
func (n *JoinNode[L, R, K, O]) Restore(r io.Reader) error {
	var st joinState[K, L, R]
	if err := decodeState(r, &st); err != nil {
		return err
	}
	n.left, n.right = loadIndex(st.Left), loadIndex(st.Right)
	return nil
}

// LookupJoinNode is a stream-static join. Each left change is joined with the
// right side's integrated state at that epoch (including the right side's
// changes of the same epoch). Later right-side changes never retract earlier
// output, so the output is append-only when the left input is.
type LookupJoinNode[L, R, K, O comparable] struct {
	nodeBase
	lk    func(L) K
	rk    func(R) K
	pair  func(L, R) O
	right index[K, R]
}

// NewLookupJoin returns a stream-static join node.
func NewLookupJoin[L, R, K, O comparable](left, right NodeID, lk func(L) K, rk func(R) K, pair func(L, R) O) *LookupJoinNode[L, R, K, O] {
	return &LookupJoinNode[L, R, K, O]{
		nodeBase: newBase("lookup_join", left, right),
		lk:       lk, rk: rk, pair: pair,
		right: index[K, R]{},
	}
}

// Stateful implements Node.
func (n *LookupJoinNode[L, R, K, O]) Stateful() bool { return true }

// StateSize implements StateSizer: the keys held on the right side.
func (n *LookupJoinNode[L, R, K, O]) StateSize() int { return len(n.right) }

// Step implements Node.
func (n *LookupJoinNode[L, R, K, O]) Step(_ context.Context, inputs []any) (any, error) {
	dl, err := batchOf[L](inputs[0])
	if err != nil {
		return nil, err
	}
	dr, err := batchOf[R](inputs[1])
	if err != nil {
		return nil, err
	}
	for _, c := range dr {
		n.right.add(n.rk(c.Row), c.Row, c.Weight)
	}
	var out zset.Batch[O]
	for _, c := range dl {
		for _, r := range n.right.rows(n.lk(c.Row)) {
			if w := c.Weight * r.Weight; w != 0 {
				out = append(out, zset.Change[O]{Row: n.pair(c.Row, r.Row), Weight: w})
			}
		}
	}
	return out, nil
}

// Snapshot implements Node.
func (n *LookupJoinNode[L, R, K, O]) Snapshot(w io.Writer) error {
	return encodeState(w, n.right.entries())
}

// Restore implements Node.
func (n *LookupJoinNode[L, R, K, O]) Restore(r io.Reader) error {
	var es []indexEntry[K, R]
	if err := decodeState(r, &es); err != nil {
		return err
	}
	n.right = loadIndex(es)
	return nil
}

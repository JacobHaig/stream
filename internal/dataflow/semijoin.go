package dataflow

import (
	"context"
	"io"
	"slices"

	"github.com/uhstray-io/stream/zset"
)

// SemiJoinNode keeps the left rows whose key has rows on the right side
// (semi-join), or the left rows whose key has none (anti-join). The left
// side is integrated and indexed by key; the right side keeps only the total
// weight per key.
type SemiJoinNode[T, U, K comparable] struct {
	nodeBase
	keySharing[K]
	anti  bool
	pass  func(T) bool
	lk    func(T) K
	rk    func(U) K
	left  index[K, T]
	right map[K]int64

	match     func(T, U) bool // residual predicate; nil means none
	rightRows index[K, U]     // the right rows, kept only with a residual
	counts    stateCount      // what the last Step did to the three maps
	expiry    joinExpiry[T, U]
}

// PassIf accepts left rows independently of the join. These rows never
// enter the index, so later membership changes cannot emit them again.
func (join *SemiJoinNode[T, U, K]) PassIf(pass func(T) bool) { join.pass = pass }

// WithMatch sets a residual predicate: a left row matches a right row with
// the same key only when match returns true. The right rows are then kept,
// and the status of every left row of a touched key is recomputed. It
// returns n.
func (n *SemiJoinNode[T, U, K]) WithMatch(match func(T, U) bool) *SemiJoinNode[T, U, K] {
	n.match = match
	n.rightRows = index[K, U]{}
	return n
}

// NewSemiJoin returns a semi-join node, or an anti-join node when anti is
// true.
func NewSemiJoin[T, U, K comparable](anti bool, left, right NodeID, lk func(T) K, rk func(U) K) *SemiJoinNode[T, U, K] {
	label := "semi_join"
	if anti {
		label = "anti_join"
	}
	return &SemiJoinNode[T, U, K]{
		nodeBase: newBase(label, left, right),
		anti:     anti, lk: lk, rk: rk,
		left: index[K, T]{}, right: map[K]int64{},
	}
}

// Stateful implements Node.
func (n *SemiJoinNode[T, U, K]) Stateful() bool { return true }

// StateSize implements StateSizer: the keys held on both sides.
func (n *SemiJoinNode[T, U, K]) StateSize() int { return len(n.left) + len(n.right) + len(n.rightRows) }

// StateChanges implements StateChanger: the keys of the three maps that the
// last Step added or changed, and the keys it dropped. A key written
// several times in one Step counts once.
func (semiJoin *SemiJoinNode[T, U, K]) StateChanges() (updated, removed int64) {
	return semiJoin.counts.changes()
}

// Step implements Node.
func (n *SemiJoinNode[T, U, K]) Step(_ context.Context, inputs []any) (any, error) {
	n.counts.begin()
	dl, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	dr, err := batchOf[U](inputs[1])
	if err != nil {
		return nil, err
	}
	if n.match != nil {
		kept, pending := n.partition(nil, dl)
		out := n.stepResidual(pending, dr)
		if len(kept) > 0 {
			out = append(kept, out...)
		}
		n.dropExpired()
		return out, nil
	}
	var out zset.Batch[T]
	var keys keyOrder[K]
	dR := map[K]int64{}
	for _, c := range dr {
		k := n.rk(c.Row)
		dR[k] += c.Weight
		keys.add(k)
	}
	// Keys whose match status flips emit or retract all their old left rows.
	for _, k := range keys.keys {
		old, now := n.right[k] > 0, n.right[k]+dR[k] > 0
		if old == now {
			continue
		}
		sign := int64(1)
		if now == n.anti {
			sign = -1
		}
		for _, l := range n.left.rows(k) {
			out = append(out, zset.Change[T]{Row: l.Row, Weight: sign * l.Weight})
		}
	}
	out, dl = n.partition(out, dl)
	// The key of a left row is wanted twice, to test it and to index it.
	leftKeys := make([]K, len(dl))
	for i, c := range dl {
		leftKeys[i] = n.lk(c.Row)
	}
	// Integrate before writing into the space occupied by pending rows.
	addBatchKeyed(n.left, &n.counts, n.copyKey, leftKeys, dl)
	// New left rows pass when their key matches (semi) or does not (anti)
	// in the new state.
	for i, c := range dl {
		k := leftKeys[i]
		if (n.right[k]+dR[k] > 0) != n.anti {
			out = append(out, c)
		}
	}
	// A weight in right is never 0, so an old of 0 means the key was not
	// there, and t != old means this Step wrote a new weight. Assigning
	// replaces the key in the map, so it takes a key to keep each time.
	for _, k := range keys.keys {
		old := n.right[k]
		switch t := old + dR[k]; {
		case t == old:
		case t != 0:
			n.right[ownKey(n.copyKey, k)] = t
			n.counts.changed()
		default:
			delete(n.right, k)
			n.counts.dropped()
		}
	}
	return out, nil
}

// partition keeps rows that already pass at the front of the output
// buffer. The remaining rows occupy its spare capacity in input order.
// Once indexed, each pending row can produce at most one output, so
// writing those outputs in order cannot overwrite an unread row.
func (join *SemiJoinNode[T, U, K]) partition(out, left zset.Batch[T]) (zset.Batch[T], zset.Batch[T]) {
	if join.pass == nil || len(left) == 0 {
		return out, left
	}
	out = slices.Grow(out, len(left))
	end := len(out) + len(left)
	scratch := out[:end]
	start := end
	for _, change := range left {
		if join.pass(change.Row) {
			out = append(out, change)
		} else {
			start--
			scratch[start] = change
		}
	}
	pending := scratch[start:]
	slices.Reverse(pending)
	return out, pending
}

// stepResidual is Step with a residual predicate.
func (n *SemiJoinNode[T, U, K]) stepResidual(dl zset.Batch[T], dr zset.Batch[U]) zset.Batch[T] {
	// Each side's keys are wanted twice, to order them and to index the
	// rows, so they are built once.
	leftKeys := make([]K, len(dl))
	rightKeys := make([]K, len(dr))
	var keys keyOrder[K]
	for i, c := range dl {
		leftKeys[i] = n.lk(c.Row)
		keys.add(leftKeys[i])
	}
	for i, c := range dr {
		rightKeys[i] = n.rk(c.Row)
		keys.add(rightKeys[i])
	}
	var out zset.Batch[T]
	emit := func(k K, sign int64) {
		rs := n.rightRows.rows(k)
		for _, l := range n.left.rows(k) {
			matched := false
			for _, r := range rs {
				if r.Weight > 0 && n.match(l.Row, r.Row) {
					matched = true
					break
				}
			}
			if matched != n.anti {
				out = append(out, zset.Change[T]{Row: l.Row, Weight: sign * l.Weight})
			}
		}
	}
	for _, k := range keys.keys {
		emit(k, -1)
	}
	addBatchKeyed(n.left, &n.counts, n.copyKey, leftKeys, dl)
	addBatchKeyed(n.rightRows, &n.counts, n.copyKey, rightKeys, dr)
	for _, k := range keys.keys {
		emit(k, 1)
	}
	return zset.ConsolidateBy(out, func(t T) T { return t })
}

type semiJoinState[K, T, U comparable] struct {
	Left      []indexEntry[K, T]
	Right     map[K]int64
	RightRows []indexEntry[K, U]
}

// Snapshot implements Node.
func (n *SemiJoinNode[T, U, K]) Snapshot(w io.Writer) error {
	return encodeState(w, semiJoinState[K, T, U]{Left: n.left.entries(), Right: n.right, RightRows: n.rightRows.entries()})
}

// Restore implements Node.
func (n *SemiJoinNode[T, U, K]) Restore(r io.Reader) error {
	var st semiJoinState[K, T, U]
	if err := decodeState(r, &st); err != nil {
		return err
	}
	n.left = loadIndex(st.Left)
	n.right = st.Right
	if n.right == nil {
		n.right = map[K]int64{}
	}
	if n.match != nil {
		n.rightRows = loadIndex(st.RightRows)
	}
	return nil
}

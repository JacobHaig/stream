package dataflow

import (
	"context"
	"io"

	"github.com/uhstray-io/stream/zset"
)

// SemiJoinNode keeps the left rows whose key has rows on the right side
// (semi-join), or the left rows whose key has none (anti-join). The left
// side is integrated and indexed by key; the right side keeps only the total
// weight per key.
type SemiJoinNode[T, U, K comparable] struct {
	nodeBase
	anti  bool
	lk    func(T) K
	rk    func(U) K
	left  index[K, T]
	right map[K]int64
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

// Step implements Node.
func (n *SemiJoinNode[T, U, K]) Step(_ context.Context, inputs []any) (any, error) {
	dl, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, err
	}
	dr, err := batchOf[U](inputs[1])
	if err != nil {
		return nil, err
	}
	var keys keyOrder[K]
	dR := map[K]int64{}
	for _, c := range dr {
		k := n.rk(c.Row)
		dR[k] += c.Weight
		keys.add(k)
	}
	var out zset.Batch[T]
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
	// New left rows pass when their key matches (semi) or does not (anti)
	// in the new state.
	for _, c := range dl {
		k := n.lk(c.Row)
		if (n.right[k]+dR[k] > 0) != n.anti {
			out = append(out, c)
		}
	}
	for _, c := range dl {
		n.left.add(n.lk(c.Row), c.Row, c.Weight)
	}
	for _, k := range keys.keys {
		if t := n.right[k] + dR[k]; t != 0 {
			n.right[k] = t
		} else {
			delete(n.right, k)
		}
	}
	return out, nil
}

type semiJoinState[K, T comparable] struct {
	Left  []indexEntry[K, T]
	Right map[K]int64
}

// Snapshot implements Node.
func (n *SemiJoinNode[T, U, K]) Snapshot(w io.Writer) error {
	return encodeState(w, semiJoinState[K, T]{Left: n.left.entries(), Right: n.right})
}

// Restore implements Node.
func (n *SemiJoinNode[T, U, K]) Restore(r io.Reader) error {
	var st semiJoinState[K, T]
	if err := decodeState(r, &st); err != nil {
		return err
	}
	n.left = loadIndex(st.Left)
	n.right = st.Right
	if n.right == nil {
		n.right = map[K]int64{}
	}
	return nil
}

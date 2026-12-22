package dataflow

import (
	"slices"

	"github.com/uhstray-io/stream/zset"
)

// ScalarRight selects the probe order for a left join with a scalar
// subquery. The right side usually has at most one row per key, but
// converting numeric keys for comparison can make separate groups equal.
func (join *JoinNode[L, R, K, O]) ScalarRight() {
	join.scalar = true
}

// Apply right changes to old left rows, then join the left delta with
// the new right side. Only a right change needs to read old left rows.
// A replacement walks the bag once, emitting both signs directly.
func (join *JoinNode[L, R, K, O]) stepScalar(left zset.Batch[L], right zset.Batch[R]) zset.Batch[O] {
	var order keyOrder[K]
	changes := make(map[K]zset.Batch[R])
	rightKeys := make([]K, len(right))
	for index, change := range right {
		key := join.rk(change.Row)
		rightKeys[index] = key
		order.add(key)
		changes[key] = append(changes[key], change)
	}
	out := make(zset.Batch[O], 0, len(left))
	for _, key := range order.keys {
		rows := join.left.rows(key)
		if len(rows) == 0 {
			continue
		}
		before := join.right.total(key)
		after := before
		for _, change := range changes[key] {
			after += change.Weight
		}
		var padding int64
		if before <= 0 && after > 0 {
			padding = -1
		}
		if before > 0 && after <= 0 {
			padding = 1
		}
		if len(order.keys) == 1 {
			count := len(changes[key])
			if padding != 0 {
				count++
			}
			out = slices.Grow(out, len(rows)*count+len(left))
		}
		for _, outer := range rows {
			if padding != 0 {
				out = append(out, zset.Change[O]{Row: join.leftOnly(outer.Row), Weight: padding * outer.Weight})
			}
			for _, change := range changes[key] {
				out = append(out, zset.Change[O]{Row: join.pair(outer.Row, change.Row), Weight: outer.Weight * change.Weight})
			}
		}
	}
	join.log.addRightKeyed(join.right, &join.counts, join.copyKey, rightKeys, right)
	leftKeys := make([]K, len(left))
	for index, change := range left {
		key := join.lk(change.Row)
		leftKeys[index] = key
		matches := join.right.rows(key)
		if len(matches) == 0 {
			out = append(out, zset.Change[O]{Row: join.leftOnly(change.Row), Weight: change.Weight})
		}
		for _, match := range matches {
			out = append(out, zset.Change[O]{Row: join.pair(change.Row, match.Row), Weight: change.Weight * match.Weight})
		}
	}
	if !join.loadScalarBag(leftKeys, left) {
		join.log.addLeftKeyed(join.left, &join.counts, join.copyKey, leftKeys, left)
	}
	return out
}

// A global scalar puts the entire initial load in one bag. Build its
// position map first, then allocate the row slice once.
// Retractions need the usual swap-on-delete order for delta replay.
func (join *JoinNode[L, R, K, O]) loadScalarBag(keys []K, left zset.Batch[L]) bool {
	if len(left) < replayParallel {
		return false
	}
	mapped, ok := join.left.(index[K, L])
	if !ok || len(mapped) != 0 {
		return false
	}
	key := keys[0]
	for index, change := range left {
		if keys[index] != key || change.Weight <= 0 {
			return false
		}
	}
	positions := make(map[L]int)
	for _, change := range left {
		if _, ok := positions[change.Row]; !ok {
			positions[change.Row] = len(positions)
		}
	}
	// Leave the same quarter of spare capacity as growing a large slice.
	// Otherwise the first append would immediately copy the entire bag.
	size := len(positions)
	held := &bag[L]{pos: positions, rows: make([]zset.Change[L], size, size+size/4)}
	for _, change := range left {
		slot := &held.rows[positions[change.Row]]
		slot.Row = change.Row
		slot.Weight += change.Weight
		held.total += change.Weight
	}
	mapped[ownKey(join.copyKey, key)] = held
	join.counts.changed()
	join.log.recordLeft(keys, left)
	return true
}

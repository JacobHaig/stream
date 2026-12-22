package dataflow

import (
	"context"
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Offset reads a value from a neighbour, or the current row's default
// when that neighbour does not exist. A negative distance looks back.
type Offset struct {
	Distance       int64
	Value, Default func(row.Row) row.Value
}

// OffsetNode keeps a sorted weighted bag per partition, even for append-only
// inputs. Any row can acquire a new neighbour. Only the bags are saved.
type OffsetNode struct {
	*DistinctNode[row.Row, row.Row]
	width   int
	offsets []Offset
}

func NewOffset(input NodeID, key func(row.Row) row.Row, order func(row.Row, row.Row) int, width int, offsets []Offset) *OffsetNode {
	groups := NewDistinct(input, key)
	groups.label = "offset window"
	groups.order = order
	return &OffsetNode{groups, width, offsets}
}

func (*OffsetNode) split([]splitInput) (splitMode, bool) { return splitWaits, false }

func (node *OffsetNode) Step(_ context.Context, inputs []any) (any, error) {
	batch, err := batchOf[row.Row](inputs[0])
	if err != nil {
		return nil, err
	}
	node.counts.begin()
	node.expiry.dropped = 0
	if node.dirty == nil {
		node.dirty = map[row.Row]struct{}{}
	}
	var touched keyOrder[row.Row]
	var existed []bool
	var out zset.Batch[row.Row]
	for _, change := range batch {
		if change.Weight == 0 {
			continue
		}
		key := node.key(change.Row)
		group := node.state[key]
		if group == nil {
			group = &distinctGroup[row.Row]{}
			node.state[key] = group
		}
		if touched.add(key) {
			node.dirty[key] = struct{}{}
			existed = append(existed, len(group.rows.rows) > 0)
			out = node.emit(out, group.rows.rows, -1)
		}
		group.rows.add(change.Row, change.Weight)
	}
	for index, key := range touched.keys {
		group := node.state[key]
		if len(group.rows.rows) == 0 {
			delete(node.state, key)
			if existed[index] {
				node.counts.dropped()
			}
			continue
		}
		for _, entry := range group.rows.rows {
			if entry.Weight < 0 {
				return nil, fmt.Errorf("offset window: removed a row that is not present")
			}
		}
		slices.SortFunc(group.rows.rows, func(left, right zset.Change[row.Row]) int { return node.order(left.Row, right.Row) })
		group.rows.pos = nil
		node.counts.changed()
		node.touch(group)
		out = node.emit(out, group.rows.rows, 1)
	}
	for _, key := range dropExpired(node.state, &node.expiry) {
		node.dirty[key] = struct{}{}
	}
	for _, key := range node.dropUntouched() {
		node.dirty[key] = struct{}{}
	}
	return zset.Consolidate(out), nil
}

// Each cursor tracks a run of identical copies. Emit up to the next
// boundary of any run, without expanding large weights or offsets.
func (node *OffsetNode) emit(out zset.Batch[row.Row], rows []zset.Change[row.Row], sign int64) zset.Batch[row.Row] {
	type cursor struct {
		index     int
		remaining int64
	}
	cursors := make([]cursor, len(node.offsets))
	values := make([]row.Value, len(node.offsets))
	for index, offset := range node.offsets {
		distance := offset.Distance
		if distance < 0 {
			cursors[index] = cursor{-1, -distance}
			continue
		}
		for position, entry := range rows {
			if distance < entry.Weight {
				cursors[index] = cursor{position, entry.Weight - distance}
				break
			}
			distance -= entry.Weight
		}
	}
	for _, entry := range rows {
		for left := entry.Weight; left > 0; {
			weight := left
			for index, offset := range node.offsets {
				current := cursors[index]
				if current.remaining > 0 {
					weight = min(weight, current.remaining)
				}
				if current.index < 0 || current.remaining == 0 {
					values[index] = offset.Default(entry.Row)
				} else {
					values[index] = offset.Value(rows[current.index].Row)
				}
			}
			out = append(out, zset.Change[row.Row]{Row: row.Concat(entry.Row, node.width, row.Make(values...)), Weight: sign * weight})
			left -= weight
			for index := range cursors {
				current := &cursors[index]
				if current.remaining == 0 {
					continue
				}
				current.remaining -= weight
				if current.remaining == 0 {
					current.index++
					if current.index < len(rows) {
						current.remaining = rows[current.index].Weight
					}
				}
			}
		}
	}
	return out
}

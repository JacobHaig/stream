package dataflow

import (
	"context"
	"fmt"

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
	groups := partitionChanges(batch, node.DistinctNode)
	// Only a lead can change a preceding row. Each distinct entry
	// covers at least one position, so this is a conservative bound.
	var lead int64
	for _, offset := range node.offsets {
		lead = max(lead, offset.Distance)
	}
	var out zset.Batch[row.Row]
	for _, updates := range groups {
		rows := node.state[updates.key].rows.rows
		out = node.emit(out, rows, int(max(0, int64(updates.start)-lead)), -1)
	}
	for _, updates := range groups {
		key := updates.key
		group := node.state[key]
		existed := len(group.rows.rows) > 0
		updates.merge(&group.rows, node.order)
		if len(group.rows.rows) == 0 {
			delete(node.state, key)
			if existed {
				node.counts.dropped()
			}
			continue
		}
		for _, entry := range group.rows.rows[updates.start:] {
			if entry.Weight < 0 {
				return nil, fmt.Errorf("offset window: removed a row that is not present")
			}
		}
		node.counts.changed()
		node.touch(group)
		out = node.emit(out, group.rows.rows, int(max(0, int64(updates.start)-lead)), 1)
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
func (node *OffsetNode) emit(out zset.Batch[row.Row], rows []zset.Change[row.Row], start int, sign int64) zset.Batch[row.Row] {
	if len(rows) == start {
		return out
	}
	type cursor struct {
		index     int
		remaining int64
	}
	cursors := make([]cursor, len(node.offsets))
	var builder row.Builder
	for index, offset := range node.offsets {
		distance := offset.Distance
		if distance < 0 {
			// Walk backwards by runs. If the lag reaches past the
			// beginning, the missing positions use the default.
			position := start
			for position > 0 && distance < 0 {
				position--
				distance += rows[position].Weight
			}
			if distance < 0 {
				cursors[index] = cursor{-1, -distance}
			} else {
				cursors[index] = cursor{position, rows[position].Weight - distance}
			}
			continue
		}
		for position := start; position < len(rows); position++ {
			if distance < rows[position].Weight {
				cursors[index] = cursor{position, rows[position].Weight - distance}
				break
			}
			distance -= rows[position].Weight
		}
	}
	for _, entry := range rows[start:] {
		for left := entry.Weight; left > 0; {
			weight := left
			for index, offset := range node.offsets {
				current := cursors[index]
				if current.remaining > 0 {
					weight = min(weight, current.remaining)
				}
				if current.index < 0 || current.remaining == 0 {
					builder.Append(offset.Default(entry.Row))
				} else {
					builder.Append(offset.Value(rows[current.index].Row))
				}
			}
			out = append(out, zset.Change[row.Row]{Row: row.Concat(entry.Row, node.width, builder.Row()), Weight: sign * weight})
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

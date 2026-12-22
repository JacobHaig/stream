package dataflow

import (
	"context"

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
	*orderedNode
	width   int
	offsets []Offset
}

func NewOffset(input NodeID, key func(row.Row) row.Row, order func(row.Row, row.Row) int, width int, offsets []Offset) *OffsetNode {
	return &OffsetNode{newOrdered(input, key, order, "offset window"), width, offsets}
}

func (*OffsetNode) split([]splitInput) (splitMode, bool) { return splitWaits, false }

func (node *OffsetNode) Step(_ context.Context, inputs []any) (any, error) {
	batch, err := batchOf[row.Row](inputs[0])
	if err != nil {
		return nil, err
	}
	groups, err := node.partitionChanges(batch, 0)
	if err != nil {
		return nil, err
	}
	var lag, lead int64
	for _, offset := range node.offsets {
		lead = max(lead, offset.Distance)
		lag = max(lag, -offset.Distance)
	}
	var out zset.Batch[row.Row]
	// Every distinct run produces at least one result on initial load.
	if len(node.trees) == 0 {
		count := 0
		for _, updates := range groups {
			count += len(updates.delta)
		}
		out = make(zset.Batch[row.Row], 0, count)
	}
	cursors := make([]orderCursor, len(node.offsets)+1)
	for _, updates := range groups {
		tree := node.trees[updates.key]
		delta := updates.delta
		if len(delta) > 0 {
			if tree == nil || node.order(tree.last.Row, delta[0].Row) < 0 {
				// A sorted append is one interval, however large the batch.
				end := tree.copies()
				start := max(0, end-lead)
				out = node.emit(out, tree, start, end, -1, cursors)
				tree = node.merge(tree, delta)
				out = node.emit(out, tree, start, tree.total, 1, cursors)
			} else {
				out = node.windows(out, tree, delta, lag, lead, -1, cursors)
				tree = node.merge(tree, delta)
				out = node.windows(out, tree, delta, lag, lead, 1, cursors)
			}
		}
		node.save(updates.key, tree)
	}
	node.expire()
	return zset.Consolidate(out), nil
}

// A changed run can affect only lead copies before it and lag copies
// after it. Merge overlapping intervals in each version separately.
// Outside their union the same copies still have the same neighbours.
func (node *OffsetNode) windows(out zset.Batch[row.Row], tree *orderTree, delta zset.Batch[row.Row], lag, lead, sign int64, cursors []orderCursor) zset.Batch[row.Row] {
	if tree == nil {
		return out
	}
	var start, end int64
	for _, change := range delta {
		before, weight := tree.locate(change.Row, node.order)
		left := max(0, before-lead)
		if left > end {
			out = node.emit(out, tree, start, end, sign, cursors)
			start = left
		}
		end = before + weight
		end += min(lag, tree.total-end)
	}
	return node.emit(out, tree, start, end, sign, cursors)
}

// Advance to the next run boundary of any column. A cursor before the
// first copy or past the end supplies the default for the current row.
func (node *OffsetNode) emit(out zset.Batch[row.Row], tree *orderTree, start, end, sign int64, cursors []orderCursor) zset.Batch[row.Row] {
	if start == end {
		return out
	}
	source := &cursors[0]
	source.seek(tree, start)
	neighbours := cursors[1:]
	for index, offset := range node.offsets {
		neighbours[index].seek(tree, start+min(offset.Distance, tree.total-start))
	}
	var builder row.Builder
	for start < end {
		weight := min(source.remaining, end-start)
		for index, offset := range node.offsets {
			neighbour := &neighbours[index]
			if neighbour.remaining > 0 {
				weight = min(weight, neighbour.remaining)
			}
			if neighbour.current == nil {
				builder.Append(offset.Default(source.current.Row))
			} else {
				builder.Append(offset.Value(neighbour.current.Row))
			}
		}
		out = append(out, zset.Change[row.Row]{Row: row.Concat(source.current.Row, node.width, builder.Row()), Weight: sign * weight})
		start += weight
		for index := range cursors {
			cursors[index].advance(weight)
		}
	}
	return out
}

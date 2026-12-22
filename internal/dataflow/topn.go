package dataflow

import (
	"context"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// TopNNode retains all candidates on retractable inputs. An insert-only
// input can forget rows once they fall below the cutoff.
type TopNNode struct {
	*orderedNode
	limit int
	width int
	peers func(row.Row, row.Row) bool
	dense bool
}

// NewTopN appends a one-based number after width columns. order must break
// all ties between different rows. limit must be positive.
func NewTopN(input NodeID, key func(row.Row) row.Row, order func(row.Row, row.Row) int, limit, width int) *TopNNode {
	return &TopNNode{orderedNode: newOrdered(input, key, order, "top n"), limit: limit, width: width}
}

// A better row retracts earlier ranks even when the input only inserts.
func (node *TopNNode) split([]splitInput) (splitMode, bool) { return splitWaits, false }

// WithTies gives peers the same rank. Dense ranks count distinct order
// keys. Ordinary ranks count all preceding copies, including duplicates.
func (node *TopNNode) WithTies(peers func(row.Row, row.Row) bool, dense bool) *TopNNode {
	node.peers, node.dense = peers, dense
	node.densePeers = nil
	if dense {
		node.densePeers = peers
	}
	return node
}

type rankedRow struct {
	value        row.Row
	rank, weight int64
}

// changes matches row_number entries by position and peers by row.
// A tied row can gain or lose copies while keeping its rank.
func (node *TopNNode) changes(out zset.Batch[row.Row], old, next []rankedRow) zset.Batch[row.Row] {
	emit := func(entry rankedRow, weight int64) {
		if weight != 0 {
			value := row.Concat(entry.value, node.width, row.Make(row.Int(entry.rank)))
			out = append(out, zset.Change[row.Row]{Row: value, Weight: weight})
		}
	}
	for len(old) > 0 && len(next) > 0 {
		before, after := old[0], next[0]
		order := 0
		if node.peers != nil {
			order = node.order(before.value, after.value)
		}
		switch {
		case order < 0:
			emit(before, -before.weight)
		case order > 0:
			emit(after, after.weight)
		case before.value == after.value && before.rank == after.rank:
			emit(after, after.weight-before.weight)
		default:
			emit(before, -before.weight)
			emit(after, after.weight)
		}
		if order <= 0 {
			old = old[1:]
		}
		if order >= 0 {
			next = next[1:]
		}
	}
	for _, entry := range old {
		emit(entry, -entry.weight)
	}
	for _, entry := range next {
		emit(entry, entry.weight)
	}
	return out
}

// boundary counts copies and dense groups preceding the first changed
// order key. A peer group split across two subtrees counts only once.
func (node *TopNNode) boundary(tree *orderTree, value row.Row) (before, groups int64) {
	var previous *orderTree
	for tree != nil {
		if node.order(tree.Row, value) >= 0 || (node.peers != nil && node.peers(tree.Row, value)) {
			tree = tree.left
			continue
		}
		before += tree.left.copies() + tree.Weight
		if node.dense {
			first := tree
			groups++
			if left := tree.left; left != nil {
				first = left.first
				groups += left.groups
				if node.peers(left.last.Row, tree.Row) {
					groups--
				}
			}
			if previous != nil && node.peers(previous.Row, first.Row) {
				groups--
			}
			previous = tree
		}
		tree = tree.right
	}
	if !node.dense {
		groups = before
	}
	return before, groups
}

// suffix visits only affected ranks up to the cutoff, expanding copies
// for row_number and keeping whole runs for rank and dense_rank.
func (node *TopNNode) suffix(tree *orderTree, before, rank int64) ([]rankedRow, int64) {
	var out []rankedRow
	limit := int64(node.limit)
	if rank >= limit {
		return nil, before
	}
	var cursor orderCursor
	cursor.seek(tree, before)
	for cursor.current != nil {
		entry := cursor.current
		if node.peers == nil {
			for range min(entry.Weight, limit-before) {
				before++
				out = append(out, rankedRow{entry.Row, before, 1})
			}
			if before == limit {
				break
			}
		} else {
			if len(out) == 0 || !node.peers(out[len(out)-1].value, entry.Row) {
				if node.dense {
					rank++
				} else {
					rank = before + 1
				}
				if rank > limit {
					break
				}
			}
			out = append(out, rankedRow{entry.Row, rank, entry.Weight})
			before += entry.Weight
		}
		cursor.advance(cursor.remaining)
	}
	return out, before
}

// The changed peer group keeps its own rank. Find the first copy
// after it without enumerating all ties at the cutoff.
func (node *TopNNode) afterPeers(tree *orderTree, value row.Row) int64 {
	var after int64
	for tree != nil {
		if node.order(tree.Row, value) <= 0 || node.peers(tree.Row, value) {
			after += tree.left.copies() + tree.Weight
			tree = tree.right
		} else {
			tree = tree.left
		}
	}
	return after
}

func (node *TopNNode) update(tree *orderTree, delta zset.Batch[row.Row], out zset.Batch[row.Row]) (*orderTree, zset.Batch[row.Row]) {
	if len(delta) == 0 {
		return tree, out
	}
	before, rank := node.boundary(tree, delta[0].Row)
	if rank >= int64(node.limit) {
		if !node.onlyInserts {
			tree = node.merge(tree, delta)
		}
		return tree, out
	}
	nextBefore, nextRank := before, rank
	if node.peers != nil && node.peers(delta[0].Row, delta[len(delta)-1].Row) {
		// Only a change in the number of preceding copies (or distinct
		// groups for dense_rank) can renumber any later row.
		after := node.afterPeers(tree, delta[0].Row)
		nextBefore = after
		for _, change := range delta {
			nextBefore += change.Weight
			value := row.Concat(change.Row, node.width, row.Make(row.Int(rank+1)))
			out = append(out, zset.Change[row.Row]{Row: value, Weight: change.Weight})
		}
		if node.dense {
			if after > before {
				rank++
			}
			if nextBefore > before {
				nextRank++
			}
		} else {
			rank, nextRank = after, nextBefore
		}
		if rank == nextRank {
			return node.merge(tree, delta), out
		}
		before = after
	}
	old, _ := node.suffix(tree, before, rank)
	tree = node.merge(tree, delta)
	next, keep := node.suffix(tree, nextBefore, nextRank)
	out = node.changes(out, old, next)
	if node.onlyInserts {
		tree = node.trim(tree, keep)
	}
	return tree, out
}

func (node *TopNNode) Step(_ context.Context, inputs []any) (any, error) {
	batch, err := batchOf[row.Row](inputs[0])
	if err != nil {
		return nil, err
	}
	var bound int64
	if node.onlyInserts && node.peers == nil {
		bound = int64(node.limit)
	}
	groups, err := node.partitionChanges(batch, bound)
	if err != nil {
		return nil, err
	}
	var out zset.Batch[row.Row]
	for _, updates := range groups {
		tree := node.trees[updates.key]
		tree, out = node.update(tree, updates.delta, out)
		node.save(updates.key, tree)
	}
	node.expire()
	return out, nil
}

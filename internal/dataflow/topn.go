package dataflow

import (
	"context"
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// TopNNode uses DISTINCT's keyed bags, expiry and full and delta snapshots.
// The bag is sorted at every epoch boundary, including after restore. There
// is no representative or saved ranking.
type TopNNode struct {
	*DistinctNode[row.Row, row.Row]
	limit int
	width int
	peers func(row.Row, row.Row) bool
	dense bool
}

// NewTopN appends a one-based number after width columns. order must break
// all ties between different rows. limit must be positive.
func NewTopN(input NodeID, key func(row.Row) row.Row, order func(row.Row, row.Row) int, limit, width int) *TopNNode {
	groups := NewDistinct(input, key)
	groups.label = "top n"
	groups.order = order
	return &TopNNode{DistinctNode: groups, limit: limit, width: width}
}

// A better row retracts earlier ranks even when the input only inserts.
func (node *TopNNode) split([]splitInput) (splitMode, bool) { return splitWaits, false }

// WithTies gives peers the same rank. Dense ranks count distinct order
// keys. Ordinary ranks count all preceding copies, including duplicates.
func (node *TopNNode) WithTies(peers func(row.Row, row.Row) bool, dense bool) *TopNNode {
	node.peers, node.dense = peers, dense
	return node
}

type rankedRow struct {
	value        row.Row
	rank, weight int64
}

// prefix expands copies only for row_number. For rank and dense_rank
// each distinct row remains a single weighted entry, even at the cutoff.
func (node *TopNNode) prefix(rows []zset.Change[row.Row]) []rankedRow {
	var out []rankedRow
	var rank, preceding int64
	for _, change := range rows {
		if change.Weight <= 0 {
			continue
		}
		if node.peers == nil {
			for range min(change.Weight, int64(node.limit-len(out))) {
				out = append(out, rankedRow{change.Row, int64(len(out) + 1), 1})
			}
			if len(out) == node.limit {
				break
			}
			continue
		}
		if len(out) == 0 || !node.peers(out[len(out)-1].value, change.Row) {
			if node.dense {
				rank++
			} else {
				rank = preceding + 1
			}
			if rank > int64(node.limit) {
				break
			}
		}
		out = append(out, rankedRow{change.Row, rank, change.Weight})
		preceding += change.Weight
	}
	return out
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

// insert keeps even a large batch bounded. Once a copy falls out of the
// first N it can never return on an insert-only input.
func (node *TopNNode) insert(group *bag[row.Row], change zset.Change[row.Row]) {
	group.pos = nil // restore may have built an index that ordered inserts invalidate
	index, found := slices.BinarySearchFunc(group.rows, change.Row, func(entry zset.Change[row.Row], value row.Row) int { return node.order(entry.Row, value) })
	if index == node.limit {
		return
	}
	change.Weight = min(change.Weight, int64(node.limit))
	if found {
		group.rows[index].Weight += change.Weight
	} else {
		change.Row = change.Row.Clone()
		group.rows = slices.Insert(group.rows, index, change)
	}
	group.total += change.Weight
	for group.total > int64(node.limit) {
		last := len(group.rows) - 1
		remove := min(group.rows[last].Weight, group.total-int64(node.limit))
		group.rows[last].Weight -= remove
		group.total -= remove
		if group.rows[last].Weight == 0 {
			group.rows = slices.Delete(group.rows, last, last+1)
		}
	}
}

// Step reranks just the partitions touched by the batch. A retracting
// input needs every live candidate because deleting the winners can
// promote any remaining row.
func (node *TopNNode) Step(_ context.Context, inputs []any) (any, error) {
	batch, err := batchOf[row.Row](inputs[0])
	if err != nil {
		return nil, err
	}
	node.counts.begin()
	node.expiry.dropped = 0
	if node.dirty == nil {
		node.dirty = map[row.Row]struct{}{}
	}
	var groups []orderedChanges
	var previous map[row.Row][]rankedRow
	if node.onlyInserts && node.peers == nil {
		// Keep this path bounded by N even during a large first load.
		previous = map[row.Row][]rankedRow{}
		for _, change := range batch {
			if change.Weight == 0 {
				continue
			}
			if change.Weight < 0 {
				return nil, fmt.Errorf("top n: a row was removed from an input that only inserts")
			}
			key := node.key(change.Row)
			group := node.state[key]
			if group == nil {
				group = &distinctGroup[row.Row]{}
				node.state[key] = group
			}
			if _, seen := previous[key]; !seen {
				previous[key] = node.prefix(group.rows.rows)
				groups = append(groups, orderedChanges{key: key})
				node.dirty[key] = struct{}{}
			}
			node.insert(&group.rows, change)
		}
	} else {
		if node.onlyInserts {
			for _, change := range batch {
				if change.Weight < 0 {
					return nil, fmt.Errorf("top n: a row was removed from an input that only inserts")
				}
			}
		}
		groups = partitionChanges(batch, node.DistinctNode)
	}
	var out zset.Batch[row.Row]
	for _, updates := range groups {
		key := updates.key
		group := node.state[key]
		old := previous[key]
		if previous == nil {
			old = node.prefix(group.rows.rows)
			updates.merge(&group.rows, node.order)
		}
		next := node.prefix(group.rows.rows)
		out = node.changes(out, old, next)
		if node.onlyInserts && node.peers != nil && len(next) < len(group.rows.rows) {
			// A discarded order group can never move up on an insert-only input.
			for _, change := range group.rows.rows[len(next):] {
				group.rows.total -= change.Weight
			}
			group.rows.rows = slices.Clone(group.rows.rows[:len(next)])
		}
		if len(next) == 0 {
			delete(node.state, key)
			if len(old) > 0 {
				node.counts.dropped()
			}
		} else {
			node.counts.changed()
			node.touch(group)
		}
	}
	for _, key := range dropExpired(node.state, &node.expiry) {
		node.dirty[key] = struct{}{}
	}
	for _, key := range node.dropUntouched() {
		node.dirty[key] = struct{}{}
	}
	return out, nil
}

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
// is no representative or saved ranking. Each copy occupies its own rank.
type TopNNode struct {
	*DistinctNode[row.Row, row.Row]
	limit int
	width int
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

// prefix expands only the first limit copies, including duplicates.
func (node *TopNNode) prefix(rows []zset.Change[row.Row]) []row.Row {
	var out []row.Row
	for _, change := range rows {
		for range min(change.Weight, int64(node.limit-len(out))) {
			out = append(out, change.Row)
		}
		if len(out) == node.limit {
			break
		}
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
	previous := map[row.Row][]row.Row{}
	var keys []row.Row
	for _, change := range batch {
		if change.Weight == 0 {
			continue
		}
		if node.onlyInserts && change.Weight < 0 {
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
			keys = append(keys, key)
			node.dirty[key] = struct{}{}
		}
		if node.onlyInserts {
			node.insert(&group.rows, change)
		} else {
			group.rows.add(change.Row, change.Weight)
		}
	}
	var out zset.Batch[row.Row]
	for _, key := range keys {
		group := node.state[key]
		old := previous[key]
		if !node.onlyInserts {
			slices.SortFunc(group.rows.rows, func(left, right zset.Change[row.Row]) int { return node.order(left.Row, right.Row) })
			group.rows.pos = nil // sorting invalidates the lookup index
		}
		next := node.prefix(group.rows.rows)
		for index := range max(len(old), len(next)) {
			if index < len(old) && index < len(next) && old[index] == next[index] {
				continue
			}
			rank := row.Make(row.Int(int64(index + 1)))
			if index < len(old) {
				out = append(out, zset.Change[row.Row]{Row: row.Concat(old[index], node.width, rank), Weight: -1})
			}
			if index < len(next) {
				out = append(out, zset.Change[row.Row]{Row: row.Concat(next[index], node.width, rank), Weight: 1})
			}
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

package dataflow

import (
	"fmt"
	"io"
	"reflect"
	"slices"
	"unsafe"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// DISTINCT owns key lifetime, change accounting and the checkpoint
// codec. Between checkpoints the runs live only in the order trees.
type orderedNode struct {
	*DistinctNode[row.Row, row.Row]
	trees      map[row.Row]*orderTree
	densePeers *denseGroups
}

func newOrdered(input NodeID, key func(row.Row) row.Row, order func(row.Row, row.Row) int, label string) *orderedNode {
	groups := NewDistinct(input, key)
	groups.label, groups.order = label, order
	return &orderedNode{DistinctNode: groups, trees: make(map[row.Row]*orderTree)}
}

// Sample one run per sampled partition. A generic pointer walk would
// follow the cached first and last pointers back into the same subtree.
func (node *orderedNode) stateMemory() int64 {
	total := node.DistinctNode.stateMemory() + mapSlots(len(node.trees), int64(unsafe.Sizeof(row.Row{})+unsafe.Sizeof((*orderTree)(nil))))
	var used, looked int64
	for _, tree := range node.trees {
		used += tree.storage + int64(tree.size)*referredBytes(reflect.ValueOf(tree.first.Row), 0)
		if looked++; looked == memorySample {
			break
		}
	}
	return total + int64(len(node.trees))*used/max(1, looked)
}

type orderedChanges struct {
	key   row.Row
	delta zset.Batch[row.Row]
	best  *orderTree
	count int
}

// Partition in first-touch order. Combine identical rows before checking
// for removals so the order of changes inside an epoch does not matter.
func (node *orderedNode) partitionChanges(batch zset.Batch[row.Row], bound int64) ([]orderedChanges, error) {
	node.counts.begin()
	node.expiry.dropped = 0
	if node.dirty == nil {
		node.dirty = map[row.Row]struct{}{}
	}
	positions := map[row.Row]int{}
	var groups []orderedChanges
	// Count first so each partition needs just one allocation. Keep the
	// destination indexes to avoid evaluating partition expressions twice.
	var destinations []int
	if bound == 0 {
		destinations = make([]int, len(batch))
	}
	for position, change := range batch {
		if change.Weight == 0 {
			continue
		}
		if node.onlyInserts && change.Weight < 0 {
			return nil, fmt.Errorf("%s: a row was removed from an input that only inserts", node.label)
		}
		key := node.key(change.Row)
		index, seen := positions[key]
		if !seen {
			index = len(groups)
			positions[key] = index
			groups = append(groups, orderedChanges{key: key})
		}
		group := &groups[index]
		if bound == 0 {
			group.count++
			destinations[position] = index
			continue
		}
		// Keep the incoming row_number candidates bounded even during a large load.
		if group.best.copies() == bound && node.order(change.Row, group.best.last.Row) >= 0 {
			continue
		}
		change.Row = change.Row.Clone()
		change.Weight = min(bound, change.Weight)
		group.best = node.trim(group.best.adjust(change, node.order, nil), bound)
	}
	for position, index := range destinations {
		change := batch[position]
		if change.Weight == 0 {
			continue
		}
		group := &groups[index]
		if group.delta == nil {
			group.delta = make(zset.Batch[row.Row], 0, group.count)
		}
		group.delta = append(group.delta, change)
	}
	for index := range groups {
		group := &groups[index]
		if bound > 0 {
			var cursor orderCursor
			for cursor.seek(group.best, 0); cursor.current != nil; cursor.advance(cursor.remaining) {
				group.delta = append(group.delta, *cursor.current)
			}
			continue
		}
		delta := group.delta
		slices.SortFunc(delta, func(left, right zset.Change[row.Row]) int { return node.order(left.Row, right.Row) })
		used := 0
		for _, change := range delta {
			if used > 0 && delta[used-1].Row == change.Row {
				delta[used-1].Weight += change.Weight
			} else {
				delta[used] = change
				used++
			}
		}
		clear(delta[used:])
		group.delta = slices.DeleteFunc(delta[:used], func(change zset.Change[row.Row]) bool { return change.Weight == 0 })
		tree := node.trees[group.key]
		for _, change := range group.delta {
			if change.Weight < 0 {
				_, weight := tree.locate(change.Row, node.order)
				if weight+change.Weight < 0 {
					return nil, fmt.Errorf("%s: removed a row that is not present", node.label)
				}
			}
		}
	}
	return groups, nil
}

func (node *orderedNode) merge(tree *orderTree, delta zset.Batch[row.Row]) *orderTree {
	if tree == nil {
		return buildOrder(delta, node.densePeers)
	}
	if len(delta) > 0 && node.order(tree.last.Row, delta[0].Row) < 0 {
		return tree.appendRuns(delta, node.densePeers)
	}
	for _, change := range delta {
		tree = tree.adjust(change, node.order, node.densePeers)
	}
	return tree
}

func (node *orderedNode) save(key row.Row, tree *orderTree) {
	node.dirty[key] = struct{}{}
	group := node.state[key]
	if tree == nil {
		if group != nil {
			delete(node.state, key)
			delete(node.trees, key)
			node.counts.dropped()
		}
		return
	}
	if group == nil {
		group = &distinctGroup[row.Row]{}
		node.state[key] = group
	}
	node.trees[key] = tree
	node.counts.changed()
	node.touch(group)
}

func (node *orderedNode) expire() {
	for _, key := range dropExpired(node.state, &node.expiry) {
		node.dirty[key] = struct{}{}
		delete(node.trees, key)
	}
	for _, key := range node.dropUntouched() {
		node.dirty[key] = struct{}{}
		if node.state[key] == nil {
			delete(node.trees, key)
		}
	}
}

// Save sorted runs, never tree shape. A delta still replaces a whole
// touched partition, including its last-touch time.
func (node *orderedNode) snapshot(writer io.Writer, delta bool) error {
	var keys, removed []row.Row
	if delta {
		for key := range node.dirty {
			if node.state[key] == nil {
				removed = append(removed, key)
			} else {
				keys = append(keys, key)
			}
		}
	} else {
		for key := range node.state {
			keys = append(keys, key)
		}
	}
	defer func() {
		for _, key := range keys {
			node.state[key].rows.rows = nil
		}
	}()
	var cursor orderCursor
	for _, key := range keys {
		tree := node.trees[key]
		rows := make(zset.Batch[row.Row], 0, tree.size)
		for cursor.seek(tree, 0); cursor.current != nil; cursor.advance(cursor.remaining) {
			rows = append(rows, *cursor.current)
		}
		node.state[key].rows.rows = rows
	}
	return node.write(writer, keys, removed, delta)
}

func (node *orderedNode) Snapshot(writer io.Writer) error      { return node.snapshot(writer, false) }
func (node *orderedNode) snapshotDelta(writer io.Writer) error { return node.snapshot(writer, true) }

func (node *orderedNode) restore(reader io.Reader, full bool) error {
	changes, err := node.read(reader, full)
	if err != nil {
		return err
	}
	if full {
		clear(node.state)
		clear(node.trees)
		node.dirty = nil
	}
	for _, key := range changes.Del {
		delete(node.trees, key)
	}
	for index := range changes.Set {
		entry := &changes.Set[index]
		node.trees[entry.Key] = buildOrder(entry.Rows, node.densePeers)
		entry.Rows = nil
	}
	node.apply(changes)
	return nil
}

func (node *orderedNode) Restore(reader io.Reader) error      { return node.restore(reader, true) }
func (node *orderedNode) restoreDelta(reader io.Reader) error { return node.restore(reader, false) }

package dataflow

import (
	"slices"
	"unsafe"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// One sorted leaf is enough for a small partition. Above that size,
// AVL branches index blocks of runs. A late edit moves at most one
// block and updates the path to its root.
const orderBlock = 128

type orderTree struct {
	rows          zset.Batch[row.Row] // leaves only
	left, right   *orderTree          // branches only
	first, last   *zset.Change[row.Row]
	height, size  int
	total, groups int64
	storage       int64
}

// Counts at or beyond the cutoff are indistinguishable for dense_rank.
// When a group crosses a boundary, both halves include it.
type denseGroups struct {
	equal func(row.Row, row.Row) bool
	limit int64
}

func (peers *denseGroups) count(rows zset.Batch[row.Row]) int64 {
	if peers == nil || len(rows) == 0 {
		return 0
	}
	if peers.equal(rows[0].Row, rows[len(rows)-1].Row) {
		return 1
	}
	count := int64(1)
	for index := 1; index < len(rows) && count < peers.limit; index++ {
		if !peers.equal(rows[index-1].Row, rows[index].Row) {
			count++
		}
	}
	return count
}

func (tree *orderTree) copies() int64 {
	if tree == nil {
		return 0
	}
	return tree.total
}

func runWeight(rows zset.Batch[row.Row]) int64 {
	var total int64
	for _, change := range rows {
		total += change.Weight
	}
	return total
}

func (tree *orderTree) refresh(peers *denseGroups) {
	tree.storage = allocated(int64(unsafe.Sizeof(*tree)))
	if rows := tree.rows; rows != nil {
		tree.height, tree.size = 1, len(rows)
		tree.first, tree.last = &rows[0], &rows[len(rows)-1]
		tree.total, tree.groups = runWeight(rows), peers.count(rows)
		tree.storage += sliceBytes(rows)
		return
	}
	left, right := tree.left, tree.right
	tree.height = 1 + max(left.height, right.height)
	tree.first, tree.last = left.first, right.last
	tree.size = left.size + right.size
	tree.total = left.total + right.total
	tree.storage += left.storage + right.storage
	if peers != nil {
		tree.groups = left.groups + right.groups
		if peers.equal(left.last.Row, right.first.Row) {
			tree.groups--
		}
	}
}

// Reuse a small sorted batch. For larger loads each block gets its own
// backing array so one surviving row cannot pin a whole partition.
func buildOrder(rows zset.Batch[row.Row], peers *denseGroups) *orderTree {
	if len(rows) == 0 {
		return nil
	}
	return buildBlocks(rows, peers, len(rows) > orderBlock || cap(rows) > 2*len(rows))
}

func buildBlocks(rows zset.Batch[row.Row], peers *denseGroups, clone bool) *orderTree {
	tree := &orderTree{}
	if len(rows) <= orderBlock {
		if clone {
			rows = slices.Clone(rows)
		}
		tree.rows = rows
	} else {
		middle := len(rows) / 2
		tree.left = buildBlocks(rows[:middle], peers, true)
		tree.right = buildBlocks(rows[middle:], peers, true)
	}
	tree.refresh(peers)
	return tree
}

func (tree *orderTree) adjust(change zset.Change[row.Row], order func(row.Row, row.Row) int, peers *denseGroups) *orderTree {
	if tree == nil {
		return buildOrder(zset.Batch[row.Row]{change}, peers)
	}
	if tree.rows != nil {
		index, found := tree.search(change.Row, order)
		if found {
			tree.rows[index].Weight += change.Weight
			if tree.rows[index].Weight == 0 {
				tree.rows = slices.Delete(tree.rows, index, index+1)
				if len(tree.rows) == 0 {
					return nil
				}
			}
		} else {
			tree.rows = slices.Insert(tree.rows, index, change)
			if len(tree.rows) > orderBlock {
				return buildOrder(tree.rows, peers)
			}
		}
		tree.refresh(peers)
		return tree
	}
	if order(change.Row, tree.left.last.Row) <= 0 {
		tree.left = tree.left.adjust(change, order, peers)
		if tree.left == nil {
			return tree.right
		}
	} else {
		tree.right = tree.right.adjust(change, order, peers)
		if tree.right == nil {
			return tree.left
		}
	}
	return tree.balance(peers)
}

// Fill the last block before growing the tree for a small append.
// Appending at most one block can increase the height by at most one.
func (tree *orderTree) appendRuns(rows zset.Batch[row.Row], peers *denseGroups) *orderTree {
	if len(rows) <= orderBlock {
		if tree.right != nil {
			tree.right = tree.right.appendRuns(rows, peers)
			return tree.balance(peers)
		}
		if len(tree.rows)+len(rows) <= orderBlock {
			tree.rows = append(tree.rows, rows...)
			tree.refresh(peers)
			return tree
		}
	}
	return joinOrder(tree, buildOrder(rows, peers), peers)
}

// Join two disjoint trees by descending the taller one's inner spine.
func joinOrder(left, right *orderTree, peers *denseGroups) *orderTree {
	if left.height > right.height+1 {
		left.right = joinOrder(left.right, right, peers)
		return left.balance(peers)
	}
	if right.height > left.height+1 {
		right.left = joinOrder(left, right.left, peers)
		return right.balance(peers)
	}
	root := &orderTree{left: left, right: right}
	root.refresh(peers)
	return root
}

func (tree *orderTree) rotateLeft(peers *denseGroups) *orderTree {
	root := tree.right
	tree.right, root.left = root.left, tree
	tree.refresh(peers)
	root.refresh(peers)
	return root
}

func (tree *orderTree) rotateRight(peers *denseGroups) *orderTree {
	root := tree.left
	tree.left, root.right = root.right, tree
	tree.refresh(peers)
	root.refresh(peers)
	return root
}

func (tree *orderTree) balance(peers *denseGroups) *orderTree {
	switch tree.left.height - tree.right.height {
	case 2:
		if tree.left.left.height < tree.left.right.height {
			tree.left = tree.left.rotateLeft(peers)
		}
		return tree.rotateRight(peers)
	case -2:
		if tree.right.right.height < tree.right.left.height {
			tree.right = tree.right.rotateRight(peers)
		}
		return tree.rotateLeft(peers)
	}
	tree.refresh(peers)
	return tree
}

// locate counts copies strictly before value and copies of value itself.
func (tree *orderTree) locate(value row.Row, order func(row.Row, row.Row) int) (before, weight int64) {
	if tree == nil {
		return 0, 0
	}
	for tree.rows == nil {
		if order(value, tree.left.last.Row) <= 0 {
			tree = tree.left
		} else {
			before += tree.left.total
			tree = tree.right
		}
	}
	index, found := tree.search(value, order)
	if found {
		weight = tree.rows[index].Weight
	}
	return before + runWeight(tree.rows[:index]), weight
}

func (tree *orderTree) search(value row.Row, order func(row.Row, row.Row) int) (int, bool) {
	return slices.BinarySearchFunc(tree.rows, value, func(entry zset.Change[row.Row], target row.Row) int { return order(entry.Row, target) })
}

// A cursor visits runs within a leaf before descending the next
// pending subtree. Negative positions supply defaults until copy zero.
type orderCursor struct {
	path      []*orderTree
	rest      zset.Batch[row.Row]
	current   *zset.Change[row.Row]
	remaining int64
}

func (cursor *orderCursor) seek(tree *orderTree, position int64) {
	cursor.path = cursor.path[:0]
	cursor.rest = nil
	cursor.current = nil
	cursor.remaining = 0
	if position >= tree.copies() {
		return
	}
	if cap(cursor.path) < tree.height-1 {
		cursor.path = make([]*orderTree, 0, tree.height-1)
	}
	for tree.rows == nil {
		if position < tree.left.total {
			cursor.path = append(cursor.path, tree.right)
			tree = tree.left
		} else {
			position -= tree.left.total
			tree = tree.right
		}
	}
	cursor.rest = tree.rows
	if position < 0 {
		cursor.remaining = -position
		return
	}
	if tree.total == int64(tree.size) {
		cursor.rest = cursor.rest[position:]
		position = 0
	} else {
		for position >= cursor.rest[0].Weight {
			position -= cursor.rest[0].Weight
			cursor.rest = cursor.rest[1:]
		}
	}
	cursor.next()
	cursor.remaining -= position
}

func (cursor *orderCursor) advance(weight int64) {
	if cursor.remaining == 0 {
		return
	}
	cursor.remaining -= weight
	if cursor.remaining == 0 {
		cursor.next()
	}
}

func (cursor *orderCursor) next() {
	if len(cursor.rest) == 0 {
		if len(cursor.path) == 0 {
			cursor.current = nil
			return
		}
		last := len(cursor.path) - 1
		tree := cursor.path[last]
		cursor.path = cursor.path[:last]
		for tree.rows == nil {
			cursor.path = append(cursor.path, tree.right)
			tree = tree.left
		}
		cursor.rest = tree.rows
	}
	cursor.current = &cursor.rest[0]
	cursor.remaining = cursor.current.Weight
	cursor.rest = cursor.rest[1:]
}

// trim keeps the first keep copies, dropping whole subtrees at once.
func (node *orderedNode) trim(tree *orderTree, keep int64) *orderTree {
	if keep == 0 {
		return nil
	}
	if tree.copies() <= keep {
		return tree
	}
	if tree.rows != nil {
		for index, change := range tree.rows {
			if keep <= change.Weight {
				tree.rows[index].Weight = keep
				tree.rows = slices.Delete(tree.rows, index+1, len(tree.rows))
				tree.refresh(node.densePeers)
				return tree
			}
			keep -= change.Weight
		}
	}
	if keep <= tree.left.total {
		return node.trim(tree.left, keep)
	}
	return joinOrder(tree.left, node.trim(tree.right, keep-tree.left.total), node.densePeers)
}

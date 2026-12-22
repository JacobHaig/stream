package dataflow

import (
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// An AVL tree stores one run per distinct row. Subtree weights let a
// window seek directly to a copy, even inside a very large run.
type orderTree struct {
	zset.Change[row.Row]
	left, right *orderTree
	height      int
	size        int
	total       int64
	// Dense ranks need the number of peer groups in a subtree. A group
	// spanning a child boundary counts just once.
	first, last *orderTree
	groups      int64
}

type peerTest func(row.Row, row.Row) bool

func (tree *orderTree) depth() int {
	if tree == nil {
		return 0
	}
	return tree.height
}

func (tree *orderTree) copies() int64 {
	if tree == nil {
		return 0
	}
	return tree.total
}

func (tree *orderTree) refresh(peers peerTest) {
	tree.height = 1 + max(tree.left.depth(), tree.right.depth())
	tree.total = tree.Weight + tree.left.copies() + tree.right.copies()
	tree.size, tree.first, tree.last, tree.groups = 1, tree, tree, 1
	if left := tree.left; left != nil {
		tree.size += left.size
		tree.first = left.first
		tree.groups += left.groups
		if peers != nil && peers(left.last.Row, tree.Row) {
			tree.groups--
		}
	}
	if right := tree.right; right != nil {
		tree.size += right.size
		tree.last = right.last
		tree.groups += right.groups
		if peers != nil && peers(tree.Row, right.first.Row) {
			tree.groups--
		}
	}
}

func buildOrder(rows zset.Batch[row.Row], peers peerTest) *orderTree {
	if len(rows) == 0 {
		return nil
	}
	middle := len(rows) / 2
	tree := &orderTree{Change: rows[middle], left: buildOrder(rows[:middle], peers), right: buildOrder(rows[middle+1:], peers)}
	tree.refresh(peers)
	return tree
}

func (tree *orderTree) rotateLeft(peers peerTest) *orderTree {
	root := tree.right
	tree.right, root.left = root.left, tree
	tree.refresh(peers)
	root.refresh(peers)
	return root
}

func (tree *orderTree) rotateRight(peers peerTest) *orderTree {
	root := tree.left
	tree.left, root.right = root.right, tree
	tree.refresh(peers)
	root.refresh(peers)
	return root
}

func (tree *orderTree) adjust(change zset.Change[row.Row], order func(row.Row, row.Row) int, peers peerTest) *orderTree {
	if tree == nil {
		tree = &orderTree{Change: change}
	} else {
		switch result := order(change.Row, tree.Row); {
		case result < 0:
			tree.left = tree.left.adjust(change, order, peers)
		case result > 0:
			tree.right = tree.right.adjust(change, order, peers)
		default:
			tree.Weight += change.Weight
			if tree.Weight == 0 {
				if tree.left == nil {
					return tree.right
				}
				if tree.right == nil {
					return tree.left
				}
				tree.Change = tree.right.first.Change
				tree.right = tree.right.adjust(zset.Change[row.Row]{Row: tree.Row, Weight: -tree.Weight}, order, peers)
			}
		}
	}
	return tree.balance(peers)
}

// Join a sorted append in one descent of the taller tree. Only the
// spine facing the new runs can change height.
func joinOrder(left *orderTree, pivot zset.Change[row.Row], right *orderTree, peers peerTest) *orderTree {
	if left.depth() > right.depth()+1 {
		left.right = joinOrder(left.right, pivot, right, peers)
		return left.balance(peers)
	}
	if right.depth() > left.depth()+1 {
		right.left = joinOrder(left, pivot, right.left, peers)
		return right.balance(peers)
	}
	root := &orderTree{Change: pivot, left: left, right: right}
	root.refresh(peers)
	return root
}

func (tree *orderTree) balance(peers peerTest) *orderTree {
	switch tree.left.depth() - tree.right.depth() {
	case 2:
		if tree.left.left.depth() < tree.left.right.depth() {
			tree.left = tree.left.rotateLeft(peers)
		}
		return tree.rotateRight(peers)
	case -2:
		if tree.right.right.depth() < tree.right.left.depth() {
			tree.right = tree.right.rotateRight(peers)
		}
		return tree.rotateLeft(peers)
	}
	tree.refresh(peers)
	return tree
}

// locate counts copies strictly before value and copies of value itself.
func (tree *orderTree) locate(value row.Row, order func(row.Row, row.Row) int) (before, weight int64) {
	for tree != nil {
		switch result := order(value, tree.Row); {
		case result < 0:
			tree = tree.left
		case result > 0:
			before += tree.left.copies() + tree.Weight
			tree = tree.right
		default:
			return before + tree.left.copies(), tree.Weight
		}
	}
	return before, 0
}

// A cursor holds the path to the next runs, omitting ancestors already
// passed. Advancing across k runs after a seek takes O(height + k).
type orderCursor struct {
	path      []*orderTree
	current   *orderTree
	remaining int64
}

func (cursor *orderCursor) seek(tree *orderTree, position int64) {
	cursor.path = cursor.path[:0]
	cursor.current = nil
	cursor.remaining = 0
	if position >= tree.copies() {
		return
	}
	if cap(cursor.path) < tree.depth() {
		cursor.path = make([]*orderTree, 0, tree.depth())
	}
	if position < 0 {
		cursor.remaining = -position
		for ; tree != nil; tree = tree.left {
			cursor.path = append(cursor.path, tree)
		}
		return
	}
	for tree != nil {
		left := tree.left.copies()
		if position < left {
			cursor.path = append(cursor.path, tree)
			tree = tree.left
		} else if position < left+tree.Weight {
			cursor.current = tree
			cursor.remaining = left + tree.Weight - position
			return
		} else {
			position -= left + tree.Weight
			tree = tree.right
		}
	}
}

func (cursor *orderCursor) advance(weight int64) {
	if cursor.remaining == 0 {
		return
	}
	cursor.remaining -= weight
	if cursor.remaining > 0 {
		return
	}
	if cursor.current != nil {
		for tree := cursor.current.right; tree != nil; tree = tree.left {
			cursor.path = append(cursor.path, tree)
		}
	}
	if len(cursor.path) == 0 {
		cursor.current = nil
		return
	}
	last := len(cursor.path) - 1
	cursor.current = cursor.path[last]
	cursor.path = cursor.path[:last]
	cursor.remaining = cursor.current.Weight
}

// trim keeps the first keep copies. Dropping a whole subtree does not
// visit its rows, even when a large peer group falls out of the result.
func (node *orderedNode) trim(tree *orderTree, keep int64) *orderTree {
	if keep == 0 {
		return nil
	}
	if tree.copies() <= keep {
		return tree
	}
	left := tree.left.copies()
	if keep <= left {
		return node.trim(tree.left, keep)
	}
	pivot := tree.Change
	pivot.Weight = min(pivot.Weight, keep-left)
	right := node.trim(tree.right, keep-left-pivot.Weight)
	return joinOrder(tree.left, pivot, right, node.densePeers)
}

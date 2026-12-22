package dataflow

import (
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// orderedChanges collects changes in first-touch order. Sort only the
// incoming rows, then locate the unchanged prefix in the saved bag.
type orderedChanges struct {
	key   row.Row
	delta zset.Batch[row.Row]
	start int
}

func partitionChanges(batch zset.Batch[row.Row], node *DistinctNode[row.Row, row.Row]) []orderedChanges {
	positions := map[row.Row]int{}
	var groups []orderedChanges
	for _, change := range batch {
		if change.Weight == 0 {
			continue
		}
		key := node.key(change.Row)
		index, seen := positions[key]
		if !seen {
			index = len(groups)
			positions[key] = index
			groups = append(groups, orderedChanges{key: key})
			if node.state[key] == nil {
				node.state[key] = &distinctGroup[row.Row]{}
			}
			node.dirty[key] = struct{}{}
		}
		groups[index].delta = append(groups[index].delta, change)
	}
	for index := range groups {
		group := &groups[index]
		slices.SortFunc(group.delta, func(left, right zset.Change[row.Row]) int { return node.order(left.Row, right.Row) })
		rows := node.state[group.key].rows.rows
		group.start, _ = slices.BinarySearchFunc(rows, group.delta[0].Row, func(entry zset.Change[row.Row], value row.Row) int { return node.order(entry.Row, value) })
	}
	return groups
}

// merge combines equal rows by weight, dropping zeros. A first load can
// reuse the delta itself. An ordered append has an empty old suffix.
func (group orderedChanges) merge(target *bag[row.Row], order func(row.Row, row.Row) int) {
	target.pos = nil
	delta := group.delta
	used := 0
	for _, change := range delta {
		target.total += change.Weight
		if used > 0 && delta[used-1].Row == change.Row {
			delta[used-1].Weight += change.Weight
		} else {
			delta[used] = change
			used++
		}
	}
	clear(delta[used:])
	delta = slices.DeleteFunc(delta[:used], func(change zset.Change[row.Row]) bool { return change.Weight == 0 })
	if len(target.rows) == 0 {
		// A load with many copies of one row should keep the weight,
		// without retaining space for every input copy.
		if cap(delta) > 2*max(smallBag, len(delta)) {
			delta = slices.Clone(delta)
		}
		target.rows = delta
		return
	}
	if group.start == len(target.rows) {
		target.rows = append(target.rows, delta...)
		return
	}
	old := slices.Clone(target.rows[group.start:])
	out := target.rows[:group.start]
	for len(old) > 0 && len(delta) > 0 {
		before, change := old[0], delta[0]
		switch compare := order(before.Row, change.Row); {
		case compare < 0:
			out = append(out, before)
			old = old[1:]
		case compare > 0:
			out = append(out, change)
			delta = delta[1:]
		default:
			before.Weight += change.Weight
			if before.Weight != 0 {
				out = append(out, before)
			}
			old, delta = old[1:], delta[1:]
		}
	}
	out = append(out, old...)
	out = append(out, delta...)
	if len(out) < len(target.rows) {
		clear(target.rows[len(out):])
	}
	target.rows = out
}

package dataflow

import "github.com/uhstray-io/stream/row"

// The keys that operators split their state by.
//
// Partitioned execution (internal/partitionexec) runs several instances of
// one operator, each with the state of its own keys. For that, a row has to
// reach the instance that holds its key, so the caller has to know the key
// the operator itself will use: not one worked out again from the query,
// which could differ for a NULL, or for two columns of different kinds.

// rowKeyed is implemented by the nodes whose state, and whose output for a
// key, depend only on the input rows with that key.
type rowKeyed interface {
	// rowKeys returns the key function of each input, or nil when the keys
	// are not rows.
	rowKeys() []func(row.Row) row.Row
}

// RowKeys returns the functions with which a node finds the key of the rows
// of each of its inputs, in the order of Inputs. keyed is false for a node
// that has no such key, and then there are no functions.
//
// These are the node's own functions. They may keep scratch state, so they
// must not be called while the node steps, nor from two goroutines at once.
// They may also build their keys in memory that many keys share (row.Arena),
// where a key that is kept holds on to its neighbours. A caller that must
// avoid both asks a graph that never steps, and does not keep the keys.
//
// A join gives every row with a NULL in its key one key for the whole side,
// as a NULL matches nothing. So all of those rows have the same owner.
func RowKeys(node Node) (keys []func(row.Row) row.Row, keyed bool) {
	holder, ok := innerOf(node).(rowKeyed)
	if !ok {
		return nil, false
	}
	keys = holder.rowKeys()
	return keys, keys != nil
}

// rowKeyFuncs returns functions as key functions over rows, or nil when one
// of them is not.
func rowKeyFuncs(functions ...any) []func(row.Row) row.Row {
	keys := make([]func(row.Row) row.Row, len(functions))
	for index, function := range functions {
		key, ok := function.(func(row.Row) row.Row)
		if !ok {
			return nil
		}
		keys[index] = key
	}
	return keys
}

func (join *JoinNode[L, R, K, O]) rowKeys() []func(row.Row) row.Row {
	return rowKeyFuncs(join.lk, join.rk)
}

func (lookup *LookupJoinNode[L, R, K, O]) rowKeys() []func(row.Row) row.Row {
	return rowKeyFuncs(lookup.lk, lookup.rk)
}

func (semi *SemiJoinNode[T, U, K]) rowKeys() []func(row.Row) row.Row {
	return rowKeyFuncs(semi.lk, semi.rk)
}

func (group *GroupNode[T, K, A, R, O]) rowKeys() []func(row.Row) row.Row {
	return rowKeyFuncs(group.key)
}

func (distinct *DistinctNode[T, K]) rowKeys() []func(row.Row) row.Row {
	return rowKeyFuncs(distinct.key)
}

// rowKeys is the key of an AUTO CDC table, and nil for any other table.
func (table *TableNode[I, O]) rowKeys() []func(row.Row) row.Row {
	if keyed, ok := table.stage.(rowKeyed); ok {
		return keyed.rowKeys()
	}
	return nil
}

func (stage projectStage[I, M, O]) rowKeys() []func(row.Row) row.Row {
	if keyed, ok := stage.inner.(rowKeyed); ok {
		return keyed.rowKeys()
	}
	return nil
}

func (stage *scd1[T, K]) rowKeys() []func(row.Row) row.Row { return rowKeyFuncs(stage.key) }

func (stage *scd2[T, K, O]) rowKeys() []func(row.Row) row.Row { return rowKeyFuncs(stage.key) }

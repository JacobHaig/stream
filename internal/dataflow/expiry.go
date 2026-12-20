package dataflow

import "github.com/uhstray-io/stream/zset"

// Dropping state below a watermark.
//
// An operator whose state a watermark bounds is given a test (ExpireWith).
// At the end of each epoch it asks the test which entries no change can
// reach any more, and drops them without output: a closed group keeps the
// row it last gave, and a join row that nothing can match any more has
// already given its pairs. The dropped entries are saved in the next delta
// like any other change of the state, so a restart does not bring them
// back.

// expiry is the watermark test of a keyed node, and what it dropped in the
// last Step.
type expiry[K comparable] struct {
	// test returns the test of this epoch, or nil when there is nothing
	// new to drop (the watermark has not moved).
	test    func() func(K) bool
	dropped int64
}

// dropExpired deletes the entries of state whose key the test accepts, and
// returns their keys.
func dropExpired[K comparable, V any](state map[K]V, expire *expiry[K]) []K {
	if expire.test == nil {
		return nil
	}
	test := expire.test()
	if test == nil {
		return nil
	}
	var gone []K
	for key := range state {
		if test(key) {
			gone = append(gone, key)
		}
	}
	for _, key := range gone {
		delete(state, key)
	}
	expire.dropped += int64(len(gone))
	return gone
}

// ExpireWith gives the aggregate a watermark test over group keys. It
// returns the node.
func (group *GroupNode[T, K, A, R, O]) ExpireWith(test func() func(K) bool) *GroupNode[T, K, A, R, O] {
	group.expiry.test = test
	return group
}

// StateExpired implements StateExpirer: the groups the last Step closed.
func (group *GroupNode[T, K, A, R, O]) StateExpired() int64 { return group.expiry.dropped }

// ExpireWith gives the node a watermark test over its keys. It returns the
// node.
func (distinct *DistinctNode[T, K]) ExpireWith(test func() func(K) bool) *DistinctNode[T, K] {
	distinct.expiry.test = test
	return distinct
}

// StateExpired implements StateExpirer: the keys the last Step dropped.
func (distinct *DistinctNode[T, K]) StateExpired() int64 { return distinct.expiry.dropped }

// joinExpiry is the watermark test of a join: which rows of each side no
// row of the other side can match any more.
type joinExpiry[L, R any] struct {
	test    func() (left func(L) bool, right func(R) bool)
	dropped int64
}

// ExpireWith gives an inner join a watermark test over the rows of each
// side; either test may be nil. Rows are dropped only from a side whose
// index is in memory. It returns the node.
func (join *JoinNode[L, R, K, O]) ExpireWith(test func() (left func(L) bool, right func(R) bool)) *JoinNode[L, R, K, O] {
	join.expiry.test = test
	return join
}

// StateExpired implements StateExpirer: the rows the last Step dropped
// from either side.
func (join *JoinNode[L, R, K, O]) StateExpired() int64 { return join.expiry.dropped }

// dropExpired takes the rows the tests accept out of both indexes. Taking
// a row out is integrating its retraction, recorded in the log, so a delta
// snapshot replays it; it is not counted as a change of the state.
func (join *JoinNode[L, R, K, O]) dropExpired() {
	if join.expiry.test == nil || join.mode != InnerJoin {
		return
	}
	leftTest, rightTest := join.expiry.test()
	if mapped, ok := join.left.(index[K, L]); ok && leftTest != nil {
		keys, changes := expiredRows(mapped, leftTest)
		join.log.addLeftKeyed(join.left, nil, join.copyKey, keys, changes)
		join.expiry.dropped += int64(len(changes))
	}
	if mapped, ok := join.right.(index[K, R]); ok && rightTest != nil {
		keys, changes := expiredRows(mapped, rightTest)
		join.log.addRightKeyed(join.right, nil, join.copyKey, keys, changes)
		join.expiry.dropped += int64(len(changes))
	}
}

// expiredRows returns the retractions of the rows of ix that test accepts,
// with their keys.
func expiredRows[K, T comparable](mapped index[K, T], test func(T) bool) ([]K, zset.Batch[T]) {
	var keys []K
	var changes zset.Batch[T]
	for key, rows := range mapped {
		for _, change := range rows.rows {
			if change.Weight != 0 && test(change.Row) {
				keys = append(keys, key)
				changes = append(changes, zset.Change[T]{Row: change.Row, Weight: -change.Weight})
			}
		}
	}
	return keys, changes
}

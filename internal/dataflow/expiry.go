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
	epochs  int // since the state went on disk, for sweepDue
}

// ExpireWith gives the join a watermark test over the rows of each side;
// either test may be nil. A row of an inner join is dropped as soon as its
// test accepts it. An outer join keeps a row of a side whose rows are not
// emitted unmatched while a row it matches on the other side stays: see
// dropExpired. It returns the node.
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
//
// An outer join works out again whether a row is matched from the rows of
// the other side that the state holds, when a change touches its key. So a
// row that some kept row of the other side matches must stay, while that
// kept row's matched status is emitted: the right rows of a left join, and
// the rows of both sides of a full join. Such a row goes in a later epoch,
// with the last row it matches. The rows of both sides are chosen before
// either side drops any.
func (join *JoinNode[L, R, K, O]) dropExpired() {
	if join.expiry.test == nil || !join.sweepDue() {
		return
	}
	leftTest, rightTest := join.expiry.test()
	if leftTest == nil && rightTest == nil {
		return
	}
	var leftKeys, rightKeys []K
	var leftRows zset.Batch[L]
	var rightRows zset.Batch[R]
	if leftTest != nil {
		leftKeys, leftRows = expiredRows(join.left, leftTest)
	}
	if rightTest != nil {
		rightKeys, rightRows = expiredRows(join.right, rightTest)
	}
	if join.mode == FullJoin {
		leftKeys, leftRows = withoutKeptPartners(leftKeys, leftRows, join.right, rightTest, join.match)
	}
	if join.mode != InnerJoin {
		swapped := func(right R, left L) bool { return join.match(left, right) }
		if join.match == nil {
			swapped = nil
		}
		rightKeys, rightRows = withoutKeptPartners(rightKeys, rightRows, join.left, leftTest, swapped)
	}
	join.log.addLeftKeyed(join.left, nil, join.copyKey, leftKeys, retractions(leftRows))
	join.log.addRightKeyed(join.right, nil, join.copyKey, rightKeys, retractions(rightRows))
	join.expiry.dropped += int64(len(leftRows) + len(rightRows))
}

// expiredRows returns the rows of an index that test accepts, with their
// keys. A row's weight is as the index holds it.
func expiredRows[K, T comparable](rows keyIndex[K, T], test func(T) bool) ([]K, zset.Batch[T]) {
	return rows.matching(test)
}

// diskSweepEvery is how many epochs a join whose state is on disk lets
// pass between two looks for rows to drop. A look reads every run of the
// join's spines, so it is not done every epoch; when it is done does not
// change any output, as dropping a row never does.
const diskSweepEvery = 16

// sweepDue reports whether the join looks for rows to drop this epoch.
func (join *JoinNode[L, R, K, O]) sweepDue() bool {
	_, leftOnDisk := join.left.(*spineIndex[K, L])
	_, rightOnDisk := join.right.(*spineIndex[K, R])
	if !leftOnDisk && !rightOnDisk {
		return true
	}
	join.expiry.epochs++
	return join.expiry.epochs%diskSweepEvery == 0
}

// withoutKeptPartners returns the rows of one side, with their keys, less
// those that match a row of the other side that stays: one the other
// side's test (which may be nil) does not accept. match (nil: equal keys
// are enough) says whether a row matches a row of the other side.
func withoutKeptPartners[K, T, U comparable](keys []K, rows zset.Batch[T], other keyIndex[K, U], otherTest func(U) bool, match func(T, U) bool) ([]K, zset.Batch[T]) {
	keptKeys, keptRows := keys[:0:0], rows[:0:0]
	for index, change := range rows {
		partnerStays := false
		for _, partner := range other.rows(keys[index]) {
			if partner.Weight == 0 || match != nil && !match(change.Row, partner.Row) {
				continue
			}
			if otherTest == nil || !otherTest(partner.Row) {
				partnerStays = true
				break
			}
		}
		if !partnerStays {
			keptKeys, keptRows = append(keptKeys, keys[index]), append(keptRows, change)
		}
	}
	return keptKeys, keptRows
}

// retractions returns the changes that take rows out.
func retractions[T any](rows zset.Batch[T]) zset.Batch[T] {
	out := make(zset.Batch[T], len(rows))
	for index, change := range rows {
		out[index] = zset.Change[T]{Row: change.Row, Weight: -change.Weight}
	}
	return out
}

// ExpireWith gives a semi or anti join a watermark test over the rows of
// each side; either test may be nil. The join must keep the right rows
// (WithMatch). A left row is dropped as soon as its test accepts it: no
// later right row can change whether it passes. A right row is kept while
// a left row it matches stays. It returns the node.
func (semiJoin *SemiJoinNode[T, U, K]) ExpireWith(test func() (left func(T) bool, right func(U) bool)) *SemiJoinNode[T, U, K] {
	semiJoin.expiry.test = test
	return semiJoin
}

// StateExpired implements StateExpirer: the rows the last Step dropped
// from either side.
func (semiJoin *SemiJoinNode[T, U, K]) StateExpired() int64 { return semiJoin.expiry.dropped }

// dropExpired takes the rows the tests accept out of both sides. See
// JoinNode.dropExpired.
func (semiJoin *SemiJoinNode[T, U, K]) dropExpired() {
	semiJoin.expiry.dropped = 0
	if semiJoin.expiry.test == nil || semiJoin.match == nil {
		return
	}
	leftTest, rightTest := semiJoin.expiry.test()
	if leftTest == nil && rightTest == nil {
		return
	}
	var leftKeys, rightKeys []K
	var leftRows zset.Batch[T]
	var rightRows zset.Batch[U]
	if leftTest != nil {
		leftKeys, leftRows = expiredRows[K, T](semiJoin.left, leftTest)
	}
	if rightTest != nil {
		rightKeys, rightRows = expiredRows[K, U](semiJoin.rightRows, rightTest)
		swapped := func(right U, left T) bool { return semiJoin.match(left, right) }
		rightKeys, rightRows = withoutKeptPartners[K, U, T](rightKeys, rightRows, semiJoin.left, leftTest, swapped)
	}
	addBatchKeyed(semiJoin.left, nil, semiJoin.copyKey, leftKeys, retractions(leftRows))
	addBatchKeyed(semiJoin.rightRows, nil, semiJoin.copyKey, rightKeys, retractions(rightRows))
	semiJoin.expiry.dropped += int64(len(leftRows) + len(rightRows))
}

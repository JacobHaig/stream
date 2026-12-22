package dataflow

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/uhstray-io/stream/zset"
)

// JoinMode selects inner, left outer or full outer join.
type JoinMode int

// The join modes.
const (
	InnerJoin JoinMode = iota
	LeftJoin
	FullJoin
)

// JoinNode is an incremental equi-join. It keeps both inputs integrated and
// indexed by key, and computes
//
//	Δ(A⋈B) = ΔA⋈B + A⋈ΔB + ΔA⋈ΔB
//
// where A and B are the inputs before this epoch. For outer joins it also
// tracks, per key, whether the other side has rows: a key that gains its
// first match retracts the unmatched rows it emitted before, and a key that
// loses its last match emits them again.
type JoinNode[L, R, K, O comparable] struct {
	nodeBase
	keySharing[K]
	mode      JoinMode
	lk        func(L) K
	rk        func(R) K
	pair      func(L, R) O
	leftOnly  func(L) O
	rightOnly func(R) O
	left      keyIndex[K, L]
	right     keyIndex[K, R]
	match     func(L, R) bool               // residual predicate; nil means none
	log       joinLog[K, L, R]              // changes integrated since the last snapshot
	forks     *forks[JoinFuncs[L, R, K, O]] // nil: probes run on one goroutine
	counts    stateCount                    // what the last Step did to the two indexes
	expiry    joinExpiry[L, R]
}

// JoinFuncs are the row functions of a join: the keys, and the output rows
// of a matching pair and of unmatched rows.
type JoinFuncs[L, R, K, O any] struct {
	LeftKey   func(L) K
	RightKey  func(R) K
	Pair      func(L, R) O
	LeftOnly  func(L) O
	RightOnly func(R) O
}

// Parallel lets the join probe a large batch against the other side's index
// in parts that run at the same time (the index is only read). fork returns
// a new copy of the join's functions, for one part; copies must give the
// same results as the functions given to NewJoin. The state is updated on
// one goroutine as before, and the output is the same as without Parallel.
// It does not apply with a residual predicate (WithMatch).
func (n *JoinNode[L, R, K, O]) Parallel(fork func() JoinFuncs[L, R, K, O]) *JoinNode[L, R, K, O] {
	n.forks = &forks[JoinFuncs[L, R, K, O]]{fork: fork}
	return n
}

// funcs returns the functions of parts parts of a probe; part 0 uses the
// node's own.
func (n *JoinNode[L, R, K, O]) funcs(parts int) []JoinFuncs[L, R, K, O] {
	own := JoinFuncs[L, R, K, O]{LeftKey: n.lk, RightKey: n.rk, Pair: n.pair, LeftOnly: n.leftOnly, RightOnly: n.rightOnly}
	if parts <= 1 {
		return []JoinFuncs[L, R, K, O]{own}
	}
	return n.forks.get(own, parts)
}

// probeParts returns into how many parts to split a probe of rows rows.
func (n *JoinNode[L, R, K, O]) probeParts(rows int) int {
	if n.forks == nil {
		return 1
	}
	return chunks(rows)
}

// probe runs body over the rows of a batch of size rows, in parts: body
// emits the output of rows [lo, hi) with the part's functions into its own
// batch. The parts' batches are appended to out in order, so out is what
// one pass over all rows would give.
func (n *JoinNode[L, R, K, O]) probe(rows int, out zset.Batch[O], body func(f JoinFuncs[L, R, K, O], lo, hi int, emit func(O, int64))) zset.Batch[O] {
	parts := n.probeParts(rows)
	fs := n.funcs(parts)
	if parts <= 1 {
		body(fs[0], 0, rows, func(o O, w int64) {
			if w != 0 {
				out = append(out, zset.Change[O]{Row: o, Weight: w})
			}
		})
		return out
	}
	outs := make([]zset.Batch[O], parts)
	forChunks(rows, parts, func(part, lo, hi int) {
		var mine zset.Batch[O]
		body(fs[part], lo, hi, func(o O, w int64) {
			if w != 0 {
				mine = append(mine, zset.Change[O]{Row: o, Weight: w})
			}
		})
		outs[part] = mine
	})
	total := len(out)
	for _, o := range outs {
		total += len(o)
	}
	out = append(make(zset.Batch[O], 0, total), out...)
	for _, o := range outs {
		out = append(out, o...)
	}
	return out
}

// joinLog records the batches a join integrated since its state was last
// saved: replaying them over that state rebuilds the current one, bags in
// the same order. lkeys and rkeys hold the key of every change of left and
// right, in order, so that a delta can be saved with its keys. They are
// every key of the batches, so keys that share memory are kept as they are.
//
// A join whose indexes are on disk saves no delta, so nothing would ever
// read its log or empty it. It is unkept: the changes are integrated and
// let go of.
type joinLog[K, L, R comparable] struct {
	left   []zset.Batch[L]
	right  []zset.Batch[R]
	lkeys  []K
	rkeys  []K
	unkept bool
}

// clear forgets the recorded changes.
func (lg *joinLog[K, L, R]) clear() { *lg = joinLog[K, L, R]{unkept: lg.unkept} }

// addLeft integrates a left delta into ix and records it. What it did to
// ix is counted in cnt.
func (lg *joinLog[K, L, R]) addLeft(ix keyIndex[K, L], cnt *stateCount, copyKey func(K) K, key func(L) K, d zset.Batch[L]) {
	if len(d) == 0 {
		return
	}
	start := len(lg.lkeys)
	for _, c := range d {
		lg.lkeys = append(lg.lkeys, key(c.Row))
	}
	ix.apply(cnt, copyKey, lg.lkeys[start:], d)
	lg.left = append(lg.left, d)
	if lg.unkept {
		lg.clear()
	}
}

// addLeftKeyed is addLeft with the keys of d's rows already computed. A
// long batch is applied on several cores, with the same result. The log
// may keep keys: the caller must not change them after.
func (lg *joinLog[K, L, R]) addLeftKeyed(ix keyIndex[K, L], cnt *stateCount, copyKey func(K) K, keys []K, d zset.Batch[L]) {
	if len(d) == 0 {
		return
	}
	ix.apply(cnt, copyKey, keys, d)
	if lg.unkept {
		return
	}
	lg.lkeys = appendKeys(lg.lkeys, keys)
	lg.left = append(lg.left, d)
}

// addRightKeyed is addRight with the keys of d's rows already computed. A
// long batch is applied on several cores, with the same result. The log
// may keep keys: the caller must not change them after.
func (lg *joinLog[K, L, R]) addRightKeyed(ix keyIndex[K, R], cnt *stateCount, copyKey func(K) K, keys []K, d zset.Batch[R]) {
	if len(d) == 0 {
		return
	}
	ix.apply(cnt, copyKey, keys, d)
	if lg.unkept {
		return
	}
	lg.rkeys = appendKeys(lg.rkeys, keys)
	lg.right = append(lg.right, d)
}

// appendKeys adds the keys of a batch to a log's keys. A log with none yet
// (the first step since the state was saved, which is most often the only
// one) takes the batch's keys as they are instead of copying them: the
// caller does not use them again. Their capacity is cut to their length,
// so a later append copies them instead of writing past them.
func appendKeys[K any](logged, keys []K) []K {
	if len(logged) == 0 {
		return keys[:len(keys):len(keys)]
	}
	return append(logged, keys...)
}

// addRight integrates a right delta into ix and records it. What it did to
// ix is counted in cnt.
func (lg *joinLog[K, L, R]) addRight(ix keyIndex[K, R], cnt *stateCount, copyKey func(K) K, key func(R) K, d zset.Batch[R]) {
	if len(d) == 0 {
		return
	}
	start := len(lg.rkeys)
	for _, c := range d {
		lg.rkeys = append(lg.rkeys, key(c.Row))
	}
	ix.apply(cnt, copyKey, lg.rkeys[start:], d)
	lg.right = append(lg.right, d)
	if lg.unkept {
		lg.clear()
	}
}

// WithMatch sets a residual predicate: a left and a right row with equal
// keys only join when match returns true. For outer joins, a row is
// unmatched when no row of the other side with its key passes match; that
// status is recomputed for every key a batch touches, at a cost of
// |left rows of the key| x |right rows of the key|. It returns n.
func (n *JoinNode[L, R, K, O]) WithMatch(match func(L, R) bool) *JoinNode[L, R, K, O] {
	n.match = match
	return n
}

// NewJoin returns a join node. pair builds the output row for a matching
// pair. leftOnly (LeftJoin and FullJoin) builds the row for a left row that
// has no match; rightOnly (FullJoin) does the same for a right row. Unused
// builders may be nil.
func NewJoin[L, R, K, O comparable](
	mode JoinMode, left, right NodeID,
	lk func(L) K, rk func(R) K,
	pair func(L, R) O, leftOnly func(L) O, rightOnly func(R) O,
) *JoinNode[L, R, K, O] {
	label := [...]string{InnerJoin: "join", LeftJoin: "left_join", FullJoin: "full_join"}[mode]
	return &JoinNode[L, R, K, O]{
		nodeBase: newBase(label, left, right),
		mode:     mode, lk: lk, rk: rk,
		pair: pair, leftOnly: leftOnly, rightOnly: rightOnly,
		left: index[K, L]{}, right: index[K, R]{},
	}
}

// Stateful implements Node.
func (n *JoinNode[L, R, K, O]) Stateful() bool { return true }

// StateSize implements StateSizer: the keys held on both sides.
func (n *JoinNode[L, R, K, O]) StateSize() int { return n.left.keyCount() + n.right.keyCount() }

// StateChanges implements StateChanger: the keys of either side whose rows
// the last Step changed, and the keys it dropped. A key written several
// times in one Step counts once.
func (join *JoinNode[L, R, K, O]) StateChanges() (updated, removed int64) {
	return join.counts.changes()
}

// matchFlip records, for one key, whether each side had rows before the
// epoch and has rows after it.
type matchFlip struct{ lOld, lNew, rOld, rNew bool }

// Step implements Node.
func (n *JoinNode[L, R, K, O]) Step(_ context.Context, inputs []any) (any, error) {
	n.counts.begin()
	dl, err := batchOf[L](inputs[0])
	if err != nil {
		return nil, err
	}
	dr, err := batchOf[R](inputs[1])
	if err != nil {
		return nil, err
	}
	n.expiry.dropped = 0
	if n.match != nil {
		out := n.stepResidual(dl, dr)
		n.dropExpired()
		return out, nil
	}
	var out zset.Batch[O]
	emit := func(o O, w int64) {
		if w != 0 {
			out = append(out, zset.Change[O]{Row: o, Weight: w})
		}
	}
	outer := n.mode != InnerJoin
	full := n.mode == FullJoin

	// The keys of both sides, computed once: the probes keep them for the
	// index updates, and an outer join needs them before the probes, to
	// work out which keys gain or lose a match.
	lkeys := make([]K, len(dl))
	rkeys := make([]K, len(dr))
	var keys keyOrder[K]
	var flips map[K]matchFlip
	if outer {
		flips = n.flips(dl, dr, lkeys, rkeys, &keys)
		// Retract unmatched rows that gain a match, using the old state.
		for _, k := range keys.keys {
			f := flips[k]
			if !f.rOld && f.rNew {
				for _, l := range n.left.rows(k) {
					emit(n.leftOnly(l.Row), -l.Weight)
				}
			}
			if full && !f.lOld && f.lNew {
				for _, r := range n.right.rows(k) {
					emit(n.rightOnly(r.Row), -r.Weight)
				}
			}
		}
	}

	// ΔA⋈B, then integrate ΔA, then (A+ΔA)⋈ΔB = A⋈ΔB + ΔA⋈ΔB. The probes
	// only read the indexes; they may run in parts (see Parallel). The
	// keys they compute are kept for the index updates.
	out = n.probe(len(dl), out, func(f JoinFuncs[L, R, K, O], lo, hi int, emit func(O, int64)) {
		for i, c := range dl[lo:hi] {
			k := lkeys[lo+i]
			if !outer {
				k = f.LeftKey(c.Row)
				lkeys[lo+i] = k
			}
			for _, r := range n.right.rows(k) {
				emit(f.Pair(c.Row, r.Row), c.Weight*r.Weight)
			}
			if outer {
				if fl := flips[k]; !fl.rOld && !fl.rNew {
					emit(f.LeftOnly(c.Row), c.Weight)
				}
			}
		}
	})
	n.log.addLeftKeyed(n.left, &n.counts, n.copyKey, lkeys, dl)
	out = n.probe(len(dr), out, func(f JoinFuncs[L, R, K, O], lo, hi int, emit func(O, int64)) {
		for i, c := range dr[lo:hi] {
			k := rkeys[lo+i]
			if !outer {
				k = f.RightKey(c.Row)
				rkeys[lo+i] = k
			}
			for _, l := range n.left.rows(k) {
				emit(f.Pair(l.Row, c.Row), l.Weight*c.Weight)
			}
			if full {
				if fl := flips[k]; !fl.lOld && !fl.lNew {
					emit(f.RightOnly(c.Row), c.Weight)
				}
			}
		}
	})
	n.log.addRightKeyed(n.right, &n.counts, n.copyKey, rkeys, dr)

	if outer {
		// Emit rows that lost their last match, using the new state.
		for _, k := range keys.keys {
			f := flips[k]
			if f.rOld && !f.rNew {
				for _, l := range n.left.rows(k) {
					emit(n.leftOnly(l.Row), l.Weight)
				}
			}
			if full && f.lOld && !f.lNew {
				for _, r := range n.right.rows(k) {
					emit(n.rightOnly(r.Row), r.Weight)
				}
			}
		}
	}
	n.dropExpired()
	return out, nil
}

// stepResidual is Step with a residual predicate.
func (n *JoinNode[L, R, K, O]) stepResidual(dl zset.Batch[L], dr zset.Batch[R]) zset.Batch[O] {
	var out zset.Batch[O]
	emit := func(o O, w int64) {
		if w != 0 {
			out = append(out, zset.Change[O]{Row: o, Weight: w})
		}
	}
	outer := n.mode != InnerJoin
	var keys keyOrder[K]
	if outer {
		for _, c := range dl {
			keys.add(n.lk(c.Row))
		}
		for _, c := range dr {
			keys.add(n.rk(c.Row))
		}
		for _, k := range keys.keys {
			n.unmatched(k, -1, emit)
		}
	}
	for _, c := range dl {
		for _, r := range n.right.rows(n.lk(c.Row)) {
			if n.match(c.Row, r.Row) {
				emit(n.pair(c.Row, r.Row), c.Weight*r.Weight)
			}
		}
	}
	n.log.addLeft(n.left, &n.counts, n.copyKey, n.lk, dl)
	for _, c := range dr {
		for _, l := range n.left.rows(n.rk(c.Row)) {
			if n.match(l.Row, c.Row) {
				emit(n.pair(l.Row, c.Row), l.Weight*c.Weight)
			}
		}
	}
	n.log.addRight(n.right, &n.counts, n.copyKey, n.rk, dr)
	if outer {
		for _, k := range keys.keys {
			n.unmatched(k, 1, emit)
		}
	}
	return out
}

// unmatched emits, with weights times sign, the rows of key k that have no
// match on the other side (left rows; right rows too for a full join).
func (n *JoinNode[L, R, K, O]) unmatched(k K, sign int64, emit func(O, int64)) {
	ls, rs := n.left.rows(k), n.right.rows(k)
	for _, l := range ls {
		matched := false
		for _, r := range rs {
			if r.Weight > 0 && n.match(l.Row, r.Row) {
				matched = true
				break
			}
		}
		if !matched {
			emit(n.leftOnly(l.Row), sign*l.Weight)
		}
	}
	if n.mode != FullJoin {
		return
	}
	for _, r := range rs {
		matched := false
		for _, l := range ls {
			if l.Weight > 0 && n.match(l.Row, r.Row) {
				matched = true
				break
			}
		}
		if !matched {
			emit(n.rightOnly(r.Row), sign*r.Weight)
		}
	}
}

// flips computes the match status of every key touched by dl or dr, before
// either delta is integrated.
// It fills lkeys and rkeys with the key of every change of each side, so
// that the probes do not compute them a second time.
func (n *JoinNode[L, R, K, O]) flips(dl zset.Batch[L], dr zset.Batch[R], lkeys, rkeys []K, keys *keyOrder[K]) map[K]matchFlip {
	dL := map[K]int64{}
	dR := map[K]int64{}
	for i, c := range dl {
		k := n.lk(c.Row)
		lkeys[i] = k
		dL[k] += c.Weight
		keys.add(k)
	}
	for i, c := range dr {
		k := n.rk(c.Row)
		rkeys[i] = k
		dR[k] += c.Weight
		keys.add(k)
	}
	flips := make(map[K]matchFlip, len(keys.keys))
	for _, k := range keys.keys {
		lt, rt := n.left.total(k), n.right.total(k)
		flips[k] = matchFlip{lOld: lt > 0, lNew: lt+dL[k] > 0, rOld: rt > 0, rNew: rt+dR[k] > 0}
	}
	return flips
}

type joinState[K, L, R comparable] struct {
	Left  []indexEntry[K, L]
	Right []indexEntry[K, R]
}

// Snapshot implements Node. A spine-backed join writes the run manifest of
// each of its two indexes: the runs those manifests name are already on
// disk and never change, so they are the checkpoint and nothing is copied.
func (n *JoinNode[L, R, K, O]) Snapshot(w io.Writer) error {
	if left, right, ok := n.spineIndexes(); ok {
		sw := newSpineStateWriter(w)
		putSpineIndex(sw, left.saved, left.held)
		putSpineIndex(sw, right.saved, right.held)
		return sw.close()
	}
	kc, ok1 := codecOf[K]()
	lc, ok2 := codecOf[L]()
	rc, ok3 := codecOf[R]()
	if ok1 && ok2 && ok3 {
		sw := newStateWriter(w)
		putIndex(sw, n.leftMap(), kc, lc)
		putIndex(sw, n.rightMap(), kc, rc)
		return sw.close()
	}
	leftMap, rightMap := n.leftMap(), n.rightMap()
	return encodeState(w, joinState[K, L, R]{Left: leftMap.entries(), Right: rightMap.entries()})
}

// spineIndexes returns the node's two indexes as spines, if that is what
// they are.
func (n *JoinNode[L, R, K, O]) spineIndexes() (*spineIndex[K, L], *spineIndex[K, R], bool) {
	left, ok := n.left.(*spineIndex[K, L])
	if !ok {
		return nil, nil, false
	}
	right, ok := n.right.(*spineIndex[K, R])
	return left, right, ok
}

func (n *JoinNode[L, R, K, O]) leftMap() index[K, L]  { return n.left.(index[K, L]) }
func (n *JoinNode[L, R, K, O]) rightMap() index[K, R] { return n.right.(index[K, R]) }

// Restore implements Node. It also converts between the two backends: a
// map-backed checkpoint restored into a spine-backed join is read once and
// written into the spines, which is what switching a running pipeline onto
// the spine costs. The other way round is refused rather than converted,
// because the state of a spine-backed pipeline is as large as its disk and
// loading it into Go maps is exactly what the budget was set to avoid.
func (n *JoinNode[L, R, K, O]) Restore(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	n.log.clear()
	left, right, spined := n.spineIndexes()
	if isSpineState(b) {
		if !spined {
			return fmt.Errorf("%w: run the pipeline with its state on disk (engine.StateOnDisk), or refresh it in full", ErrSpineState)
		}
		sr, err := newSpineStateReader(b)
		if err != nil {
			return err
		}
		leftManifest, leftKeys := getSpineIndex(sr)
		rightManifest, rightKeys := getSpineIndex(sr)
		if err := sr.done(); err != nil {
			return err
		}
		if err := left.adopt(leftManifest, leftKeys); err != nil {
			return err
		}
		return right.adopt(rightManifest, rightKeys)
	}
	var leftRows index[K, L]
	var rightRows index[K, R]
	if isBinaryState(b) {
		kc, ok1 := codecOf[K]()
		lc, ok2 := codecOf[L]()
		rc, ok3 := codecOf[R]()
		if !ok1 || !ok2 || !ok3 {
			return fmt.Errorf("%w: binary state for a join of %T", ErrStateFormat, *new(L))
		}
		sr, err := newStateReader(b)
		if err != nil {
			return err
		}
		leftRows = getIndex(sr, kc, lc)
		rightRows = getIndex(sr, kc, rc)
		if err := sr.done(); err != nil {
			return err
		}
	} else {
		var st joinState[K, L, R]
		if err := decodeState(bytes.NewReader(b), &st); err != nil {
			return err
		}
		leftRows, rightRows = loadIndex(st.Left), loadIndex(st.Right)
	}
	if spined {
		if err := left.fill(leftRows); err != nil {
			return err
		}
		return right.fill(rightRows)
	}
	n.left, n.right = leftRows, rightRows
	return nil
}

// joinDelta is the gob form of a join's change log. lkeys and rkeys (not
// in the gob form) hold the key of each change of a binary delta of
// version 2 or later; they are nil for older deltas.
type joinDelta[K, L, R comparable] struct {
	Left  []zset.Change[L]
	Right []zset.Change[R]
	lkeys []K
	rkeys []K
}

func (lg joinLog[K, L, R]) flat() joinDelta[K, L, R] {
	var d joinDelta[K, L, R]
	for _, b := range lg.left {
		d.Left = append(d.Left, b...)
	}
	for _, b := range lg.right {
		d.Right = append(d.Right, b...)
	}
	return d
}

// writeJoinDelta writes the changes integrated into the two sides, each
// with its key.
func writeJoinDelta[K, L, R comparable](w io.Writer, lg joinLog[K, L, R]) error {
	kc, ok0 := codecOf[K]()
	lc, ok1 := codecOf[L]()
	rc, ok2 := codecOf[R]()
	if !ok0 || !ok1 || !ok2 {
		return encodeState(w, lg.flat())
	}
	sw := newStateWriter(w)
	putKeyedBatches(sw, lg.left, lg.lkeys, kc, lc)
	putKeyedBatches(sw, lg.right, lg.rkeys, kc, rc)
	return sw.close()
}

// readJoinDelta reads what writeJoinDelta wrote, or a delta of version 1
// (without keys).
func readJoinDelta[K, L, R comparable](r io.Reader) (joinDelta[K, L, R], error) {
	var d joinDelta[K, L, R]
	b, err := readState(r)
	if err != nil {
		return d, err
	}
	if !isBinaryState(b) {
		err := decodeState(bytes.NewReader(b), &d)
		return d, err
	}
	kc, ok0 := codecOf[K]()
	lc, ok1 := codecOf[L]()
	rc, ok2 := codecOf[R]()
	if !ok0 || !ok1 || !ok2 {
		return d, fmt.Errorf("%w: binary delta for a join of %T", ErrStateFormat, *new(L))
	}
	sr, err := newStateReader(b)
	if err != nil {
		return d, err
	}
	if sr.version < 2 {
		d.Left = getChanges(sr, lc)
		d.Right = getChanges(sr, rc)
	} else {
		d.lkeys, d.Left = getKeyedChanges(sr, kc, lc)
		d.rkeys, d.Right = getKeyedChanges(sr, kc, rc)
	}
	return d, sr.done()
}

// readKeyedJoinDelta reads a delta written by writeJoinDelta, with a key
// for every change: the saved key, or for a delta saved without keys, the
// key computed by lk or rk.
func readKeyedJoinDelta[K, L, R comparable](b []byte, lk func(L) K, rk func(R) K) (joinDelta[K, L, R], error) {
	d, err := readJoinDelta[K, L, R](&ownedBytes{b: b})
	if err != nil {
		return d, err
	}
	if d.lkeys == nil && len(d.Left) > 0 {
		d.lkeys = make([]K, len(d.Left))
		for i, c := range d.Left {
			d.lkeys[i] = lk(c.Row)
		}
	}
	if d.rkeys == nil && len(d.Right) > 0 {
		d.rkeys = make([]K, len(d.Right))
		for i, c := range d.Right {
			d.rkeys[i] = rk(c.Row)
		}
	}
	return d, nil
}

func (n *JoinNode[L, R, K, O]) snapshotDelta(w io.Writer) error { return writeJoinDelta(w, n.log) }

func (n *JoinNode[L, R, K, O]) restoreDelta(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	return n.restoreDeltas([][]byte{b})
}

// restoreDeltas applies deltas in order. The two sides are independent,
// so they are applied at the same time. The keys share the memory of the
// saved state with the rows beside them, which the index keeps, so they are
// not copied.
func (n *JoinNode[L, R, K, O]) restoreDeltas(bs [][]byte) error {
	for i, b := range bs {
		d, err := readKeyedJoinDelta(b, n.lk, n.rk)
		if err != nil {
			return fmt.Errorf("delta %d: %w", i+1, err)
		}
		var wg sync.WaitGroup
		if len(d.Left) > 0 && len(d.Right) > 0 {
			wg.Go(func() { n.left.apply(nil, nil, d.lkeys, d.Left) })
		} else {
			n.left.apply(nil, nil, d.lkeys, d.Left)
		}
		n.right.apply(nil, nil, d.rkeys, d.Right)
		wg.Wait()
	}
	return nil
}

func (n *JoinNode[L, R, K, O]) clearDelta() { n.log.clear() }

// LookupJoinNode is a stream-static join. Each left change is joined with the
// right side's integrated state at that epoch (including the right side's
// changes of the same epoch). Later right-side changes never retract earlier
// output, so the output is append-only when the left input is.
type LookupJoinNode[L, R, K, O comparable] struct {
	nodeBase
	keySharing[K]
	lk     func(L) K
	rk     func(R) K
	pair   func(L, R) O
	right  keyIndex[K, R]
	log    joinLog[K, L, R] // right-side changes since the last snapshot
	counts stateCount       // what the last Step did to the right side
}

// NewLookupJoin returns a stream-static join node.
func NewLookupJoin[L, R, K, O comparable](left, right NodeID, lk func(L) K, rk func(R) K, pair func(L, R) O) *LookupJoinNode[L, R, K, O] {
	return &LookupJoinNode[L, R, K, O]{
		nodeBase: newBase("lookup_join", left, right),
		lk:       lk, rk: rk, pair: pair,
		right: index[K, R]{},
	}
}

// Stateful implements Node.
func (n *LookupJoinNode[L, R, K, O]) Stateful() bool { return true }

// StateSize implements StateSizer: the keys held on the right side.
func (n *LookupJoinNode[L, R, K, O]) StateSize() int { return n.right.keyCount() }

// StateChanges implements StateChanger: the right-side keys whose rows the
// last Step changed, and the keys it dropped. The left side is not kept,
// so it adds nothing. A key written several times in one Step counts once.
func (lookup *LookupJoinNode[L, R, K, O]) StateChanges() (updated, removed int64) {
	return lookup.counts.changes()
}

// Step implements Node.
func (n *LookupJoinNode[L, R, K, O]) Step(_ context.Context, inputs []any) (any, error) {
	n.counts.begin()
	dl, err := batchOf[L](inputs[0])
	if err != nil {
		return nil, err
	}
	dr, err := batchOf[R](inputs[1])
	if err != nil {
		return nil, err
	}
	n.log.addRight(n.right, &n.counts, n.copyKey, n.rk, dr)
	var out zset.Batch[O]
	for _, c := range dl {
		for _, r := range n.right.rows(n.lk(c.Row)) {
			if w := c.Weight * r.Weight; w != 0 {
				out = append(out, zset.Change[O]{Row: n.pair(c.Row, r.Row), Weight: w})
			}
		}
	}
	return out, nil
}

// Snapshot implements Node.
func (n *LookupJoinNode[L, R, K, O]) Snapshot(w io.Writer) error {
	kc, ok1 := codecOf[K]()
	rc, ok2 := codecOf[R]()
	if ok1 && ok2 {
		sw := newStateWriter(w)
		putIndex(sw, n.right.(index[K, R]), kc, rc)
		return sw.close()
	}
	return encodeState(w, n.right.(index[K, R]).entries())
}

// Restore implements Node.
func (n *LookupJoinNode[L, R, K, O]) Restore(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	n.log.clear()
	if isBinaryState(b) {
		kc, ok1 := codecOf[K]()
		rc, ok2 := codecOf[R]()
		if !ok1 || !ok2 {
			return fmt.Errorf("%w: binary state for a lookup join of %T", ErrStateFormat, *new(R))
		}
		sr, err := newStateReader(b)
		if err != nil {
			return err
		}
		right := getIndex(sr, kc, rc)
		if err := sr.done(); err != nil {
			return err
		}
		n.right = right
		return nil
	}
	var es []indexEntry[K, R]
	if err := decodeState(bytes.NewReader(b), &es); err != nil {
		return err
	}
	n.right = loadIndex(es)
	return nil
}

func (n *LookupJoinNode[L, R, K, O]) snapshotDelta(w io.Writer) error {
	return writeJoinDelta(w, n.log)
}

func (n *LookupJoinNode[L, R, K, O]) restoreDelta(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	return n.restoreDeltas([][]byte{b})
}

// restoreDeltas applies deltas in order. See JoinNode.restoreDeltas.
func (n *LookupJoinNode[L, R, K, O]) restoreDeltas(bs [][]byte) error {
	for i, b := range bs {
		d, err := readKeyedJoinDelta(b, n.lk, n.rk)
		if err != nil {
			return fmt.Errorf("delta %d: %w", i+1, err)
		}
		n.right.apply(nil, nil, d.rkeys, d.Right)
	}
	return nil
}

func (n *LookupJoinNode[L, R, K, O]) clearDelta() { n.log.clear() }

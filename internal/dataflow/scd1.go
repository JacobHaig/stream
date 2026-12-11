package dataflow

import (
	"bytes"
	"fmt"
	"hash/maphash"
	"io"
	"runtime"
	"sync"
	"unsafe"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The state of an SCD type 1 table is split by a hash of the key into
// scd1Shards maps. A key always lives in the same shard, so the shards are
// independent: a large batch is applied to them at the same time, and a
// restore fills them at the same time. Their number is fixed, so it does
// not depend on the number of cores; neither does any output, which
// follows the order of the events (see step). The saved state is one list
// of keys, as before, so the shards do not show in it.
const scd1Shards = 16

// minParallelSCD1 is the number of events (or saved keys) from which the
// shards are worked on at the same time.
const minParallelSCD1 = 1 << 14

type scd1Entry[T any] struct {
	Seq     int64
	Row     T
	Deleted bool
	// mark is, during step, 1 + the place of the key among the keys of
	// its shard that the batch touched, and 0 at other times. It fits in
	// the padding after Deleted, so it costs no memory. Gob does not save
	// it.
	mark int32
}

// changedEntry reports whether e differs from o in what is saved.
func changedEntry[T comparable](e, o scd1Entry[T]) bool {
	return e.Seq != o.Seq || e.Row != o.Row || e.Deleted != o.Deleted
}

type scd1[T, K comparable] struct {
	key      func(T) K
	seq      func(T) int64
	isDelete func(T) bool
	hash     func(K) uint64 // for the shard of a key
	state    [scd1Shards]map[K]scd1Entry[T]
	dirty    dirtyKeys[K] // keys changed since the last snapshot
	counts   stateCount   // what the last step did to the keys
}

func newSCD1[T, K comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool) *scd1[T, K] {
	s := &scd1[T, K]{key: key, seq: seq, isDelete: isDelete, hash: hasher[K]()}
	s.reset(0)
	return s
}

// shardSeed seeds the hash that picks a key's shard. It is the same for
// every node of the process, so a node and its restored copy put each key
// in the same shard. It only spreads the work: whatever shard a key is
// in, the output is the same.
var shardSeed = maphash.MakeSeed()

// hasher returns a hash function for keys of type K. Row and string keys
// hash their bytes directly.
func hasher[K comparable]() func(K) uint64 {
	seed := shardSeed
	var z K
	switch any(z).(type) {
	case row.Row, string: // a row.Row is one string
		return func(k K) uint64 { return maphash.String(seed, *(*string)(unsafe.Pointer(&k))) }
	}
	return func(k K) uint64 { return maphash.Comparable(seed, k) }
}

// reset empties the state, with room for about n keys.
func (s *scd1[T, K]) reset(n int) {
	for i := range s.state {
		s.state[i] = make(map[K]scd1Entry[T], n/scd1Shards)
	}
}

// shardOf returns the shard of key k.
func (s *scd1[T, K]) shardOf(k K) int { return int(s.hash(k) % scd1Shards) }

func (s *scd1[T, K]) get(k K) scd1Entry[T] { return s.state[s.shardOf(k)][k] }

// len returns the number of keys.
func (s *scd1[T, K]) len() int {
	n := 0
	for _, m := range s.state {
		n += len(m)
	}
	return n
}

// scd1Event is one event of a chunk (a change with a positive weight): its
// key, sequence and delete flag, the place of its row in the batch, and
// its shard. first is set on the first event of each key.
type scd1Event[K any] struct {
	k     K
	q     int64
	i     int32
	shard uint8
	del   bool
	first bool
}

// scd1Touched is a key a batch touched, and the place in olds of its
// entry before the batch (-1 when it had none). Keeping only the entries
// that existed keeps a first load small.
type scd1Touched[K any] struct {
	k   K
	old int32
}

// scd1Shard is what step found in one shard: the keys the batch touched,
// in the order of their first event, the entry each had before (olds),
// how many changes each emits (n), whether its state changed (moved),
// and where its changes go in the output (at, set by the merge).
type scd1Shard[T, K any] struct {
	keys  []scd1Touched[K]
	olds  []scd1Entry[T]
	n     []uint8
	moved []bool
	at    []int32
}

// scd1Chunk is how many of a batch's changes are staged at once. The
// arrays with one entry per event are this long whatever the batch is,
// so the memory a batch costs grows only with the keys it touches, not
// with its events. At 1M keys that was the difference between 540 and
// 359 MiB of peak heap; see the performance plan, §5.4.
const scd1Chunk = 1 << 15

// step applies the events of in in arrival order. For each key it keeps
// the event with the greatest sequence (the first to arrive among equal
// ones) when that sequence is greater than the stored one. This is what
// sorting a key's events by sequence (stable) and taking each one with a
// greater sequence gives.
//
// The batch is staged a chunk at a time. For each chunk the user's
// functions (key, sequence, delete) run first, on this goroutine, as they
// may keep scratch state; then each shard applies its own events, and for
// a large batch the shards run at the same time. Chunk boundaries cannot
// change the result: an event only reads and writes the entry of its own
// key, and a key's place in the output is fixed by its first event, which
// firstShard records in arrival order across the whole batch. Last, the
// changes are put together in the order of each key's first event, the
// order a single map gives.
func (s *scd1[T, K]) step(in zset.Batch[T]) (zset.Batch[T], error) {
	return s.apply(in, scd1Chunk)
}

// apply is step with the chunk size given, so that a test can vary it.
func (s *scd1[T, K]) apply(in zset.Batch[T], chunk int) (zset.Batch[T], error) {
	s.counts.begin()
	// The changes of in are an upper bound on its events, which is what
	// decides whether splitting the work pays: a batch large enough to
	// be worth splitting is nearly all events.
	parts := 1
	if len(in) >= minParallelSCD1 {
		parts = min(runtime.GOMAXPROCS(0), scd1Shards)
	}
	span := min(len(in), chunk)
	evs := make([]scd1Event[K], 0, span)
	order := make([]int32, span)
	var shards [scd1Shards]scd1Shard[T, K]
	var firstShard []uint8 // the shard of each touched key, by first event
	for from := 0; from < len(in); from += span {
		until := min(from+span, len(in))
		evs = evs[:0]
		for i := from; i < until; i++ {
			change := in[i]
			if change.Weight <= 0 {
				continue
			}
			evs = append(evs, scd1Event[K]{k: s.key(change.Row), q: s.seq(change.Row), i: int32(i),
				del: s.isDelete != nil && s.isDelete(change.Row)})
		}
		if len(evs) == 0 {
			continue
		}
		forChunks(len(evs), parts, func(_, lo, hi int) {
			for j := lo; j < hi; j++ {
				evs[j].shard = uint8(s.shardOf(evs[j].k))
			}
		})
		// The events of each shard, in arrival order.
		var start [scd1Shards + 1]int32
		for _, event := range evs {
			start[event.shard+1]++
		}
		for i := 1; i <= scd1Shards; i++ {
			start[i] += start[i-1]
		}
		next := start
		for j, event := range evs {
			order[next[event.shard]] = int32(j)
			next[event.shard]++
		}
		forChunks(scd1Shards, parts, func(_, lo, hi int) {
			for shard := lo; shard < hi; shard++ {
				s.applyShard(shard, evs, in, order[start[shard]:start[shard+1]], &shards[shard])
			}
		})
		for _, event := range evs {
			if event.first {
				firstShard = append(firstShard, event.shard)
			}
		}
	}
	if len(firstShard) == 0 {
		return nil, nil
	}
	forChunks(scd1Shards, parts, func(_, lo, hi int) {
		for shard := lo; shard < hi; shard++ {
			s.finishShard(shard, &shards[shard])
		}
	})
	// Place each key's changes in the order of its first event, then let
	// the shards write them.
	total := s.len()
	var nextKey [scd1Shards]int
	size := 0
	for _, index := range firstShard {
		shard := &shards[index]
		key := nextKey[index]
		nextKey[index]++
		if shard.moved[key] {
			s.counts.changed()
			s.dirty.add(shard.keys[key].k, total)
		}
		shard.at[key] = int32(size)
		size += int(shard.n[key])
	}
	if size == 0 {
		return nil, nil
	}
	out := make(zset.Batch[T], size)
	forChunks(scd1Shards, parts, func(_, lo, hi int) {
		for shard := lo; shard < hi; shard++ {
			s.writeShard(shard, &shards[shard], out)
		}
	})
	return out, nil
}

// applyShard applies the events idx (places in evs, in arrival order) of
// shard sh. Keys are added to found in the order of their first event;
// only the keys that had an entry before keep a copy of it.
func (s *scd1[T, K]) applyShard(sh int, evs []scd1Event[K], in zset.Batch[T], idx []int32, found *scd1Shard[T, K]) {
	m := s.state[sh]
	for _, j := range idx {
		event := &evs[j]
		cur, has := m[event.k]
		mark := cur.mark
		first := mark == 0
		if first {
			event.first = true
			touched := scd1Touched[K]{k: event.k, old: -1}
			if has {
				touched.old = int32(len(found.olds))
				found.olds = append(found.olds, cur)
			}
			found.keys = append(found.keys, touched)
			mark = int32(len(found.keys))
		}
		if has && event.q <= cur.Seq {
			if first {
				cur.mark = mark
				m[event.k] = cur
			}
			continue
		}
		m[event.k] = scd1Entry[T]{Seq: event.q, Row: in[event.i].Row, Deleted: event.del, mark: mark}
	}
}

// finishShard clears the marks of shard sh, once the whole batch has
// been applied, and works out for each key it touched whether its state
// changed and how many changes it emits.
func (s *scd1[T, K]) finishShard(sh int, found *scd1Shard[T, K]) {
	m := s.state[sh]
	found.n = make([]uint8, len(found.keys))
	found.moved = make([]bool, len(found.keys))
	found.at = make([]int32, len(found.keys))
	for i, touched := range found.keys {
		cur := m[touched.k]
		cur.mark = 0
		m[touched.k] = cur
		had := touched.old >= 0
		var old scd1Entry[T]
		if had {
			old = found.olds[touched.old]
		}
		if !had || changedEntry(cur, old) {
			found.moved[i] = true
		}
		oldVisible, newVisible := had && !old.Deleted, !cur.Deleted
		if oldVisible && newVisible && old.Row == cur.Row {
			continue
		}
		if oldVisible {
			found.n[i]++
		}
		if newVisible {
			found.n[i]++
		}
	}
}

// writeShard writes the changes of the keys of shard sh at their places
// in out: the old row out, then the new row in.
func (s *scd1[T, K]) writeShard(sh int, r *scd1Shard[T, K], out zset.Batch[T]) {
	m := s.state[sh]
	for i, t := range r.keys {
		if r.n[i] == 0 {
			continue
		}
		at := r.at[i]
		if t.old >= 0 && !r.olds[t.old].Deleted {
			out[at] = zset.Change[T]{Row: r.olds[t.old].Row, Weight: -1}
			at++
		}
		if cur := m[t.k]; !cur.Deleted {
			out[at] = zset.Change[T]{Row: cur.Row, Weight: 1}
		}
	}
}

func (s *scd1[T, K]) stateful() bool { return true }
func (s *scd1[T, K]) stateSize() int { return s.len() }

// stateChanges returns the keys the last step gave a new row, a new
// sequence or a new delete flag, new keys included. A delete event leaves
// a tombstone and no key is ever taken out of the state, so removed is
// always 0.
func (scd *scd1[T, K]) stateChanges() (updated, removed int64) { return scd.counts.changes() }

// all returns the state as one map (for the gob format).
func (s *scd1[T, K]) all() map[K]scd1Entry[T] {
	st := make(map[K]scd1Entry[T], s.len())
	for _, m := range s.state {
		for k, e := range m {
			st[k] = e
		}
	}
	return st
}

func (s *scd1[T, K]) snapshot(w io.Writer) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return encodeState(w, s.all())
	}
	sw := newStateWriter(w)
	sw.count(s.len())
	// key and ent are written once per key and reused: a codec's put
	// takes a pointer through a function value, so whatever it points at
	// escapes to the heap. Two cells for the whole snapshot cost two
	// allocations; the key and the entry of the loop would cost two per
	// key, and this state has millions of keys (see putReusesItsCells).
	var key K
	var ent scd1Entry[T]
	for _, m := range s.state {
		for k, e := range m {
			key, ent = k, e
			putSCD1(sw, &key, &ent, kc, tc)
		}
	}
	return sw.close()
}

// putSCD1 writes one key of an SCD type 1 state. It takes pointers so
// that the caller can reuse the cells they point at.
func putSCD1[T, K any](writer *stateWriter, key *K, entry *scd1Entry[T], keyCodec codec[K], rowCodec codec[T]) {
	keyCodec.put(writer, key)
	writer.varint(entry.Seq)
	writer.bool(entry.Deleted)
	rowCodec.put(writer, &entry.Row)
}

func (s *scd1[T, K]) restore(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	if isBinaryState(b) {
		s.reset(0)
		err = s.read(b, true)
	} else {
		var st map[K]scd1Entry[T]
		if err = decodeState(bytes.NewReader(b), &st); err == nil {
			s.reset(len(st))
			for k, e := range st {
				s.state[s.shardOf(k)][k] = e
			}
		}
	}
	if err != nil {
		return err
	}
	s.dirty.clear()
	return nil
}

// scd1Pair is one saved key on its way to its shard.
type scd1Pair[T, K any] struct {
	k K
	e scd1Entry[T]
}

// read reads a binary state or delta into the state; fresh says the state
// is empty, so its maps can be sized for it. The keys are parsed in order
// on this goroutine (the format is a sequence), and for a large state each
// shard's map is filled by its own goroutine as the keys arrive.
func (s *scd1[T, K]) read(b []byte, fresh bool) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return fmt.Errorf("%w: binary state for AUTO CDC of %T", errState, *new(T))
	}
	sr, err := newStateReader(b)
	if err != nil {
		return err
	}
	n := sr.count()
	if fresh {
		s.reset(n)
	}
	parse := func() (K, scd1Entry[T], bool) {
		k := kc.get(sr)
		e := scd1Entry[T]{Seq: sr.varint(), Deleted: sr.bool()}
		e.Row = tc.get(sr)
		return k, e, sr.err == nil
	}
	if n < minParallelSCD1 || runtime.GOMAXPROCS(0) == 1 {
		for range n {
			k, e, ok := parse()
			if !ok {
				break
			}
			s.state[s.shardOf(k)][k] = e
		}
		return sr.done()
	}
	const chunk = 1024
	var (
		work [scd1Shards]chan []scd1Pair[T, K]
		free = make(chan []scd1Pair[T, K], 4*scd1Shards)
		wg   sync.WaitGroup
		bufs [scd1Shards][]scd1Pair[T, K]
	)
	for sh := range work {
		work[sh] = make(chan []scd1Pair[T, K], 4)
		m := s.state[sh]
		wg.Go(func() {
			for ps := range work[sh] {
				for _, p := range ps {
					m[p.k] = p.e
				}
				select {
				case free <- ps[:0]:
				default:
				}
			}
		})
	}
	for range n {
		k, e, ok := parse()
		if !ok {
			break
		}
		sh := s.shardOf(k)
		if bufs[sh] == nil {
			select {
			case bufs[sh] = <-free:
			default:
				bufs[sh] = make([]scd1Pair[T, K], 0, chunk)
			}
		}
		bufs[sh] = append(bufs[sh], scd1Pair[T, K]{k, e})
		if len(bufs[sh]) == chunk {
			work[sh] <- bufs[sh]
			bufs[sh] = nil
		}
	}
	for sh := range work {
		if len(bufs[sh]) > 0 {
			work[sh] <- bufs[sh]
		}
		close(work[sh])
	}
	wg.Wait()
	return sr.done()
}

// deltas implements deltaStage: AUTO CDC saves deltas when its types have
// a binary codec.
func (s *scd1[T, K]) deltas() deltaNode {
	if !hasCodecs[K, T]() {
		return nil
	}
	return s
}

// snapshotDelta writes the keys changed since the last snapshot, in the
// form of a full snapshot: restoreDelta sets them.
func (s *scd1[T, K]) snapshotDelta(w io.Writer) error {
	if s.dirty.all {
		return s.snapshot(w)
	}
	kc, _ := codecOf[K]()
	tc, _ := codecOf[T]()
	keys := s.dirty.unique()
	sw := newStateWriter(w)
	sw.count(len(keys))
	// One cell for every entry, as in snapshot. The keys are written
	// from the slice, which is on the heap already.
	var ent scd1Entry[T]
	for i := range keys {
		ent = s.get(keys[i])
		putSCD1(sw, &keys[i], &ent, kc, tc)
	}
	return sw.close()
}

func (s *scd1[T, K]) restoreDelta(r io.Reader) error {
	b, err := readState(r)
	if err != nil {
		return err
	}
	return s.read(b, false)
}

func (s *scd1[T, K]) clearDelta() { s.dirty.clear() }

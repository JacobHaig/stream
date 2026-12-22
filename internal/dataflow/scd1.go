package dataflow

import (
	"fmt"
	"hash/maphash"
	"io"
	"runtime"
	"slices"
	"sync"
	"unsafe"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The state of an SCD type 1 table is split by a hash of the key into
// scd1Shards tables. A key always lives in the same shard, so the shards are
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
	// mark is set, during step, on the keys the batch has touched. It
	// fits in the padding after Deleted, so it costs no memory. Gob does
	// not save it.
	mark bool
	// gone is set on a tombstone whose time to live has passed: the key is
	// out of the state, and its place waits for the shard to be compacted.
	// It fits in the same padding.
	gone bool
}

// changedEntry reports whether e differs from o in what is saved.
func changedEntry[T comparable](e, o scd1Entry[T]) bool {
	return e.Seq != o.Seq || e.Row != o.Row || e.Deleted != o.Deleted
}

type scd1[T, K comparable] struct {
	copyRow  func(T) T // for shared inputs, set by RowTable.copyWinners
	key      func(T) K
	seq      func(T) int64
	isDelete func(T) bool
	hash     func(K) uint64 // for the shard of a key
	state    [scd1Shards]keyTable[K, scd1Entry[T]]
	stores   [scd1Shards]keyStore[K] // the keys each shard took from a batch
	dirty    dirtyKeys[K]            // keys changed since the last snapshot
	counts   stateCount              // what the last step did to the keys

	// With a time to live for tombstones (ttl is not nil): the last touch
	// of each tombstone of each shard, the places of each shard whose
	// tombstone has expired, and the tombstones the last step dropped.
	ttl     *StateTTL
	touches [scd1Shards]map[K]lastTouch
	gone    [scd1Shards]int
	sweep   ttlSweep
	expired int64 // the tombstones the last step dropped, by either bound

	// With a watermark on the sequence (BoundedSCD1Stage): the floor, what
	// the last sweep below it saw, and the tombstones of each shard by
	// sequence, which a sweep visits (cdcsweep.go).
	bound seqBound
	due   [scd1Shards]sweepQueue[K]
}

func newSCD1[T, K comparable](key func(T) K, seq func(T) int64, isDelete func(T) bool, ttl *StateTTL) *scd1[T, K] {
	stage := &scd1[T, K]{key: key, seq: seq, isDelete: isDelete, hash: hasher[K](), ttl: ttl}
	stage.resetTouches()
	return stage
}

// resetTouches empties the last touches of the tombstones.
func (stage *scd1[T, K]) resetTouches() {
	for shard := range stage.touches {
		stage.gone[shard] = 0
		if stage.ttl != nil {
			stage.touches[shard] = map[K]lastTouch{}
		}
	}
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
		s.state[i] = keyTable[K, scd1Entry[T]]{}
		s.stores[i] = keyStore[K]{}
		if n > 0 {
			s.state[i].reserve(n / scd1Shards)
		}
	}
	s.resetTouches()
	s.bound.known = false
	for shard := range s.due {
		s.due[shard].clear()
	}
}

// shardOf returns the shard of a key with that hash. The low bits pick the
// shard and the high half the place in its table, so the keys of a shard
// spread over the whole table.
func shardOf(hash uint64) int { return int(hash % scd1Shards) }

// entry returns the entry of a key, nil when the state does not have it.
func (stage *scd1[T, K]) entry(key K) *scd1Entry[T] {
	hash := stage.hash(key)
	shard := &stage.state[shardOf(hash)]
	place := shard.find(hash, key)
	if place < 0 || shard.at(place).value.gone {
		return nil
	}
	return &shard.at(place).value
}

// put sets the entry of a key.
func (stage *scd1[T, K]) put(key K, entry scd1Entry[T], touch lastTouch) {
	hash := stage.hash(key)
	stage.putIn(shardOf(hash), hash, key, entry, touch)
}

// putIn sets the entry of a key of a shard, and the last touch of a
// tombstone. Only the shard's own goroutine may call it.
func (stage *scd1[T, K]) putIn(shard int, hash uint64, key K, entry scd1Entry[T], touch lastTouch) {
	table := &stage.state[shard]
	if place := table.find(hash, key); place >= 0 {
		if table.at(place).value.gone {
			stage.gone[shard]--
		}
		table.at(place).value = entry
	} else {
		table.add(hash, key, entry)
	}
	if stage.bound.floor != nil && entry.Deleted {
		stage.due[shard].push(entry.Seq, key)
	}
	if stage.ttl == nil {
		return
	}
	if entry.Deleted {
		stage.touches[shard][key] = touch
	} else {
		delete(stage.touches[shard], key)
	}
}

// drop takes a key out of the state: its place is marked gone.
func (stage *scd1[T, K]) drop(key K) {
	hash := stage.hash(key)
	shard := shardOf(hash)
	table := &stage.state[shard]
	if place := table.find(hash, key); place >= 0 && !table.at(place).value.gone {
		table.at(place).value = scd1Entry[T]{gone: true}
		stage.gone[shard]++
	}
	if stage.ttl != nil {
		delete(stage.touches[shard], key)
	}
}

// len returns the number of keys.
func (s *scd1[T, K]) len() int {
	n := 0
	for i := range s.state {
		n += s.state[i].size() - s.gone[i]
	}
	return n
}

// scd1Event is one event of a chunk (a change with a positive weight): its
// key with its hash, its sequence and delete flag, and the place of its row
// in the batch. first is set on the first event of each key.
type scd1Event[K any] struct {
	key      K
	hash     uint64
	sequence int64
	row      int32
	deletes  bool
	first    bool
}

// scd1Touched is a key a batch touched: its place in its shard's table, and
// the place in olds of its entry before the batch (-1 when it had none).
// Keeping only the entries that existed keeps a first load small.
type scd1Touched struct {
	place int32
	old   int32
}

// scd1Shard is what step found in one shard: the keys the batch touched,
// in the order of their first event, the entry each had before (olds),
// how many changes each emits (emits), whether its state changed (moved),
// and where its changes go in the output (at, set by the merge).
type scd1Shard[T any] struct {
	keys  []scd1Touched
	olds  []scd1Entry[T]
	emits []uint8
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
	s.expired = 0
	out, err := s.apply(in, scd1Chunk)
	if err != nil {
		return nil, err
	}
	s.dropTombstones()
	s.dropPassed()
	return out, nil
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
	var shards [scd1Shards]scd1Shard[T]
	var firstShard []uint8 // the shard of each touched key, by first event
	for from := 0; from < len(in); from += span {
		until := min(from+span, len(in))
		evs = evs[:0]
		for i := from; i < until; i++ {
			change := in[i]
			if change.Weight <= 0 {
				continue
			}
			evs = append(evs, scd1Event[K]{key: s.key(change.Row), sequence: s.seq(change.Row), row: int32(i),
				deletes: s.isDelete != nil && s.isDelete(change.Row)})
		}
		if len(evs) == 0 {
			continue
		}
		forChunks(len(evs), parts, func(_, lo, hi int) {
			for j := lo; j < hi; j++ {
				evs[j].hash = s.hash(evs[j].key)
			}
		})
		// The events of each shard, in arrival order.
		var start [scd1Shards + 1]int32
		for _, event := range evs {
			start[shardOf(event.hash)+1]++
		}
		for i := 1; i <= scd1Shards; i++ {
			start[i] += start[i-1]
		}
		next := start
		for j, event := range evs {
			shard := shardOf(event.hash)
			order[next[shard]] = int32(j)
			next[shard]++
		}
		forChunks(scd1Shards, parts, func(_, lo, hi int) {
			for shard := lo; shard < hi; shard++ {
				s.applyShard(shard, evs, in, order[start[shard]:start[shard+1]], &shards[shard])
			}
		})
		for _, event := range evs {
			if event.first {
				firstShard = append(firstShard, uint8(shardOf(event.hash)))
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
	changed := 0
	for shard := range shards {
		for _, moved := range shards[shard].moved {
			if moved {
				changed++
			}
		}
	}
	remember := s.dirty.expect(changed, s.len())
	if remember {
		s.dirty.keys = slices.Grow(s.dirty.keys, changed)
	}
	var nextKey [scd1Shards]int
	size := 0
	for _, index := range firstShard {
		shard := &shards[index]
		key := nextKey[index]
		nextKey[index]++
		if shard.moved[key] {
			s.counts.changed()
			entry := s.state[index].at(int(shard.keys[key].place))
			if remember {
				s.dirty.keys = append(s.dirty.keys, entry.key)
			}
			s.noteTombstone(int(index), entry)
		}
		shard.at[key] = int32(size)
		size += int(shard.emits[key])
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

// applyShard applies events of one shard: order holds their places in evs,
// in arrival order. Keys are added to found in the order of their first
// event; only the keys that had an entry before keep a copy of it.
func (stage *scd1[T, K]) applyShard(shard int, evs []scd1Event[K], in zset.Batch[T], order []int32, found *scd1Shard[T]) {
	table := &stage.state[shard]
	for _, index := range order {
		event := &evs[index]
		place := table.find(event.hash, event.key)
		has := place >= 0
		if has && table.at(place).value.gone {
			// The key's tombstone expired: the key is new again, in the
			// place it had.
			table.at(place).value = scd1Entry[T]{}
			stage.gone[shard]--
			has = false
		}
		if place < 0 {
			place = table.add(event.hash, stage.stores[shard].add(event.key), scd1Entry[T]{})
		}
		current := &table.at(place).value
		if !current.mark {
			event.first = true
			touched := scd1Touched{place: int32(place), old: -1}
			if has {
				touched.old = int32(len(found.olds))
				found.olds = append(found.olds, *current)
			}
			found.keys = append(found.keys, touched)
			current.mark = true
		}
		if has && event.sequence <= current.Seq {
			continue
		}
		current.Seq, current.Row, current.Deleted = event.sequence, in[event.row].Row, event.deletes
	}
}

// finishShard clears the marks of a shard, once the whole batch has been
// applied, and works out for each key it touched whether its state changed
// and how many changes it emits.
func (stage *scd1[T, K]) finishShard(shard int, found *scd1Shard[T]) {
	table := &stage.state[shard]
	found.emits = make([]uint8, len(found.keys))
	found.moved = make([]bool, len(found.keys))
	found.at = make([]int32, len(found.keys))
	for index, touched := range found.keys {
		current := &table.at(int(touched.place)).value
		current.mark = false
		had := touched.old >= 0
		var old scd1Entry[T]
		if had {
			old = found.olds[touched.old]
		}
		if !had || changedEntry(*current, old) {
			if stage.copyRow != nil {
				current.Row = stage.copyRow(current.Row)
			}
			found.moved[index] = true
		}
		if stage.bound.floor != nil && current.Deleted && (!had || !old.Deleted || old.Seq != current.Seq) {
			stage.due[shard].push(current.Seq, table.at(int(touched.place)).key)
		}
		oldVisible, newVisible := had && !old.Deleted, !current.Deleted
		if oldVisible && newVisible && old.Row == current.Row {
			continue
		}
		if oldVisible {
			found.emits[index]++
		}
		if newVisible {
			found.emits[index]++
		}
	}
}

// writeShard writes the changes of the keys of a shard at their places in
// out: the old row out, then the new row in.
func (stage *scd1[T, K]) writeShard(shard int, found *scd1Shard[T], out zset.Batch[T]) {
	table := &stage.state[shard]
	for index, touched := range found.keys {
		if found.emits[index] == 0 {
			continue
		}
		at := found.at[index]
		if touched.old >= 0 && !found.olds[touched.old].Deleted {
			out[at] = zset.Change[T]{Row: found.olds[touched.old].Row, Weight: -1}
			at++
		}
		if current := &table.at(int(touched.place)).value; !current.Deleted {
			out[at] = zset.Change[T]{Row: current.Row, Weight: 1}
		}
	}
}

func (s *scd1[T, K]) stateful() bool { return true }
func (s *scd1[T, K]) stateSize() int { return s.len() }

// stateChanges returns the keys the last step gave a new row, a new
// sequence or a new delete flag, new keys included, and the tombstones
// that got their first last touch from the clock of a time to live. A
// delete event leaves a tombstone, so removed is always 0: a time to live
// or a watermark takes keys out (stateExpired).
func (scd *scd1[T, K]) stateChanges() (updated, removed int64) { return scd.counts.changes() }

// all returns the state in the gob format. It has no last touches: a
// tombstone read from it gets the clock of the first sweep after.
func (s *scd1[T, K]) all() savedCDC[K, scd1Entry[T]] {
	st := make(map[K]scd1Entry[T], s.len())
	for i := range s.state {
		for entry := range s.state[i].entries() {
			if !entry.value.gone {
				st[entry.key] = entry.value
			}
		}
	}
	return savedCDC[K, scd1Entry[T]]{Version: cdcGobVersion, Bounded: s.bound.floor != nil, Keys: st}
}

func (s *scd1[T, K]) snapshot(w io.Writer) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return encodeState(w, s.all())
	}
	sw := newStateWriter(w)
	sw.bool(true) // the whole state
	sw.bool(s.ttl != nil)
	sw.count(s.len())
	// A codec's put takes a pointer through a function value, so whatever
	// it points at escapes to the heap. The entries are there already.
	for i := range s.state {
		for entry := range s.state[i].entries() {
			if !entry.value.gone {
				s.putEntry(sw, i, &entry.key, &entry.value, kc, tc)
			}
		}
	}
	sw.count(0) // no keys dropped
	return sw.close()
}

// putEntry writes one key of the state, with the last touch of a
// tombstone when the stage has a time to live.
func (stage *scd1[T, K]) putEntry(writer *stateWriter, shard int, key *K, entry *scd1Entry[T], keyCodec codec[K], rowCodec codec[T]) {
	keyCodec.put(writer, key)
	writer.varint(entry.Seq)
	writer.bool(entry.Deleted)
	if stage.ttl != nil && entry.Deleted {
		touch := stage.touches[shard][*key]
		writer.bool(touch.known)
		if touch.known {
			writer.varint(touch.at)
		}
	}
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
		if st, err = decodeCDC[K, scd1Entry[T], map[K]scd1Entry[T]](b, s.bound.floor != nil); err == nil {
			s.reset(len(st))
			for k, e := range st {
				s.put(k, e, lastTouch{})
				if e.Deleted && s.ttl != nil {
					s.sweep.unknowns = true
				}
			}
		}
	}
	if err != nil {
		return err
	}
	s.dirty.clear()
	s.sweep.looked = false
	return nil
}

// scd1Pair is one saved key on its way to its shard.
type scd1Pair[T, K any] struct {
	hash  uint64
	key   K
	entry scd1Entry[T]
	touch lastTouch
}

// read reads a binary state or delta into the state; fresh says the state
// is empty, so its tables can be sized for it. The keys are parsed in order
// on this goroutine (the format is a sequence), and for a large state each
// shard's table is filled by its own goroutine as the keys arrive.
func (s *scd1[T, K]) read(b []byte, fresh bool) error {
	kc, ok1 := codecOf[K]()
	tc, ok2 := codecOf[T]()
	if !ok1 || !ok2 {
		return fmt.Errorf("%w: binary state for AUTO CDC of %T", ErrStateFormat, *new(T))
	}
	sr, err := newStateReader(b)
	if err != nil {
		return err
	}
	// Version 3 says whether the state is whole, which a delta may be,
	// and whether tombstones carry their last touch.
	touched := false
	if sr.version >= 3 {
		whole := sr.bool()
		touched = sr.bool()
		fresh = fresh || whole
	}
	n := sr.count()
	if fresh {
		s.reset(n)
	}
	parse := func() (K, scd1Entry[T], lastTouch, bool) {
		k := kc.get(sr)
		e := scd1Entry[T]{Seq: sr.varint(), Deleted: sr.bool()}
		var touch lastTouch
		if touched && e.Deleted {
			if touch.known = sr.bool(); touch.known {
				touch.at = sr.varint()
			}
		}
		if e.Deleted && !touch.known && s.ttl != nil {
			s.sweep.unknowns = true
		}
		e.Row = tc.get(sr)
		return k, e, touch, sr.err == nil
	}
	if n < minParallelSCD1 || runtime.GOMAXPROCS(0) == 1 {
		for range n {
			k, e, touch, ok := parse()
			if !ok {
				break
			}
			s.put(k, e, touch)
		}
		return s.readDropped(sr, kc)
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
		wg.Go(func() {
			for ps := range work[sh] {
				for _, p := range ps {
					s.putIn(sh, p.hash, p.key, p.entry, p.touch)
				}
				select {
				case free <- ps[:0]:
				default:
				}
			}
		})
	}
	for range n {
		k, e, touch, ok := parse()
		if !ok {
			break
		}
		hash := s.hash(k)
		sh := shardOf(hash)
		if bufs[sh] == nil {
			select {
			case bufs[sh] = <-free:
			default:
				bufs[sh] = make([]scd1Pair[T, K], 0, chunk)
			}
		}
		bufs[sh] = append(bufs[sh], scd1Pair[T, K]{hash, k, e, touch})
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
	return s.readDropped(sr, kc)
}

// readDropped reads the keys a delta of version 3 dropped, takes them out
// of the state, and ends the read.
func (stage *scd1[T, K]) readDropped(reader *stateReader, keyCodec codec[K]) error {
	if reader.version >= 3 {
		for range reader.count() {
			key := keyCodec.get(reader)
			if reader.err != nil {
				break
			}
			stage.drop(key)
		}
	}
	return reader.done()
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
	var kept, dropped []K
	for _, key := range s.dirty.unique() {
		if s.entry(key) != nil {
			kept = append(kept, key)
		} else {
			dropped = append(dropped, key)
		}
	}
	sw := newStateWriter(w)
	sw.bool(false) // only the keys that changed
	sw.bool(s.ttl != nil)
	sw.count(len(kept))
	for i := range kept {
		s.putEntry(sw, shardOf(s.hash(kept[i])), &kept[i], s.entry(kept[i]), kc, tc)
	}
	sw.count(len(dropped))
	for i := range dropped {
		kc.put(sw, &dropped[i])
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

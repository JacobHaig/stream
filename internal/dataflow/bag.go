package dataflow

import (
	"runtime"
	"sync"
	"unsafe"

	"github.com/uhstray-io/stream/zset"
)

// smallBag is the size up to which a bag finds rows by linear search instead
// of keeping a map. Most keys hold few rows.
const smallBag = 32

// bag is an ordered multiset of rows: the integrated rows for one key of an
// index. Iteration order is deterministic (it depends only on the sequence of
// add calls), so outputs built from a bag are deterministic too.
type bag[T comparable] struct {
	rows []zset.Change[T]
	// pos finds a row of a bag of more than smallBag rows. It is built by
	// the first search that needs it, so a bag restored from a snapshot
	// and never changed costs no map.
	pos   map[T]int
	total int64  // sum of all weights
	seen  uint64 // the Step that last wrote this bag; see stateCount
}

func (b *bag[T]) find(r T) int {
	if b.pos == nil && len(b.rows) > smallBag {
		b.pos = make(map[T]int, len(b.rows))
		for j, c := range b.rows {
			b.pos[c.Row] = j
		}
	}
	if b.pos != nil {
		if i, ok := b.pos[r]; ok {
			return i
		}
		return -1
	}
	for i := range b.rows {
		if b.rows[i].Row == r {
			return i
		}
	}
	return -1
}

// add changes the weight of r by w and removes r when its weight becomes 0.
func (b *bag[T]) add(r T, w int64) {
	if w == 0 {
		return
	}
	b.total += w
	i := b.find(r)
	if i < 0 {
		b.rows = append(b.rows, zset.Change[T]{Row: r, Weight: w})
		if b.pos != nil {
			b.pos[r] = len(b.rows) - 1
		}
		return
	}
	b.rows[i].Weight += w
	if b.rows[i].Weight != 0 {
		return
	}
	// Remove by moving the last row into the hole: deterministic and O(1).
	last := len(b.rows) - 1
	if b.pos != nil {
		delete(b.pos, r)
		if i != last {
			b.pos[b.rows[last].Row] = i
		}
	}
	b.rows[i] = b.rows[last]
	var zero zset.Change[T]
	b.rows[last] = zero
	b.rows = b.rows[:last]
}

// weight returns the weight of r.
func (b *bag[T]) weight(r T) int64 {
	if i := b.find(r); i >= 0 {
		return b.rows[i].Weight
	}
	return 0
}

// stateCount counts what one Step did to a node's keyed state: the entries
// it added or wrote a new value into, and the entries it dropped. A
// stateful node keeps one and reports it through StateChanges. The counts
// and the stamps below live only in memory: no snapshot holds them.
//
// A node that visits each entry once per Step counts with changed and
// dropped. A node that writes one entry many times in one Step (the bags
// of an index) counts with wrote and erased, which read and set the
// entry's own stamp: the number of the Step that last wrote it. The stamp
// makes an entry count once without a set of keys per Step.
type stateCount struct {
	step    uint64 // the Step now running, counted from 1
	updated int64
	removed int64
}

// begin starts a Step: it takes the next stamp and clears the counts. A
// node calls it at the top of Step.
func (c *stateCount) begin() {
	c.step++
	c.updated, c.removed = 0, 0
}

// changes returns what the Step that ran last did to the state.
func (c *stateCount) changes() (updated, removed int64) { return c.updated, c.removed }

// changed counts one entry the Step added or wrote a new value into.
func (c *stateCount) changed() { c.updated++ }

// dropped counts one entry the Step deleted.
func (c *stateCount) dropped() { c.removed++ }

// wrote counts a stamped entry the Step added or wrote a new value into.
// Writing it again in the same Step does not count again. A nil counter
// counts nothing, which is what a restore wants.
func (c *stateCount) wrote(stamp *uint64) {
	if c == nil || *stamp == c.step {
		return
	}
	*stamp = c.step
	c.updated++
}

// erased counts a stamped entry the Step deleted. An entry this Step had
// counted as written leaves that count again: it is gone, not changed.
func (c *stateCount) erased(stamp *uint64) {
	if c == nil {
		return
	}
	if *stamp == c.step {
		c.updated--
	}
	c.removed++
}

// index maps a key to the bag of rows with that key. It is the integrated,
// key-indexed state of one side of a join.
type index[K, T comparable] map[K]*bag[T]

// add changes the weight of row r with key k by w, and counts in c what
// that did to the key's entry. c may be nil, which counts nothing.
func (ix index[K, T]) add(c *stateCount, k K, r T, w int64) {
	b := ix[k]
	if b == nil {
		if w == 0 {
			return
		}
		b = &bag[T]{}
		ix[k] = b
	}
	b.add(r, w)
	if len(b.rows) == 0 {
		delete(ix, k)
		c.erased(&b.seen)
		return
	}
	c.wrote(&b.seen)
}

// total returns the sum of the weights of the rows with key k.
func (ix index[K, T]) total(k K) int64 {
	if b := ix[k]; b != nil {
		return b.total
	}
	return 0
}

// rows returns the rows with key k. The caller must not keep the slice past
// the next add.
func (ix index[K, T]) rows(k K) []zset.Change[T] {
	if b := ix[k]; b != nil {
		return b.rows
	}
	return nil
}

// indexEntry is the gob form of one key of an index.
type indexEntry[K, T comparable] struct {
	Key  K
	Rows []zset.Change[T]
}

// entries returns the index in its gob form.
func (ix index[K, T]) entries() []indexEntry[K, T] {
	out := make([]indexEntry[K, T], 0, len(ix))
	for k, b := range ix {
		out = append(out, indexEntry[K, T]{Key: k, Rows: b.rows})
	}
	return out
}

// loadIndex rebuilds an index from its gob form, keeping each bag's order.
func loadIndex[K, T comparable](es []indexEntry[K, T]) index[K, T] {
	ix := make(index[K, T], len(es))
	for _, e := range es {
		b := &bag[T]{}
		for _, c := range e.Rows {
			b.add(c.Row, c.Weight)
		}
		if len(b.rows) > 0 {
			ix[e.Key] = b
		}
	}
	return ix
}

// keyOrder records the distinct keys touched by a batch in the order of
// their first appearance, so that per-key outputs are deterministic.
type keyOrder[K comparable] struct {
	keys []K
	seen map[K]struct{}
}

// add records k unless it was recorded already. It reports whether k is new.
func (o *keyOrder[K]) add(k K) bool {
	if o.seen == nil {
		o.seen = make(map[K]struct{})
	}
	if _, ok := o.seen[k]; ok {
		return false
	}
	o.seen[k] = struct{}{}
	o.keys = append(o.keys, k)
	return true
}

// replayParallel is the number of changes from which replayIndex works on
// several cores.
const replayParallel = 8192

// replayIndex applies changes to ix in order: cs[i] has key keys[i]. The
// result is the same as calling ix.add for each change in order (the same
// rows in the same order in every bag), but a long list is applied on
// several cores: first the bag of every change is found, reading the map
// in parallel and then creating the missing bags; then each worker applies
// the changes of its share of the bags, in order; last, the bags that
// ended empty are removed. Bags are independent, so only the order of the
// changes within one bag matters, and each bag has one worker.
//
// What the changes did to the index is counted in c (nil counts nothing),
// always on this goroutine: the workers touch no counter.
func replayIndex[K, T comparable](ix index[K, T], c *stateCount, keys []K, cs []zset.Change[T]) {
	workers := min(runtime.GOMAXPROCS(0), 8)
	if len(cs) < replayParallel || workers < 2 {
		for i, ch := range cs {
			ix.add(c, keys[i], ch.Row, ch.Weight)
		}
		return
	}
	bags := make([]*bag[T], len(cs))
	var wg sync.WaitGroup
	step := (len(cs) + workers - 1) / workers
	for lo := 0; lo < len(cs); lo += step {
		hi := min(lo+step, len(cs))
		wg.Go(func() {
			for i := lo; i < hi; i++ {
				bags[i] = ix[keys[i]]
			}
		})
	}
	wg.Wait()
	for i := range cs {
		if bags[i] != nil || cs[i].Weight == 0 {
			continue
		}
		b := ix[keys[i]]
		if b == nil {
			b = &bag[T]{}
			ix[keys[i]] = b
		}
		bags[i] = b
	}
	for w := range workers {
		wg.Go(func() {
			for i, b := range bags {
				if b != nil && int(uintptr(unsafe.Pointer(b))>>4%uintptr(workers)) == w {
					b.add(cs[i].Row, cs[i].Weight)
				}
			}
		})
	}
	wg.Wait()
	for i, b := range bags {
		if b == nil {
			continue
		}
		if len(b.rows) == 0 {
			if ix[keys[i]] == b {
				delete(ix, keys[i])
				c.erased(&b.seen)
			}
			continue
		}
		c.wrote(&b.seen)
	}
}

package spine

import (
	"math/bits"
	"slices"
	"sort"
)

// bufEntry is one buffered change: the offset of its triple in the arena,
// the record after it on its hash chain as that record's place plus one,
// and its weight. It holds no pointer, so a buffer of millions of changes
// costs the collector two slice headers.
//
// The chain link is free. A uint32 beside an int64 is padded to sixteen
// bytes whatever goes between them, so the link sits in padding the record
// was already paying for and the buffer holds as many records as it did
// before the chains existed.
type bufEntry struct {
	off  uint32
	next uint32
	w    int64
}

// buffer is the in-memory part of a spine: an append-only byte arena of
// triples and a slice of (offset, weight) records. It is unsorted while
// changes arrive and is sorted and consolidated once, by prepare, before
// it is written out or scanned. That is the shape the plan asks for: an
// epoch's touched keys are sorted once per epoch, not kept in a tree.
//
// A point lookup does not sort it. An operator reads and writes the same
// buffer all through an epoch, so sorting on every read would sort the
// buffer once a row and cost the square of its size; the buffer that a
// bulk load sorts once is the same buffer an operator reads thousands of
// times. Lookups go through a hash chain over (key group, key) instead.
// buckets holds the first record of each chain as its place plus one, with
// zero for none, and each record holds the next; the table is a plain
// integer slice, so the buffer still holds no pointer.
type buffer struct {
	arena  []byte
	ents   []bufEntry
	sorted bool

	buckets []uint32 // by hash of (group, key): first record plus one

	// arenaCap and entsCap are the reservations: both slices are
	// allocated once at these sizes and never grow, so the buffer costs
	// the budget and not the two or three times the budget that append's
	// doubling would cost at the moment it reallocates. full reports when
	// one of them is about to be exceeded, and the spine flushes first.
	arenaCap int
	entsCap  int
}

// recordBytes is what one record costs outside the arena, at worst: the
// record, whose chain link is free, and its share of the bucket table. One
// bucket a record keeps chains near one and a half long, and the next
// power of two above a number is below twice it, so two buckets a record
// is the worst the table reaches.
const recordBytes = 16 + 2*4

// reserve allocates the buffer at a byte budget, once. Two thirds go to
// the triples and a third to the records and their buckets, which is the
// split that fills both at the same moment for entries of about forty-
// eight bytes, the size the spine is sized around. Smaller entries flush
// on the record count and larger ones on the arena, both inside the
// budget. Everything the buffer may hold is allocated here, so
// Options.Footprint is the whole of it and a budget means the budget.
func (b *buffer) reserve(budget int64) {
	b.arenaCap = max(1<<12, int(budget*2/3))
	b.entsCap = max(64, int(budget/3)/recordBytes)
	b.arena = make([]byte, 0, b.arenaCap)
	b.ents = make([]bufEntry, 0, b.entsCap)
	b.buckets = make([]uint32, 1<<bits.Len(uint(b.entsCap)))
	b.sorted = true
}

// indexBytes is the memory the bucket table holds. The chain links cost
// nothing beyond the records themselves.
func (buf *buffer) indexBytes() int64 { return int64(len(buf.buckets)) * 4 }

// bucketOf is the chain a key belongs to.
func (buf *buffer) bucketOf(group uint16, key string) uint32 {
	if len(buf.buckets) == 0 {
		return 0
	}
	return uint32(hashGroupKey(group, key)) & uint32(len(buf.buckets)-1)
}

// link puts record at onto its chain.
func (buf *buffer) link(at int, group uint16, key string) {
	if len(buf.buckets) == 0 {
		return
	}
	bucket := buf.bucketOf(group, key)
	buf.ents[at].next = buf.buckets[bucket]
	buf.buckets[bucket] = uint32(at) + 1
}

// reindex builds the chains again from the records, after prepare has
// reordered and consolidated them.
func (buf *buffer) reindex() {
	clear(buf.buckets)
	for at := range buf.ents {
		group, key, _, _, err := decodeTriple(buf.arena, int(buf.ents[at].off))
		if err != nil {
			panic("spine: corrupt write buffer: " + err.Error())
		}
		buf.link(at, group, key)
	}
}

// full reports whether adding an entry of n triple bytes would push either
// reservation past its end.
func (b *buffer) full(n int) bool {
	return len(b.arena)+n > b.arenaCap || len(b.ents)+1 > b.entsCap
}

// add records a change. A weight of zero is not a change.
func (b *buffer) add(e Entry) {
	if e.Weight == 0 {
		return
	}
	off := len(b.arena)
	b.arena = appendTriple(b.arena, e.Group, e.Key, e.Row)
	b.ents = append(b.ents, bufEntry{off: uint32(off), w: e.Weight})
	b.link(len(b.ents)-1, e.Group, e.Key)
	b.sorted = false
}

// bytes is the memory the buffer holds.
func (b *buffer) bytes() int64 {
	return int64(len(b.arena)) + int64(len(b.ents))*16 + b.indexBytes()
}

// tripleBytes is how much of the arena an entry takes: the two lengths and
// the key group cost at most three bytes each as varints.
func tripleBytes(e Entry) int { return len(e.Key) + len(e.Row) + 9 }

// len is the number of records; after prepare, of distinct triples.
func (b *buffer) len() int { return len(b.ents) }

// at returns record i. The strings share the arena.
func (b *buffer) at(i int) Entry {
	g, key, row, _, err := decodeTriple(b.arena, int(b.ents[i].off))
	if err != nil {
		panic("spine: corrupt write buffer: " + err.Error())
	}
	return Entry{Group: g, Key: key, Row: row, Weight: b.ents[i].w}
}

// cmpAt orders two records by their triples.
func (b *buffer) cmpAt(x, y uint32) int {
	if x == y {
		return 0
	}
	ag, ak, ar, _, err := decodeTriple(b.arena, int(x))
	if err != nil {
		panic("spine: corrupt write buffer: " + err.Error())
	}
	bg, bk, br, _, err := decodeTriple(b.arena, int(y))
	if err != nil {
		panic("spine: corrupt write buffer: " + err.Error())
	}
	return compare(Entry{Group: ag, Key: ak, Row: ar}, Entry{Group: bg, Key: bk, Row: br})
}

// prepare sorts the records by triple and adds the weights of equal
// triples, dropping those that reach zero. It is Z-set consolidation of the
// in-memory part. The result does not depend on the order the sort happens
// to put equal triples in, because addition does not, so the buffer is the
// same whatever GOMAXPROCS is.
func (b *buffer) prepare() {
	if b.sorted {
		return
	}
	slices.SortFunc(b.ents, func(x, y bufEntry) int { return b.cmpAt(x.off, y.off) })
	n := 0
	for i := 0; i < len(b.ents); {
		sum := b.ents[i].w
		j := i + 1
		for j < len(b.ents) && b.cmpAt(b.ents[i].off, b.ents[j].off) == 0 {
			sum += b.ents[j].w
			j++
		}
		if sum != 0 {
			b.ents[n] = bufEntry{off: b.ents[i].off, w: sum}
			n++
		}
		i = j
	}
	b.ents = b.ents[:n]
	b.sorted = true
	b.reindex()
}

// search returns the index of the first record at or after (g, key).
// prepare must have been called.
func (b *buffer) search(g uint16, key string) int {
	return sort.Search(len(b.ents), func(i int) bool {
		e := b.at(i)
		return compareGK(e.Group, e.Key, g, key) >= 0
	})
}

// lookup appends the rows of one key to dst, in no particular order: Get
// consolidates what it collects, and adding weights does not depend on the
// order. It walks the key's hash chain and never sorts, so an operator
// that reads and writes the buffer all through an epoch pays the length of
// one chain a read and not the size of the buffer.
func (b *buffer) lookup(g uint16, key string, dst []Change) []Change {
	if len(b.buckets) == 0 {
		return dst
	}
	for slot := b.buckets[b.bucketOf(g, key)]; slot != 0; slot = b.ents[slot-1].next {
		e := b.at(int(slot) - 1)
		if compareGK(e.Group, e.Key, g, key) != 0 {
			continue
		}
		dst = append(dst, Change{Row: e.Row, Weight: e.Weight})
	}
	return dst
}

// reset empties the buffer and keeps its memory, so a steady stream of
// changes allocates nothing after the first reservation. Strings handed
// out before a reset must not be read afterwards; Get copies for that
// reason.
func (b *buffer) reset() {
	b.arena = b.arena[:0]
	b.ents = b.ents[:0]
	clear(b.buckets)
	b.sorted = true
}

// bufSource reads a prepared buffer in order, within a key-group range.
type bufSource struct {
	b   *buffer
	i   int
	hi  uint16
	e   Entry
	fin bool
}

// newBufSource reads the records of groups lo..hi. prepare must have run.
func newBufSource(b *buffer, lo, hi uint16) *bufSource {
	return &bufSource{b: b, i: b.search(lo, ""), hi: hi}
}

func (s *bufSource) next() bool {
	if s.fin || s.i >= s.b.len() {
		return false
	}
	s.e = s.b.at(s.i)
	s.i++
	if s.e.Group > s.hi {
		s.fin = true
		return false
	}
	return true
}

func (s *bufSource) cur() Entry   { return s.e }
func (s *bufSource) err() error   { return nil }
func (s *bufSource) close() error { return nil }

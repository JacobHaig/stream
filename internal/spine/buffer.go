package spine

import (
	"slices"
	"sort"
)

// bufEntry is one buffered change: the offset of its triple in the arena,
// and its weight. It holds no pointer, so a buffer of millions of changes
// costs the collector two slice headers.
type bufEntry struct {
	off uint32
	w   int64
}

// buffer is the in-memory part of a spine: an append-only byte arena of
// triples and a slice of (offset, weight) records. It is unsorted while
// changes arrive and is sorted and consolidated once, by prepare, before it
// is read or written. That is the shape the plan asks for: an epoch's
// touched keys are sorted once per epoch, not kept in a tree.
type buffer struct {
	arena  []byte
	ents   []bufEntry
	sorted bool

	// arenaCap and entsCap are the reservations: both slices are
	// allocated once at these sizes and never grow, so the buffer costs
	// the budget and not the two or three times the budget that append's
	// doubling would cost at the moment it reallocates. full reports when
	// one of them is about to be exceeded, and the spine flushes first.
	arenaCap int
	entsCap  int
}

// reserve allocates the buffer at a byte budget, once. Three quarters go
// to the triples and a quarter to the records, which suits entries of
// about forty-eight bytes or more; smaller entries flush on the record
// count instead, and still inside the budget.
func (b *buffer) reserve(budget int64) {
	b.arenaCap = max(1<<12, int(budget*3/4))
	b.entsCap = max(64, int(budget/4)/16)
	b.arena = make([]byte, 0, b.arenaCap)
	b.ents = make([]bufEntry, 0, b.entsCap)
	b.sorted = true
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
	b.sorted = false
}

// bytes is the memory the buffer holds.
func (b *buffer) bytes() int64 { return int64(len(b.arena)) + int64(len(b.ents))*16 }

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
}

// search returns the index of the first record at or after (g, key).
// prepare must have been called.
func (b *buffer) search(g uint16, key string) int {
	return sort.Search(len(b.ents), func(i int) bool {
		e := b.at(i)
		return compareGK(e.Group, e.Key, g, key) >= 0
	})
}

// lookup appends the rows of one key to dst.
func (b *buffer) lookup(g uint16, key string, dst []Change) []Change {
	b.prepare()
	for i := b.search(g, key); i < len(b.ents); i++ {
		e := b.at(i)
		if compareGK(e.Group, e.Key, g, key) != 0 {
			break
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

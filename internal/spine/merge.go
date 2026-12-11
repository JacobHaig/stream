package spine

import (
	"errors"
	"unsafe"
)

// source yields entries of one run or of the write buffer, in
// (group, key, row) order, each triple at most once. The entry cur returns
// shares the source's memory and is valid only until the next call to
// next: a run's scan reuses one block buffer rather than handing the
// collector a run's worth of garbage.
type source interface {
	next() bool
	cur() Entry
	err() error
	close() error
}

// merger merges sorted sources as Z-set addition: the weights of equal
// triples are added, and a triple whose sum is zero is not yielded. That is
// the whole of compaction, and it is why a compacted spine holds the same
// Z-set as the runs it replaced.
//
// The sources are few (one per run of each level plus the write buffer), so
// the smallest head is found by a scan over them rather than through a
// heap. A heap wins only above about sixteen sources.
//
// The triple being merged is copied into the merger's own arena before
// any source advances. The sources it is read from reuse their block
// buffers, so the smallest head stops being readable the moment the source
// holding it steps to its next block, and that is in the middle of adding
// the weights of the equal triples. The arena is one allocation that
// settles at the largest triple merged, and the entry cur returns lives in
// it until the next call to next.
type merger struct {
	srcs  []source
	live  []bool
	arena []byte
	held  Entry
	merr  error
}

func newMerger(srcs []source) *merger {
	merge := &merger{srcs: srcs, live: make([]bool, len(srcs))}
	for i, src := range srcs {
		merge.live[i] = src.next()
		merge.keep(src)
	}
	return merge
}

func (merge *merger) keep(src source) {
	if err := src.err(); err != nil && merge.merr == nil {
		merge.merr = err
	}
}

// next sets the merged entry and reports whether there is one.
func (merge *merger) next() bool {
	for merge.merr == nil {
		least := -1
		for i, ok := range merge.live {
			if !ok {
				continue
			}
			if least < 0 || compare(merge.srcs[i].cur(), merge.srcs[least].cur()) < 0 {
				least = i
			}
		}
		if least < 0 {
			return false
		}
		want := merge.hold(merge.srcs[least].cur())
		sum := int64(0)
		for i, ok := range merge.live {
			if !ok {
				continue
			}
			for merge.live[i] && compare(merge.srcs[i].cur(), want) == 0 {
				sum += merge.srcs[i].cur().Weight
				merge.live[i] = merge.srcs[i].next()
				merge.keep(merge.srcs[i])
			}
		}
		if sum != 0 {
			merge.held = Entry{Group: want.Group, Key: want.Key, Row: want.Row, Weight: sum}
			return true
		}
	}
	return false
}

// hold copies an entry's key and row into the merger's arena, so the entry
// survives the sources it was read from moving on. The copy is into the
// same arena every time and the strings share it, so merging ten million
// entries allocates once and leaves the collector nothing to walk.
func (merge *merger) hold(entry Entry) Entry {
	need := len(entry.Key) + len(entry.Row)
	if cap(merge.arena) < need {
		merge.arena = make([]byte, need)
	}
	held := append(merge.arena[:0], entry.Key...)
	held = append(held, entry.Row...)
	out := Entry{Group: entry.Group, Weight: entry.Weight}
	if len(entry.Key) > 0 {
		out.Key = unsafe.String(&held[0], len(entry.Key))
	}
	if len(entry.Row) > 0 {
		out.Row = unsafe.String(&held[len(entry.Key)], len(entry.Row))
	}
	return out
}

func (merge *merger) cur() Entry { return merge.held }
func (merge *merger) err() error { return merge.merr }

func (merge *merger) close() error {
	var errs []error
	for _, src := range merge.srcs {
		errs = append(errs, src.close())
	}
	return errors.Join(errs...)
}

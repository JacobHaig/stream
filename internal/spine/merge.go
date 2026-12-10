package spine

import "errors"

// source yields entries of one run or of the write buffer, in
// (group, key, row) order, each triple at most once.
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
type merger struct {
	srcs []source
	live []bool
	e    Entry
	merr error
}

func newMerger(srcs []source) *merger {
	m := &merger{srcs: srcs, live: make([]bool, len(srcs))}
	for i, s := range srcs {
		m.live[i] = s.next()
		m.keep(s)
	}
	return m
}

func (m *merger) keep(s source) {
	if err := s.err(); err != nil && m.merr == nil {
		m.merr = err
	}
}

// next sets the merged entry and reports whether there is one.
func (m *merger) next() bool {
	for m.merr == nil {
		least := -1
		for i, ok := range m.live {
			if !ok {
				continue
			}
			if least < 0 || compare(m.srcs[i].cur(), m.srcs[least].cur()) < 0 {
				least = i
			}
		}
		if least < 0 {
			return false
		}
		want := m.srcs[least].cur()
		sum := int64(0)
		for i, ok := range m.live {
			if !ok {
				continue
			}
			for m.live[i] && compare(m.srcs[i].cur(), want) == 0 {
				sum += m.srcs[i].cur().Weight
				m.live[i] = m.srcs[i].next()
				m.keep(m.srcs[i])
			}
		}
		if sum != 0 {
			m.e = Entry{Group: want.Group, Key: want.Key, Row: want.Row, Weight: sum}
			return true
		}
	}
	return false
}

func (m *merger) cur() Entry { return m.e }
func (m *merger) err() error { return m.merr }

func (m *merger) close() error {
	var errs []error
	for _, s := range m.srcs {
		errs = append(errs, s.close())
	}
	return errors.Join(errs...)
}

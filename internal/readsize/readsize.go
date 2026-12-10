// Package readsize remembers how many bytes a source's last read covered.
//
// The engine records the bytes an epoch read per source in its event log,
// so a dashboard in another process can see that an epoch was slow because
// it read a lot, not because the work was hard. A source knows that number
// while it reads: it has already decoded its offsets and has the list of
// files or commits the range covers, so the sum is one pass over a slice
// that is in hand. Working it out from the outside instead would mean
// decoding both offsets again, which cost about 330 µs for an offset of a
// thousand files against 0.8 µs for the ask (bench/cmd/metricscost) — far more than the number is
// worth.
//
// So a source records it, and the engine asks for it afterwards through an
// optional method:
//
//	ReadBytes(from, to []byte) (int64, bool)
//
// The record is keyed by the range, so a source given to two pipelines
// never reports the other one's read.
package readsize

import (
	"bytes"
	"sync"
)

// Last holds the bytes of one source's last read. Its zero value is ready
// to use. Embed it in a source and call Record at the end of a read.
type Last struct {
	mu       sync.Mutex
	from, to []byte
	bytes    int64
	ok       bool
}

// Record stores that a read of (from, to] covered n bytes.
func (l *Last) Record(from, to []byte, n int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.from, l.to, l.bytes, l.ok = bytes.Clone(from), bytes.Clone(to), n, true
}

// ReadBytes returns the bytes of the last read of (from, to]. ok is false
// when the last read was of some other range, or when there was none.
func (l *Last) ReadBytes(from, to []byte) (int64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.ok || !bytes.Equal(l.from, from) || !bytes.Equal(l.to, to) {
		return 0, false
	}
	return l.bytes, true
}

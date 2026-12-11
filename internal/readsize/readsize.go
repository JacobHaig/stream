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
//	ReadBytes(from, end []byte) (int64, bool)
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
	mutex     sync.Mutex
	from, end []byte
	bytes     int64
	recorded  bool
}

// Record stores that a read of (from, end] covered byteCount bytes.
func (last *Last) Record(from, end []byte, byteCount int64) {
	last.mutex.Lock()
	defer last.mutex.Unlock()
	last.from, last.end, last.bytes, last.recorded = bytes.Clone(from), bytes.Clone(end), byteCount, true
}

// ReadBytes returns the bytes of the last read of (from, end]. ok is false
// when the last read was of some other range, or when there was none.
func (last *Last) ReadBytes(from, end []byte) (int64, bool) {
	last.mutex.Lock()
	defer last.mutex.Unlock()
	if !last.recorded || !bytes.Equal(last.from, from) || !bytes.Equal(last.end, end) {
		return 0, false
	}
	return last.bytes, true
}

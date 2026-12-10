package files

import (
	"sync/atomic"
	"time"
)

// The engine reports the time of an epoch in five steps (plan, read,
// compute, write, checkpoint), but a file source does three different
// things inside those steps, and they do not line up with them: it lists
// the folder, it fetches each file's bytes, and it decodes them. Worse,
// for a Rows source most of that work happens in Latest, which the engine
// counts as planning, not as reading.
//
// Timings is how a harness gets the real split. It is off by default and
// costs nothing when off: each site loads one atomic pointer, sees nil,
// and takes no clock reading.

// Timings adds up what file sources spend inside. Turn it on with
// MeasureInto and read it with the methods below; all of them are safe to
// call from several goroutines, which is needed because an epoch's files
// are fetched and decoded in parallel.
//
// The totals are the sum over goroutines, so for a span that ran in
// parallel they can be larger than the wall-clock time it took. That is
// what makes them useful: a fetch total above the wall time of the epoch
// is proof that fetching overlapped.
//
// One warning about small files. Each span is one pair of time.Now
// readings, and on Windows that clock ticks about every half a
// millisecond, far longer than it takes to read a 50-byte file. Such a
// span reads as 0 or as one whole tick, never as its real length. The sum
// over many spans is still right on average, because the clock ticks
// independently of the work, so a span of length d under a tick of T
// reads as T with probability d/T. Trust these figures over thousands of
// files, not over a handful.
type Timings struct {
	listNS, listCalls, listEntries    atomic.Int64
	fetchNS, fetchCalls, fetchBytes   atomic.Int64
	decNS, decCalls, decBytes         atomic.Int64
	offsetNS, offsetCalls, offsetSize atomic.Int64
}

// meter is the Timings that sources add to, or nil when measuring is off.
var meter atomic.Pointer[Timings]

// MeasureInto makes every file source in this process add what it spends
// to t, until MeasureInto(nil) turns measuring off again. It is meant for
// the harnesses in bench/, not for production: the totals are
// process-wide, so they are one run's only while one pipeline runs at a
// time.
func MeasureInto(t *Timings) { meter.Store(t) }

// List returns the time spent listing the folder, the number of listings,
// and the number of entries they yielded. An entry is one object the
// backend reported, whether or not the source went on to read it, so for
// a folder of 100k files that is already read, a listing still yields
// 100k entries.
func (t *Timings) List() (time.Duration, int64, int64) {
	return time.Duration(t.listNS.Load()), t.listCalls.Load(), t.listEntries.Load()
}

// Fetch returns the time spent getting file bytes from the backend (the
// stat that checks the file still matches its offset entry, the open and
// the read), the number of files fetched, and their bytes.
func (t *Timings) Fetch() (time.Duration, int64, int64) {
	return time.Duration(t.fetchNS.Load()), t.fetchCalls.Load(), t.fetchBytes.Load()
}

// Decode returns the time spent turning file bytes into rows, the number
// of decodes (a file, or one part of a large file, and again for each
// retry after a schema change or a skipped record), and the bytes decoded.
func (t *Timings) Decode() (time.Duration, int64, int64) {
	return time.Duration(t.decNS.Load()), t.decCalls.Load(), t.decBytes.Load()
}

// Offset returns the time spent encoding and decoding the source's
// offset and keeping it sorted, the number of those operations, and the
// bytes of offset JSON they went through. The offset lists every file
// processed so far, so for a source that reads many files over many
// epochs these figures grow with the square of the file count.
func (t *Timings) Offset() (time.Duration, int64, int64) {
	return time.Duration(t.offsetNS.Load()), t.offsetCalls.Load(), t.offsetSize.Load()
}

// Reset sets every total back to zero.
func (t *Timings) Reset() {
	for _, c := range [...]*atomic.Int64{&t.listNS, &t.listCalls, &t.listEntries,
		&t.fetchNS, &t.fetchCalls, &t.fetchBytes, &t.decNS, &t.decCalls, &t.decBytes,
		&t.offsetNS, &t.offsetCalls, &t.offsetSize} {
		c.Store(0)
	}
}

// measuring returns the Timings to add to and the time now, or nil and
// the zero time when measuring is off. The add* methods below ignore a
// nil Timings, so a measured site is two extra lines and one atomic load.
func measuring() (*Timings, time.Time) {
	t := meter.Load()
	if t == nil {
		return nil, time.Time{}
	}
	return t, time.Now()
}

func (t *Timings) addList(at time.Time, entries int64) {
	if t == nil {
		return
	}
	t.listNS.Add(int64(time.Since(at)))
	t.listCalls.Add(1)
	t.listEntries.Add(entries)
}

func (t *Timings) addFetch(at time.Time, bytes int64) {
	if t == nil {
		return
	}
	t.fetchNS.Add(int64(time.Since(at)))
	t.fetchCalls.Add(1)
	t.fetchBytes.Add(bytes)
}

func (t *Timings) addDecode(at time.Time, bytes int64) {
	if t == nil {
		return
	}
	t.decNS.Add(int64(time.Since(at)))
	t.decCalls.Add(1)
	t.decBytes.Add(bytes)
}

func (t *Timings) addOffset(at time.Time, bytes int64) {
	if t == nil {
		return
	}
	t.offsetNS.Add(int64(time.Since(at)))
	t.offsetCalls.Add(1)
	t.offsetSize.Add(bytes)
}

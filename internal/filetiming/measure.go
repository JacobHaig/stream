// Package filetiming measures file source work for benchmark harnesses.
package filetiming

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
// to timings, until MeasureInto(nil) turns measuring off again. It is meant for
// the harnesses in bench/, not for production: the totals are
// process-wide, so they are one run's only while one pipeline runs at a
// time.
func MeasureInto(timings *Timings) { meter.Store(timings) }

// List returns the time spent listing the folder, the number of listings,
// and the number of entries they yielded. An entry is one object the
// backend reported, whether or not the source went on to read it, so for
// a folder of 100k files that is already read, a listing still yields
// 100k entries.
func (timings *Timings) List() (time.Duration, int64, int64) {
	return time.Duration(timings.listNS.Load()), timings.listCalls.Load(), timings.listEntries.Load()
}

// Fetch returns the time spent getting file bytes from the backend (the
// stat that checks the file still matches its offset entry, the open and
// the read), the number of files fetched, and their bytes.
func (timings *Timings) Fetch() (time.Duration, int64, int64) {
	return time.Duration(timings.fetchNS.Load()), timings.fetchCalls.Load(), timings.fetchBytes.Load()
}

// Decode returns the time spent turning file bytes into rows, the number
// of decodes (a file, or one part of a large file, and again for each
// retry after a schema change or a skipped record), and the bytes decoded.
func (timings *Timings) Decode() (time.Duration, int64, int64) {
	return time.Duration(timings.decNS.Load()), timings.decCalls.Load(), timings.decBytes.Load()
}

// Offset returns the time spent encoding and decoding the source's
// offset, keeping it sorted, and reading and writing the segments of its
// read set; the number of those operations; and the bytes they went
// through. The offset is the size of an epoch or two whatever the
// history, so these figures do not grow with the number of files read.
func (timings *Timings) Offset() (time.Duration, int64, int64) {
	return time.Duration(timings.offsetNS.Load()), timings.offsetCalls.Load(), timings.offsetSize.Load()
}

// Reset sets every total back to zero.
func (timings *Timings) Reset() {
	for _, total := range [...]*atomic.Int64{&timings.listNS, &timings.listCalls, &timings.listEntries,
		&timings.fetchNS, &timings.fetchCalls, &timings.fetchBytes, &timings.decNS, &timings.decCalls, &timings.decBytes,
		&timings.offsetNS, &timings.offsetCalls, &timings.offsetSize} {
		total.Store(0)
	}
}

// Start returns the Timings to add to and the time now, or nil and
// the zero time when measuring is off. The Add methods below ignore a
// nil Timings, so a measured site is two extra lines and one atomic load.
func Start() (*Timings, time.Time) {
	timings := meter.Load()
	if timings == nil {
		return nil, time.Time{}
	}
	return timings, time.Now()
}

// AddList records the elapsed time and entries listed.
func (timings *Timings) AddList(started time.Time, entries int64) {
	if timings == nil {
		return
	}
	timings.listNS.Add(int64(time.Since(started)))
	timings.listCalls.Add(1)
	timings.listEntries.Add(entries)
}

// AddFetch records the elapsed time and bytes fetched.
func (timings *Timings) AddFetch(started time.Time, bytes int64) {
	if timings == nil {
		return
	}
	timings.fetchNS.Add(int64(time.Since(started)))
	timings.fetchCalls.Add(1)
	timings.fetchBytes.Add(bytes)
}

// AddDecode records the elapsed time and bytes decoded.
func (timings *Timings) AddDecode(started time.Time, bytes int64) {
	if timings == nil {
		return
	}
	timings.decNS.Add(int64(time.Since(started)))
	timings.decCalls.Add(1)
	timings.decBytes.Add(bytes)
}

// AddOffset records the elapsed time and offset bytes processed.
func (timings *Timings) AddOffset(started time.Time, bytes int64) {
	if timings == nil {
		return
	}
	timings.offsetNS.Add(int64(time.Since(started)))
	timings.offsetCalls.Add(1)
	timings.offsetSize.Add(bytes)
}

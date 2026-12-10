package files

import "sync"

// SkipStats is what the bad-record policy (SkipBadRecords) dropped, as the
// source last saw it. The zero value says nothing was dropped.
type SkipStats struct {
	// Epoch is the number of records skipped by the epoch the source
	// decoded last. An epoch that read no file leaves it as it was.
	Epoch int64
	// Total is the number of records skipped since the source was made.
	// An epoch decoded more than once (Read after Latest, or a replay
	// after a crash) counts once, not once per decode.
	Total int64
	// Last is the record skipped most recently, nil when none was.
	Last *BadRecordError
}

// SkipReporter reports the records a source dropped under SkipBadRecords.
// The sources of this package implement it:
//
//	if r, ok := src.(files.SkipReporter); ok && r.Skipped().Total > 0 {
//		// records were dropped
//	}
//
// It is how a dropped record is noticed when SkipBadRecords is given no
// callback: the count is always kept, so data never leaves the source
// without a number to show for it.
type SkipReporter interface {
	Skipped() SkipStats
}

// skipTally counts the records a source dropped. A source is read by
// whoever holds it and written by the goroutine that decodes an epoch and
// by the one that decodes the next epoch ahead, so the tally locks.
//
// An epoch is named by the offset it ends at. Decoding the same epoch again
// replaces its count instead of adding a second one, so a replay after a
// crash, or Read after Latest, does not inflate the total.
type skipTally struct {
	mu    sync.Mutex
	epoch string          // the offset the counted epoch ends at
	count int64           // the records that epoch dropped
	total int64           // the records dropped since the source was made
	last  *BadRecordError // the record dropped most recently
}

// record states that the epoch ending at offset to dropped n records, the
// last of them last (nil for none).
func (t *skipTally) record(to []byte, n int64, last *BadRecordError) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if key := string(to); key != t.epoch {
		t.epoch, t.count = key, 0
	}
	t.total += n - t.count
	t.count = n
	if last != nil {
		t.last = last
	}
}

func (t *skipTally) stats() SkipStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	return SkipStats{Epoch: t.count, Total: t.total, Last: t.last}
}

// skipCounter counts the records of one epoch on their way to the
// SkipBadRecords callback. The records of an epoch are handed over in file
// order from one goroutine (see decodeOrdered), so this needs no lock.
type skipCounter struct {
	on   func(*BadRecordError) // the SkipBadRecords callback, may be nil
	n    int64
	last *BadRecordError
}

func (c *skipCounter) add(bad *BadRecordError) {
	c.n, c.last = c.n+1, bad
	if c.on != nil {
		c.on(bad)
	}
}

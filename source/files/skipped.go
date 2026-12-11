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
	mutex sync.Mutex
	epoch string          // the offset the counted epoch ends at
	count int64           // the records that epoch dropped
	total int64           // the records dropped since the source was made
	last  *BadRecordError // the record dropped most recently
}

// record states that the epoch ending at offset to dropped n records, the
// last of them last (nil for none).
func (tally *skipTally) record(offset []byte, dropped int64, last *BadRecordError) {
	tally.mutex.Lock()
	defer tally.mutex.Unlock()
	if key := string(offset); key != tally.epoch {
		tally.epoch, tally.count = key, 0
	}
	tally.total += dropped - tally.count
	tally.count = dropped
	if last != nil {
		tally.last = last
	}
}

func (tally *skipTally) stats() SkipStats {
	tally.mutex.Lock()
	defer tally.mutex.Unlock()
	return SkipStats{Epoch: tally.count, Total: tally.total, Last: tally.last}
}

// skipCounter counts the records of one epoch on their way to the
// SkipBadRecords callback. The records of an epoch are handed over in file
// order from one goroutine (see decodeOrdered), so this needs no lock.
type skipCounter struct {
	onSkip  func(*BadRecordError) // the SkipBadRecords callback, may be nil
	dropped int64
	last    *BadRecordError
}

func (counter *skipCounter) add(bad *BadRecordError) {
	counter.dropped, counter.last = counter.dropped+1, bad
	if counter.onSkip != nil {
		counter.onSkip(bad)
	}
}

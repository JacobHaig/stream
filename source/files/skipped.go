package files

import (
	"context"
	"sync"

	"github.com/uhstray-io/stream/internal/ingeststats"
)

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
	// Segments and Files count the chunks and whole files a permissive
	// ingestion left out (SkipSegment, SkipFile), since the source was
	// made. Unlike Epoch and Total they are not reset or replaced when an
	// epoch is decoded again, so they say how much work was passed over,
	// not how much of the last epoch was.
	Segments int64
	Files    int64
	// Retries is how often the source read a chunk or a file again after
	// it failed, since the source was made.
	Retries int64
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

	// Counters that only rise: they count work the source passed over or
	// redid, which an epoch decoded twice does not undo.
	segments int64
	files    int64
	retries  int64
}

// retried counts one read of a chunk or a file that followed a failure.
func (tally *skipTally) retried() {
	tally.mutex.Lock()
	defer tally.mutex.Unlock()
	tally.retries++
}

// dropped counts one chunk or whole file a permissive ingestion left out.
// A single record is counted by record, through the epoch's tally.
func (tally *skipTally) dropped(unit SkipMode) {
	tally.mutex.Lock()
	defer tally.mutex.Unlock()
	switch unit {
	case SkipSegment:
		tally.segments++
	case SkipFile:
		tally.files++
	}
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
	return SkipStats{Epoch: tally.count, Total: tally.total, Last: tally.last,
		Segments: tally.segments, Files: tally.files, Retries: tally.retries}
}

// skipCounter counts the records of one epoch on their way to the
// SkipBadRecords callback. The records of an epoch are handed over in file
// order from one goroutine (see decodeOrdered), so this needs no lock.
type skipCounter struct {
	counts *ingeststats.Counts
	onSkip func(*BadRecordError) // the SkipBadRecords callback, may be nil
	// quarantine, when set, takes every skipped record as well. It is
	// called from this goroutine, and the first error it gives is kept
	// here and fails the epoch: a record that was meant to be quarantined
	// and was not is data lost without a trace.
	quarantine func(*BadRecordError) error
	dropped    int64
	last       *BadRecordError
	err        error
}

func (counter *skipCounter) add(bad *BadRecordError) {
	if counter.counts != nil {
		counter.counts.Records.Add(1)
	}
	counter.dropped, counter.last = counter.dropped+1, bad
	if counter.onSkip != nil {
		counter.onSkip(bad)
	}
	if counter.quarantine != nil && counter.err == nil {
		counter.err = counter.quarantine(bad)
	}
}

// reportRecordsTo makes the counter hand every skipped record to the
// source's quarantine as well, when it has one.
func (counter *skipCounter) reportRecordsTo(ctx context.Context, cfg config, tally *skipTally, source string) {
	counter.counts = ingeststats.From(ctx)
	if cfg.quarantine == nil {
		return
	}
	counter.quarantine = func(bad *BadRecordError) error {
		return reportSkipped(ctx, cfg, tally, &SkippedInput{Source: source, File: bad.File,
			Unit: SkipRecord, Line: bad.Line, Err: bad.Err})
	}
}

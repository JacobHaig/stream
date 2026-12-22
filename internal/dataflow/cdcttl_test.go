package dataflow

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// A plain SCD type 1 table with a watermark on its sequence and a time to
// live for its tombstones (ADR-0061): a tombstone goes at the first of
// the two bounds. The events are those of cdcmerge_test.go.

// ttlRun is a plain SCD type 1 stage behind a real watermark node, with a
// time to live for its tombstones when ttl is not nil.
type ttlRun struct {
	mark  *Watermark
	node  *WatermarkNode[row.Row]
	stage *scd1[row.Row, row.Row]
}

func newTTLRun(ttl *StateTTL, delay int64) *ttlRun {
	mark := &Watermark{}
	stage := BoundedSCD1Stage(firstCol, mergeSeq, mergeDeletes, ttl, mark.Load).(*scd1[row.Row, row.Row])
	return &ttlRun{mark: mark, node: NewWatermark(0, mark, seqTime, delay), stage: stage}
}

// step runs one epoch through the watermark node and the stage.
func (run *ttlRun) step(t *testing.T, batch zset.Batch[row.Row]) zset.Batch[row.Row] {
	t.Helper()
	admitted, err := run.node.Step(t.Context(), []any{batch})
	if err != nil {
		t.Fatal(err)
	}
	out, err := run.stage.step(admitted.(zset.Batch[row.Row]))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// changeLines returns the changes of a step as text, in their order.
func changeLines(batch zset.Batch[row.Row]) []string {
	lines := make([]string, len(batch))
	for index, change := range batch {
		lines[index] = change.Row.String() + " " + row.Int(change.Weight).String()
	}
	return lines
}

// tombstones returns the tombstones a plain SCD type 1 stage holds.
func tombstones(stage *scd1[row.Row, row.Row]) int {
	count := 0
	for shard := range stage.state {
		for entry := range stage.state[shard].entries() {
			if !entry.value.gone && entry.value.Deleted {
				count++
			}
		}
	}
	return count
}

// checkTTLBound checks the state of a run with both bounds: no tombstone
// below the watermark, and a last touch for each tombstone and for
// nothing else.
func (run *ttlRun) checkTTLBound(t *testing.T) {
	t.Helper()
	floor, known := run.mark.Load()
	for shard := range run.stage.state {
		kept := 0
		for entry := range run.stage.state[shard].entries() {
			value := entry.value
			if value.gone || !value.Deleted {
				continue
			}
			kept++
			if known && value.Seq < floor {
				t.Fatalf("key %s keeps its tombstone %d below the watermark %d", entry.key, value.Seq, floor)
			}
			if _, touched := run.stage.touches[shard][entry.key]; !touched {
				t.Fatalf("tombstone %s has no last touch", entry.key)
			}
		}
		if len(run.stage.touches[shard]) != kept {
			t.Fatalf("shard %d: %d last touches for %d tombstones", shard, len(run.stage.touches[shard]), kept)
		}
	}
}

// TestWatermarkedTTLMatchesTTLOnly is the brute-force test of a watermark
// and a time to live on one table. Over random events with late ones, a
// watermark moving at the end of each epoch, a clock for the time to live
// (its own, or the watermark itself, as for a TIMESTAMP sequence), and
// saves and restores (full or delta) now and then as after a crash, every
// epoch's changes equal those of the stage with only the time to live,
// fed the events the watermark rules admit. After every epoch no
// tombstone is below the watermark, and the stage holds no more
// tombstones than that one. Over the rounds, the time to live must drop
// tombstones the watermark keeps and change the table, and the watermark
// must drop tombstones the time to live keeps: the test would not see a
// bound that did nothing.
func TestWatermarkedTTLMatchesTTLOnly(t *testing.T) {
	rng := rand.New(rand.NewPCG(61, 67))
	ttlMattered, ttlDropped, watermarkMattered := 0, 0, 0
	for round := range 2000 {
		batches := randomTimedBatches(rng)
		// A long delay now and then leaves room for the time to live to
		// pass a tombstone the watermark keeps.
		delay := int64(rng.IntN(6))
		if rng.IntN(2) == 0 {
			delay += 10
		}
		admitted := admitByRule(batches, delay)
		ownClock := rng.IntN(2) == 0
		// The clock of the time to live, when it is not the watermark: it
		// starts unknown now and then, and never goes back.
		var clockAt int64
		clockKnown := false
		var run *ttlRun
		clock := func() (int64, bool) {
			if ownClock {
				return run.mark.Load()
			}
			return clockAt, clockKnown
		}
		ttl := &StateTTL{Now: clock, Length: 1 + rng.Int64N(6)}
		run = newTTLRun(ttl, delay)
		// The reference has only the time to live; the other only the
		// watermark, to see when the time to live changes the table.
		reference := SCD1Stage(firstCol, mergeSeq, mergeDeletes, ttl).(*scd1[row.Row, row.Row])
		markOnly := newTTLRun(nil, delay)
		crashes := rng.Uint64()
		var full, mark []byte
		var deltas [][]byte
		for index, batch := range batches {
			if !ownClock && (clockKnown || rng.IntN(3) > 0) {
				clockAt += rng.Int64N(8)
				clockKnown = true
			}
			got := changeLines(run.step(t, batch))
			want, err := reference.step(admitted[index])
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, changeLines(want)) {
				t.Fatalf("round %d epoch %d, delay %d, length %d, own clock %t:\n got %v\nwant %v\nbatches %v",
					round, index, delay, ttl.Length, ownClock, got, changeLines(want), batches)
			}
			if !slices.Equal(got, changeLines(markOnly.step(t, batch))) {
				ttlMattered++
			}
			run.checkTTLBound(t)
			kept, keptByTTL := tombstones(run.stage), tombstones(reference)
			if kept > keptByTTL {
				t.Fatalf("round %d epoch %d: %d tombstones, more than the %d of the time to live alone", round, index, kept, keptByTTL)
			}
			if kept < keptByTTL {
				watermarkMattered++
			}
			if kept < tombstones(markOnly.stage) {
				ttlDropped++
			}
			bits := crashes >> (2 * (index % 32)) & 3
			if bits == 0 {
				continue
			}
			var saved, savedMark bytes.Buffer
			if full == nil || bits == 1 {
				if err := run.stage.snapshot(&saved); err != nil {
					t.Fatal(err)
				}
				full, deltas = saved.Bytes(), nil
			} else {
				if err := run.stage.snapshotDelta(&saved); err != nil {
					t.Fatal(err)
				}
				deltas = append(deltas, saved.Bytes())
			}
			run.stage.clearDelta()
			if err := run.node.Snapshot(&savedMark); err != nil {
				t.Fatal(err)
			}
			mark = savedMark.Bytes()
			if bits != 3 {
				continue
			}
			run = newTTLRun(ttl, delay)
			if err := run.node.Restore(bytes.NewReader(mark)); err != nil {
				t.Fatal(err)
			}
			if err := run.stage.restore(bytes.NewReader(full)); err != nil {
				t.Fatal(err)
			}
			for _, delta := range deltas {
				if err := run.stage.restoreDelta(bytes.NewReader(delta)); err != nil {
					t.Fatal(err)
				}
			}
			run.checkTTLBound(t)
		}
	}
	if ttlMattered == 0 || ttlDropped == 0 || watermarkMattered == 0 {
		t.Fatalf("epochs in which the time to live changed the table: %d; held fewer tombstones than the watermark alone: %d; than the time to live alone: %d; want all three",
			ttlMattered, ttlDropped, watermarkMattered)
	}
	t.Logf("epochs in which the time to live changed the table: %d; held fewer tombstones than the watermark alone: %d; than the time to live alone: %d",
		ttlMattered, ttlDropped, watermarkMattered)
}

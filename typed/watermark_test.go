package typed_test

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/internal/ref"
	"github.com/uhstray-io/stream/typed/typedtest"
)

// A watermark on the sequence of a typed AUTO CDC table (ADR-0061): the
// rules of a SQL table's WATERMARK FOR on its SEQUENCE BY column
// (ADR-0051, ADR-0056), declared with typed.SequenceWatermark.

// timedEvents returns epochs of events over a few keys whose sequences
// move forward, with repeated sequences, events out of order within the
// delay, late events well behind the watermark, and deletes.
func timedEvents(rng *rand.Rand) [][]event {
	keys := 1 + rng.Int64N(5)
	epochs := make([][]event, 1+rng.IntN(12))
	now := rng.Int64N(20)
	for index := range epochs {
		now += rng.Int64N(8)
		for range rng.IntN(10) {
			seq := now - rng.Int64N(6)
			if rng.IntN(6) == 0 {
				seq = now - 5 - rng.Int64N(30) // late, most of the time
			}
			item := upsert(rng.Int64N(keys), seq, fmt.Sprintf("n%d", rng.IntN(4)))
			item.Deleted = rng.IntN(5) == 0
			epochs[index] = append(epochs[index], item)
		}
	}
	return epochs
}

// admitted returns the events of the epochs that the watermark rules
// admit, worked out apart from the pipeline, and how many of the last
// epoch's were late. An event is late when its sequence is below the
// watermark its epoch began with; at the end of an epoch the watermark
// becomes the newest sequence admitted less the delay, when that is
// higher.
func admitted(epochs [][]event, delay int64) ([]event, int64) {
	var kept []event
	var mark, late int64
	known := false
	for _, epoch := range epochs {
		late = 0
		newest, seen := int64(0), false
		for _, item := range epoch {
			if known && item.Seq < mark {
				late++
				continue
			}
			kept = append(kept, item)
			if !seen || item.Seq > newest {
				newest, seen = item.Seq, true
			}
		}
		if seen && (!known || newest-delay > mark) {
			mark, known = newest-delay, true
		}
	}
	return kept, late
}

// watermarkedTables are the AUTO CDC forms of the typed API, each with a
// watermark on its sequence delay behind; the merged ones have the merge
// rule given.
type watermarkedTables struct {
	current          typed.Stream[event]
	merged           typed.Stream[event]
	history          typed.Stream[typed.Versioned[event]]
	mergedHistory    typed.Stream[typed.Versioned[event]]
	projected        typed.Stream[customer]
	projectedHistory typed.Stream[typed.Versioned[customer]]
}

func watermarkedPipeline(source typed.Source[event], delay int64, merge func(target, source event) event) (*typed.Pipeline, watermarkedTables) {
	pipeline := typed.NewPipeline("cdc")
	read := pipeline.Read(source)
	plain := []typed.Option{typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted), typed.SequenceWatermark(delay)}
	merged := append(plain[:len(plain):len(plain)], typed.OnUpdate(merge))
	return pipeline, watermarkedTables{
		current:          pipeline.AutoCDC("current", read, plain...),
		merged:           pipeline.AutoCDC("merged", read, merged...),
		history:          pipeline.AutoCDCHistory("history", read, plain...),
		mergedHistory:    pipeline.AutoCDCHistory("merged_history", read, merged...),
		projected:        pipeline.AutoCDCAs("projected", read, toCustomer, plain...),
		projectedHistory: pipeline.AutoCDCHistoryAs("projected_history", read, toCustomer, merged...),
	}
}

// TestSequenceWatermarkProperty is the brute-force test of a watermark on
// the sequence through the typed API, for every AUTO CDC form: SCD types 1
// and 2, each plain and with an order-dependent merge rule, and their
// projections. Random events with repeated sequences, out-of-order and
// late events go in, split at random into epochs, with the watermark
// moving at the end of each. Now and then the harness is checkpointed,
// and now and then it crashes: a new harness restores the last
// checkpoint, and reads every event since as one epoch. After every epoch
// each table equals a full recompute over the events an independent
// simulation of the watermark rules admits, given the epochs as they
// ran, and each table's watermark counts that simulation's late events.
func TestSequenceWatermarkProperty(t *testing.T) {
	rng := rngFor(4242)
	crashes := 0
	for round := range 300 {
		delay := rng.Int64N(6)
		source := typedtest.NewSource[event]("events")
		pipeline, tables := watermarkedPipeline(source, delay, joinNames)
		harness := typedtest.MustNew(t, pipeline)
		var ran [][]event // the epochs as the harness ran them
		var pending []event
		checkpoint, checkpointed := typedtest.Checkpoint{}, 0
		var since []event // the events pushed since the checkpoint
		for _, epoch := range timedEvents(rng) {
			source.Insert(epoch...)
			pending = append(pending, epoch...)
			since = append(since, epoch...)
			if rng.IntN(5) == 0 {
				// A crash: the run goes on from the last checkpoint, and
				// reads the events since as one epoch.
				harness = typedtest.MustNew(t, pipeline)
				if checkpoint.State != nil {
					if err := harness.Restore(checkpoint); err != nil {
						t.Fatal(err)
					}
				}
				ran, pending = ran[:checkpointed], since
				crashes++
			}
			harness.MustStep(t)
			ran, pending = append(ran, pending), nil
			if rng.IntN(3) == 0 {
				saved, err := harness.Checkpoint()
				if err != nil {
					t.Fatal(err)
				}
				checkpoint, checkpointed, since = saved, len(ran), nil
			}
			kept, late := admitted(ran, delay)
			where := fmt.Sprintf("round %d, delay %d, after %d epochs", round, delay, len(ran))
			for _, table := range harness.Tables() {
				if got := harness.LateRows(table); got != late {
					t.Fatalf("%s: table %s counts %d late events, want %d (epochs %v)", where, table, got, late, ran)
				}
			}
			wantMerged, wantMergedHistory := mergeReference(kept, joinNames)
			wantCurrent := ref.SCD1(kept, eventID, eventSeq, eventDeleted)
			assertMultiset(t, where+" SCD1", typedtest.Contents(harness, tables.current), wantCurrent)
			assertMultiset(t, where+" SCD1 merged", typedtest.Contents(harness, tables.merged), wantMerged)
			assertMultiset(t, where+" SCD2", typedtest.Contents(harness, tables.history), ref.SCD2(kept, eventID, eventSeq, eventDeleted))
			assertMultiset(t, where+" SCD2 merged", typedtest.Contents(harness, tables.mergedHistory), wantMergedHistory)
			assertMultiset(t, where+" SCD1 projected", typedtest.Contents(harness, tables.projected), ref.Map(wantCurrent, toCustomer))
			assertMultiset(t, where+" SCD2 merged projected", typedtest.Contents(harness, tables.projectedHistory), ref.Map(wantMergedHistory, projectVersion))
		}
	}
	if crashes == 0 {
		t.Fatal("no round crashed")
	}
}

// TestSequenceWatermarkBoundsTypedState checks that the watermark bounds
// the saved state of every typed form. Over a long run in which a few
// keys are updated every epoch and a new key is written and deleted every
// epoch, the state with the watermark stays the same size, while the
// same pipeline without one grows with the run; both give the same
// tables.
func TestSequenceWatermarkBoundsTypedState(t *testing.T) {
	const keys, epochs, delay = 10, 300, 3
	boundedSource, unbounded := typedtest.NewSource[event]("events"), typedtest.NewSource[event]("events")
	// The merge rule keeps the first name, so the rows do not grow.
	keepName := func(target, source event) event {
		source.Name = target.Name
		return source
	}
	boundedPipeline, boundedTables := watermarkedPipeline(boundedSource, delay, keepName)
	unboundedPipeline := typed.NewPipeline("cdc")
	read := unboundedPipeline.Read(unbounded)
	options := []typed.Option{typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted)}
	unboundedCurrent := unboundedPipeline.AutoCDC("current", read, options...)
	unboundedHistory := unboundedPipeline.AutoCDCHistory("merged_history", read, append(options, typed.OnUpdate(keepName))...)
	boundedHarness, unboundedHarness := typedtest.MustNew(t, boundedPipeline), typedtest.MustNew(t, unboundedPipeline)
	stateSize := func(harness *typedtest.Harness) int {
		saved, err := harness.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		return len(saved.State)
	}
	var sizes []int
	for epoch := range int64(epochs) {
		var batch []event
		for key := range int64(keys) {
			batch = append(batch, upsert(key, 2*epoch, "a"), upsert(key, 2*epoch+1, "b"))
		}
		batch = append(batch, upsert(keys+epoch, 2*epoch, "new"), del(keys+epoch, 2*epoch+1))
		boundedSource.Insert(batch...)
		unbounded.Insert(batch...)
		boundedHarness.MustStep(t)
		unboundedHarness.MustStep(t)
		if epoch%100 == 99 {
			sizes = append(sizes, stateSize(boundedHarness))
		}
	}
	assertMultiset(t, "SCD1", typedtest.Contents(boundedHarness, boundedTables.current), typedtest.Contents(unboundedHarness, unboundedCurrent))
	assertMultiset(t, "SCD2 merged", typedtest.Contents(boundedHarness, boundedTables.mergedHistory), typedtest.Contents(unboundedHarness, unboundedHistory))
	if first, last := sizes[0], sizes[len(sizes)-1]; last > first+first/10 {
		t.Errorf("the state with the watermark grew from %d to %d bytes over the run (%v)", first, last, sizes)
	}
	bounded, unboundedSize := sizes[len(sizes)-1], stateSize(unboundedHarness)
	if bounded*4 > unboundedSize {
		t.Errorf("the state with the watermark (six tables) is %d bytes, and without it (two tables) %d: want it far smaller", bounded, unboundedSize)
	}
	t.Logf("state with the watermark, six tables, after 100, 200 and 300 epochs: %v bytes; without, two tables: %d bytes", sizes, unboundedSize)
}

// TestSequenceWatermarkLateEvents checks the late-event rules on a small
// case: an event below the watermark its epoch began with is dropped and
// counted, even when it would win; one at the watermark is taken.
func TestSequenceWatermarkLateEvents(t *testing.T) {
	source := typedtest.NewSource[event]("events")
	pipeline, tables := watermarkedPipeline(source, 5, joinNames)
	harness := typedtest.MustNew(t, pipeline)
	source.Insert(upsert(1, 10, "a"), del(2, 20)) // the watermark becomes 15
	harness.MustStep(t)
	source.Insert(upsert(2, 14, "late"), upsert(1, 15, "b"), upsert(3, 1, "late"))
	harness.MustStep(t)
	if late := harness.LateRows("current"); late != 2 {
		t.Errorf("%d late events, want 2", late)
	}
	assertMultiset(t, "SCD1", typedtest.Contents(harness, tables.current), map[event]int64{upsert(1, 15, "b"): 1})
	assertMultiset(t, "SCD2", typedtest.Contents(harness, tables.history), map[typed.Versioned[event]]int64{
		{Row: upsert(1, 10, "a"), ValidFrom: 10, ValidTo: 15}:   1,
		{Row: upsert(1, 15, "b"), ValidFrom: 15, Current: true}: 1,
	})
	// The delete of key 2 at 20 is below the next watermark (25): the key
	// goes, and an event at 25 makes it new.
	source.Insert(upsert(1, 30, "c"))
	harness.MustStep(t)
	source.Insert(upsert(2, 25, "back"))
	harness.MustStep(t)
	assertMultiset(t, "SCD1 after the delete went", typedtest.Contents(harness, tables.current),
		map[event]int64{upsert(1, 30, "c"): 1, upsert(2, 25, "back"): 1})
}

// TestSequenceWatermarkErrors checks where SequenceWatermark is refused.
func TestSequenceWatermarkErrors(t *testing.T) {
	cases := []struct {
		define func(*typed.Pipeline, typed.Stream[event])
		want   string
	}{
		{func(pipeline *typed.Pipeline, read typed.Stream[event]) {
			pipeline.StreamingTable("t", read, typed.SequenceWatermark(5))
		}, "SequenceWatermark applies only to AutoCDC and AutoCDCHistory tables"},
		{func(pipeline *typed.Pipeline, read typed.Stream[event]) {
			pipeline.AutoCDC("t", read, typed.Key(eventID), typed.SequenceBy(eventSeq), typed.SequenceWatermark(5), typed.SequenceWatermark(6))
		}, "SequenceWatermark is given twice"},
		{func(pipeline *typed.Pipeline, read typed.Stream[event]) {
			pipeline.AutoCDCHistory("t", read, typed.Key(eventID), typed.SequenceBy(eventSeq), typed.SequenceWatermark(-1))
		}, "SequenceWatermark(-1): the delay is negative"},
	}
	for _, test := range cases {
		pipeline := typed.NewPipeline("cdc")
		test.define(pipeline, pipeline.Read(typedtest.NewSource[event]("events")))
		if _, err := pipeline.Build(); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("got %v, want an error with %q", err, test.want)
		}
	}
}

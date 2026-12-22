package dataflow

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The events of these tests are those of cdcmerge_test.go: (key, seq,
// value, op). The watermark is on seq, read as microseconds.

func seqTime(event row.Row) (int64, bool) { return mergeSeq(event), true }

// boundedRun is a bounded merge stage behind a real watermark node, as a
// compiled pipeline has them.
type boundedRun struct {
	mark  *Watermark
	node  *WatermarkNode[row.Row]
	stage *cdcMerge[row.Row, row.Row, row.Row]
}

func newBoundedRun(merge func(target, source row.Row) row.Row, delay int64) *boundedRun {
	mark := &Watermark{}
	stage := BoundedSCD1MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeCurrent, mark.Load)
	return &boundedRun{mark: mark, node: NewWatermark(0, mark, seqTime, delay), stage: stage.(*cdcMerge[row.Row, row.Row, row.Row])}
}

// step runs one epoch: the watermark node drops the late events and moves
// the watermark, then the stage takes the rest.
func (run *boundedRun) step(t *testing.T, batch zset.Batch[row.Row]) zset.Batch[row.Row] {
	t.Helper()
	admitted, err := run.node.Step(context.Background(), []any{batch})
	if err != nil {
		t.Fatal(err)
	}
	out, err := run.stage.step(admitted.(zset.Batch[row.Row]))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// checkBound checks that the stage keeps no event below the floor of its
// last sweep, and no key with nothing in it.
func (run *boundedRun) checkBound(t *testing.T) {
	t.Helper()
	floor, known := run.mark.Load()
	if !known {
		return
	}
	for entry := range run.stage.state.entries() {
		value := entry.value
		if value.gone {
			continue
		}
		if len(value.events) > 0 && value.events[0].Seq < floor {
			t.Fatalf("key %s keeps event %d below the watermark %d", entry.key, value.events[0].Seq, floor)
		}
		if len(value.events) == 0 && !value.hasBase {
			t.Fatalf("key %s is kept with no row and no events", entry.key)
		}
	}
}

// admitByRule returns the events of each epoch that the watermark rules
// admit, worked out apart from the watermark node: an event is late when
// its time is below the watermark the epoch began with; at the end of an
// epoch the watermark becomes the newest time admitted less the delay,
// when that is higher.
func admitByRule(batches []zset.Batch[row.Row], delay int64) []zset.Batch[row.Row] {
	var mark int64
	known := false
	out := make([]zset.Batch[row.Row], len(batches))
	for index, batch := range batches {
		newest, seen := int64(0), false
		for _, change := range batch {
			seq := mergeSeq(change.Row)
			if known && seq < mark {
				continue
			}
			out[index] = append(out[index], change)
			if !seen || seq > newest {
				newest, seen = seq, true
			}
		}
		if seen && (!known || newest-delay > mark) {
			mark, known = newest-delay, true
		}
	}
	return out
}

// randomTimedBatches returns epochs of events over a few keys whose
// sequences move forward, with repeats, events out of order within the
// delay, late events well behind the watermark, NULL values and deletes.
func randomTimedBatches(rng *rand.Rand) []zset.Batch[row.Row] {
	keys := 1 + rng.IntN(5)
	epochs := 1 + rng.IntN(12)
	now := int64(rng.IntN(20))
	batches := make([]zset.Batch[row.Row], epochs)
	for epoch := range batches {
		now += int64(rng.IntN(8))
		for range rng.IntN(10) {
			seq := now - int64(rng.IntN(6))
			if rng.IntN(6) == 0 {
				seq = now - int64(5+rng.IntN(30)) // late, most of the time
			}
			value := row.Int(rng.Int64N(100))
			if rng.IntN(5) == 0 {
				value = row.Null()
			}
			event := mergeEventRow(rng.Int64N(int64(keys)), seq, value, rng.IntN(5) == 0)
			batches[epoch] = append(batches[epoch], zset.Change[row.Row]{Row: event, Weight: 1})
		}
	}
	return batches
}

// TestBoundedMergeMatchesRecompute is the brute-force test of the bounded
// stage. Over random inserts, updates, deletes and late events, with the
// watermark moving at the end of each epoch, and the stage and the
// watermark saved (in full or as a delta) and restored now and then as
// after a crash, the table equals a full recompute over the events the
// watermark rules admit, for every rule kind. After every epoch no event
// below the watermark is kept.
func TestBoundedMergeMatchesRecompute(t *testing.T) {
	for _, name := range slices.Sorted(maps.Keys(mergeRules)) {
		merge := mergeRules[name]
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(43, uint64(len(name))))
			for round := range 400 {
				batches := randomTimedBatches(rng)
				delay := int64(rng.IntN(6))
				var admitted []row.Row
				for _, batch := range admitByRule(batches, delay) {
					for _, change := range batch {
						admitted = append(admitted, change.Row)
					}
				}
				want, _ := mergeReference(admitted, merge)
				got := integrateBounded(t, merge, delay, batches, rng.Uint64())
				if !slices.Equal(got, want) {
					t.Fatalf("round %d, delay %d:\n got %v\nwant %v\nbatches %v", round, delay, got, want, batches)
				}
			}
		})
	}
}

// integrateBounded runs the batches through a bounded run and returns the
// table it leaves. After some batches (picked by the bits of crashes) it
// saves the stage and the watermark, as the engine does, and goes on with
// a new run restored from the last full snapshot and the deltas after it.
func integrateBounded(t *testing.T, merge func(target, source row.Row) row.Row, delay int64, batches []zset.Batch[row.Row], crashes uint64) []string {
	t.Helper()
	run := newBoundedRun(merge, delay)
	var full, mark []byte
	var deltas [][]byte
	table := map[row.Row]int64{}
	for index, batch := range batches {
		for _, change := range run.step(t, batch) {
			table[change.Row] += change.Weight
		}
		run.checkBound(t)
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
		run = newBoundedRun(merge, delay)
		if err := run.stage.restore(bytes.NewReader(full)); err != nil {
			t.Fatal(err)
		}
		for _, delta := range deltas {
			if err := run.stage.restoreDelta(bytes.NewReader(delta)); err != nil {
				t.Fatal(err)
			}
		}
		if err := run.node.Restore(bytes.NewReader(mark)); err != nil {
			t.Fatal(err)
		}
	}
	return tableLines(t, table)
}

// eventsKept returns the events the stage holds over all its keys.
func eventsKept(stage *cdcMerge[row.Row, row.Row, row.Row]) int {
	total := 0
	for entry := range stage.state.entries() {
		total += len(entry.value.events)
	}
	return total
}

// TestBoundedMergeStateSize checks the bound: over a long stream of
// updates and deletes, the stage keeps only the events at or above the
// watermark, so its events stay within the delay while those of the
// stage without a watermark grow with every event; a key deleted below
// the watermark is taken out; and the saved state stays small.
func TestBoundedMergeStateSize(t *testing.T) {
	const keys, epochs, delay, deleted = 100, 300, 5, 10
	merge := mergeRules["greatest"]
	bounded := newBoundedRun(merge, delay)
	unbounded := SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeCurrent).(*cdcMerge[row.Row, row.Row, row.Row])
	most := 0
	for epoch := range int64(epochs) {
		var batch zset.Batch[row.Row]
		for key := range int64(keys) {
			// Two events a key an epoch, one of them out of order, and
			// now and then a delete of one of the first keys.
			deletes := key < deleted && (epoch+key)%17 == 0
			batch = append(batch,
				zset.Change[row.Row]{Row: mergeEventRow(key, 2*epoch+1, row.Int((epoch*key)%97), false), Weight: 1},
				zset.Change[row.Row]{Row: mergeEventRow(key, 2*epoch, row.Int(epoch), deletes), Weight: 1})
		}
		if _, err := unbounded.step(batch); err != nil {
			t.Fatal(err)
		}
		bounded.step(t, batch)
		bounded.checkBound(t)
		most = max(most, eventsKept(bounded.stage))
	}
	// The watermark trails the newest sequence by the delay, so a key
	// keeps the events of about delay sequences.
	if limit := keys * (delay + 2); most > limit {
		t.Errorf("the bounded stage kept up to %d events, want at most %d", most, limit)
	}
	if kept, least := eventsKept(unbounded), (keys-deleted)*2*epochs; kept < least {
		t.Errorf("the stage without a watermark kept %d events, want at least %d (the test does not show the bound)", kept, least)
	}
	var saved bytes.Buffer
	if err := bounded.stage.snapshot(&saved); err != nil {
		t.Fatal(err)
	}
	if limit := keys * (delay + 4) * 30; saved.Len() > limit {
		t.Errorf("the bounded state takes %d bytes, want at most %d", saved.Len(), limit)
	}

	// Delete every key: once the watermark passes the deletes, the keys
	// go, and the keyTable is built again without them.
	var deletes zset.Batch[row.Row]
	for key := range int64(keys) {
		deletes = append(deletes, zset.Change[row.Row]{Row: mergeEventRow(key, 2*epochs, row.Null(), true), Weight: 1})
	}
	bounded.step(t, deletes)
	bounded.step(t, zset.Batch[row.Row]{{Row: mergeEventRow(keys, 2*epochs+2*delay, row.Int(1), false), Weight: 1}})
	if got := bounded.stage.stateSize(); got != 1 {
		t.Errorf("after the deletes the state has %d keys, want 1 (the new key)", got)
	}
	if got := bounded.stage.state.size(); got != 1 {
		t.Errorf("the keyTable holds %d places, want 1 after it is built again", got)
	}
	if bounded.stage.stateExpired() == 0 {
		t.Error("the last step let no event go")
	}
}

// TestBoundedMergeDelta checks that a delta carries the keys a watermark
// took out, so a restore from a full snapshot and the delta does not
// bring them back.
func TestBoundedMergeDelta(t *testing.T) {
	run := newBoundedRun(mergeRules["keep"], 0)
	run.step(t, mergeBatches([][]mergeStep{{{1, 1, 5, false}, {2, 1, 6, false}, {1, 2, nil, true}}})[0])
	var full bytes.Buffer
	if err := run.stage.snapshot(&full); err != nil {
		t.Fatal(err)
	}
	run.stage.clearDelta()
	run.step(t, mergeBatches([][]mergeStep{{{2, 9, 7, false}}})[0])
	if got := run.stage.stateSize(); got != 1 {
		t.Fatalf("the state has %d keys, want 1: key 1 was deleted below the watermark", got)
	}
	var delta bytes.Buffer
	if err := run.stage.snapshotDelta(&delta); err != nil {
		t.Fatal(err)
	}
	restored := newBoundedRun(mergeRules["keep"], 0)
	if err := restored.stage.restore(bytes.NewReader(full.Bytes())); err != nil {
		t.Fatal(err)
	}
	if got := restored.stage.stateSize(); got != 2 {
		t.Fatalf("the full snapshot has %d keys, want 2", got)
	}
	if err := restored.stage.restoreDelta(bytes.NewReader(delta.Bytes())); err != nil {
		t.Fatal(err)
	}
	if got := restored.stage.stateSize(); got != 1 {
		t.Fatalf("after the delta the state has %d keys, want 1", got)
	}
	// Key 1 comes back as a new row; key 2 keeps the value of its first
	// event, which the watermark folded into its row.
	out := restored.stage
	changes, err := out.step(mergeBatches([][]mergeStep{{{1, 10, 3, false}, {2, 10, 8, false}}})[0])
	if err != nil {
		t.Fatal(err)
	}
	table := map[row.Row]int64{}
	for _, change := range changes {
		table[change.Row] += change.Weight
	}
	if got, want := strings.Join(tableLines(t, table), " "), "(1, 3)"; got != want {
		t.Fatalf("changes %q, want %q (key 2 keeps 6)", got, want)
	}
}

// TestMergeRefusesOldState checks that a state of the layout before
// version 5, which has no folded row per key, is refused with
// ErrStateFormat, never read as if it had none.
func TestMergeRefusesOldState(t *testing.T) {
	stage := SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, mergeRules["keep"], mergeCurrent)
	if _, err := stage.step(mergeBatches([][]mergeStep{{{1, 1, 5, false}}})[0]); err != nil {
		t.Fatal(err)
	}
	var saved bytes.Buffer
	if err := stage.snapshot(&saved); err != nil {
		t.Fatal(err)
	}
	old := saved.Bytes()
	old[1] = 4
	for _, fresh := range []Stage[row.Row, row.Row]{
		SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, mergeRules["keep"], mergeCurrent),
		newBoundedRun(mergeRules["keep"], 0).stage,
		SCD2MergeStage(firstCol, mergeSeq, mergeDeletes, mergeRules["keep"], mergeVersion),
	} {
		err := fresh.restore(bytes.NewReader(old))
		if !errors.Is(err, ErrStateFormat) || !strings.Contains(err.Error(), "full refresh") {
			t.Errorf("restore of a version 4 state: %v, want ErrStateFormat asking for a full refresh", err)
		}
	}
}

// TestCDCGobRefusesOldState checks the gob format of the AUTO CDC stages
// of a typed table (ADR-0061), for SCD type 1, SCD type 2, and both with
// merge rules. A state in a layout before version 7 (a bare map, or the
// merge layout of version 5), and a state of another version, are
// refused with ErrStateFormat asking for a full refresh; so is a state a
// watermark bounded, read by the stage without one. Damaged bytes stay a
// decode error. The current layout restores, with a watermark or
// without, and a state no watermark bounded restores into a stage with
// one.
func TestCDCGobRefusesOldState(t *testing.T) {
	type event struct {
		Key, Seq, Value int64
		Delete          bool
	}
	key := func(item event) int64 { return item.Key }
	seq := func(item event) int64 { return item.Seq }
	deletes := func(item event) bool { return item.Delete }
	merge := func(_, source event) event { return source }
	version := func(item event, _, _ int64, _ bool) event { return item }
	mark := &Watermark{}
	stages := []struct {
		name string
		// build returns the stage, with a watermark when floor is not nil.
		build func(floor func() (int64, bool)) Stage[event, event]
		// old is a state in the layout before version 7, and other one in
		// the current layout with another version.
		old, other any
	}{
		{"scd1", func(floor func() (int64, bool)) Stage[event, event] {
			if floor != nil {
				return BoundedSCD1Stage(key, seq, deletes, nil, floor)
			}
			return SCD1Stage(key, seq, deletes, nil)
		}, map[int64]scd1Entry[event]{1: {Seq: 1, Row: event{1, 1, 5, false}}}, savedCDC[int64, scd1Entry[event]]{Version: 6}},
		{"scd2", func(floor func() (int64, bool)) Stage[event, event] {
			if floor != nil {
				return BoundedSCD2Stage(key, seq, deletes, version, floor)
			}
			return SCD2Stage(key, seq, deletes, version)
		}, map[int64][]scd2Event[event]{1: {{Seq: 1, Row: event{1, 1, 5, false}}}}, savedCDC[int64, []scd2Event[event]]{Version: 6}},
		{"scd1 merge", func(floor func() (int64, bool)) Stage[event, event] {
			if floor != nil {
				return BoundedSCD1MergeStage(key, seq, deletes, merge, func(item event) event { return item }, floor)
			}
			return SCD1MergeStage(key, seq, deletes, merge, func(item event) event { return item })
		}, map[int64][]scd2Event[event]{1: {{Seq: 1, Row: event{1, 1, 5, false}}}}, savedCDC[int64, savedMerge[event]]{Version: 6}},
		{"scd2 merge", func(floor func() (int64, bool)) Stage[event, event] {
			if floor != nil {
				return BoundedSCD2MergeStage(key, seq, deletes, merge, version, floor)
			}
			return SCD2MergeStage(key, seq, deletes, merge, version)
		}, savedCDC[int64, savedMerge[event]]{Version: 5, Keys: map[int64]savedMerge[event]{1: {Events: []scd2Event[event]{{Seq: 1}}}}},
			savedCDC[int64, savedMerge[event]]{Version: 6}},
	}
	encode := func(value any) []byte {
		var saved bytes.Buffer
		if err := encodeState(&saved, value); err != nil {
			t.Fatal(err)
		}
		return saved.Bytes()
	}
	// save runs one event through a stage and returns its saved state.
	save := func(stage Stage[event, event]) []byte {
		if _, err := stage.step(zset.Batch[event]{{Row: event{1, 1, 5, false}, Weight: 1}}); err != nil {
			t.Fatal(err)
		}
		var saved bytes.Buffer
		if err := stage.snapshot(&saved); err != nil {
			t.Fatal(err)
		}
		if isBinaryState(saved.Bytes()) {
			t.Fatal("the state of a typed table is not in the gob format")
		}
		return saved.Bytes()
	}
	for _, test := range stages {
		refused := map[string][]byte{
			"the layout before version 7": encode(test.old),
			"version 6":                   encode(test.other),
		}
		for name, saved := range refused {
			for _, floor := range []func() (int64, bool){nil, mark.Load} {
				err := test.build(floor).restore(bytes.NewReader(saved))
				if !errors.Is(err, ErrStateFormat) || !strings.Contains(err.Error(), "full refresh") {
					t.Errorf("%s: restore of %s: %v, want ErrStateFormat asking for a full refresh", test.name, name, err)
				}
			}
		}
		if err := test.build(nil).restore(bytes.NewReader([]byte{0x05, 0x01, 0x02})); err == nil || errors.Is(err, ErrStateFormat) {
			t.Errorf("%s: restore of damaged bytes: %v, want a decode error", test.name, err)
		}
		bounded, unbounded := save(test.build(mark.Load)), save(test.build(nil))
		err := test.build(nil).restore(bytes.NewReader(bounded))
		if !errors.Is(err, ErrStateFormat) || !strings.Contains(err.Error(), "declares none now") {
			t.Errorf("%s: a bounded state into the stage without a watermark: %v, want ErrStateFormat", test.name, err)
		}
		for name, restore := range map[string]struct {
			saved []byte
			floor func() (int64, bool)
		}{
			"bounded":                       {bounded, mark.Load},
			"unbounded":                     {unbounded, nil},
			"unbounded, now with watermark": {unbounded, mark.Load},
		} {
			stage := test.build(restore.floor)
			if err := stage.restore(bytes.NewReader(restore.saved)); err != nil {
				t.Fatalf("%s: restore of the %s state: %v", test.name, name, err)
			}
			if got := stage.stateSize(); got != 1 {
				t.Fatalf("%s: restored %d keys of the %s state, want 1", test.name, got, name)
			}
		}
	}
}

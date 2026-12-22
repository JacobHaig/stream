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

// A watermark on the sequence of a plain SCD type 1 table, and of an SCD
// type 2 table with merge rules or without (ADR-0056). The events are
// those of cdcmerge_test.go, and the watermark is on seq.

// watermarkedCase is one kind of table with a watermark on its sequence:
// how to build its stage, how to read a table row of it, and the table
// the reference gives over the admitted events.
type watermarkedCase struct {
	name string
	// build returns a new stage reading the floor.
	build func(floor func() (int64, bool)) Stage[row.Row, row.Row]
	// unbounded returns the same stage without a watermark.
	unbounded func() Stage[row.Row, row.Row]
	// line maps a row of the stage's output to the row of the table the
	// reference gives.
	line func(row.Row) row.Row
	// want returns the table over the admitted events.
	want func(admitted []row.Row) []string
}

func identityRow(output row.Row) row.Row { return output }

// watermarkedCases are plain SCD type 1, plain SCD type 2, and SCD type 2
// with each merge rule kind.
func watermarkedCases() []watermarkedCase {
	overwrite := mergeRules["overwrite"]
	cases := []watermarkedCase{
		{
			name: "scd1",
			build: func(floor func() (int64, bool)) Stage[row.Row, row.Row] {
				return BoundedSCD1Stage(firstCol, mergeSeq, mergeDeletes, nil, floor)
			},
			unbounded: func() Stage[row.Row, row.Row] { return SCD1Stage(firstCol, mergeSeq, mergeDeletes, nil) },
			line:      mergeCurrent,
			want: func(admitted []row.Row) []string {
				current, _ := mergeReference(admitted, overwrite)
				return current
			},
		},
		{
			name: "scd2",
			build: func(floor func() (int64, bool)) Stage[row.Row, row.Row] {
				return BoundedSCD2Stage(firstCol, mergeSeq, mergeDeletes, mergeVersion, floor)
			},
			unbounded: func() Stage[row.Row, row.Row] { return SCD2Stage(firstCol, mergeSeq, mergeDeletes, mergeVersion) },
			line:      identityRow,
			want: func(admitted []row.Row) []string {
				_, history := mergeReference(admitted, overwrite)
				return history
			},
		},
	}
	for _, name := range slices.Sorted(maps.Keys(mergeRules)) {
		merge := mergeRules[name]
		cases = append(cases, watermarkedCase{
			name: "scd2 merge " + name,
			build: func(floor func() (int64, bool)) Stage[row.Row, row.Row] {
				return BoundedSCD2MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeVersion, floor)
			},
			unbounded: func() Stage[row.Row, row.Row] {
				return SCD2MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeVersion)
			},
			line: identityRow,
			want: func(admitted []row.Row) []string {
				_, history := mergeReference(admitted, merge)
				return history
			},
		})
	}
	return cases
}

// watermarkedRun is a stage behind a real watermark node, as a compiled
// pipeline has them.
type watermarkedRun struct {
	mark  *Watermark
	node  *WatermarkNode[row.Row]
	stage Stage[row.Row, row.Row]
}

func newWatermarkedRun(test watermarkedCase, delay int64) *watermarkedRun {
	mark := &Watermark{}
	return &watermarkedRun{mark: mark, node: NewWatermark(0, mark, seqTime, delay), stage: test.build(mark.Load)}
}

// step runs one epoch: the watermark node drops the late events and moves
// the watermark, then the stage takes the rest.
func (run *watermarkedRun) step(t *testing.T, batch zset.Batch[row.Row]) zset.Batch[row.Row] {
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

// deltas returns the delta interface of the stage.
func (run *watermarkedRun) deltas(t *testing.T) deltaNode {
	t.Helper()
	saver, ok := run.stage.(interface{ deltas() deltaNode })
	if !ok || saver.deltas() == nil {
		t.Fatalf("%T saves no deltas", run.stage)
	}
	return saver.deltas()
}

// checkBound checks what the stage keeps below the watermark: no
// tombstone (plain SCD type 1); at most one event a key, the first, and
// not a delete (SCD type 2); and no key with nothing in it.
func (run *watermarkedRun) checkBound(t *testing.T) {
	t.Helper()
	floor, known := run.mark.Load()
	if !known {
		return
	}
	checkHistory := func(key row.Row, events []scd2Event[row.Row]) {
		if len(events) == 0 {
			t.Fatalf("key %s is kept with no events", key)
		}
		below := 0
		for below < len(events) && events[below].Seq < floor {
			below++
		}
		if below > 1 || below == 1 && events[0].Delete {
			t.Fatalf("key %s keeps %d events below the watermark %d: %v", key, below, floor, events)
		}
	}
	switch stage := run.stage.(type) {
	case *scd1[row.Row, row.Row]:
		for shard := range stage.state {
			for entry := range stage.state[shard].entries() {
				if value := entry.value; !value.gone && value.Deleted && value.Seq < floor {
					t.Fatalf("key %s keeps its tombstone %d below the watermark %d", entry.key, value.Seq, floor)
				}
			}
		}
	case *scd2[row.Row, row.Row, row.Row]:
		for entry := range stage.state.entries() {
			if entry.value != nil {
				checkHistory(entry.key, entry.value)
			}
		}
	case *cdcMerge[row.Row, row.Row, row.Row]:
		for entry := range stage.state.entries() {
			if !entry.value.gone {
				checkHistory(entry.key, entry.value.events)
			}
		}
	default:
		t.Fatalf("no bound check for %T", run.stage)
	}
}

// TestWatermarkedCDCMatchesRecompute is the brute-force test of the new
// bounded stages. Over random inserts, updates, deletes and late events,
// with the watermark moving at the end of each epoch, and the stage and
// the watermark saved (in full or as a delta) and restored now and then
// as after a crash, the table equals a full recompute over the events the
// watermark rules admit. After every epoch the stage keeps nothing below
// the watermark but what checkBound allows.
func TestWatermarkedCDCMatchesRecompute(t *testing.T) {
	for _, test := range watermarkedCases() {
		t.Run(test.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(59, uint64(len(test.name))))
			for round := range 400 {
				batches := randomTimedBatches(rng)
				delay := int64(rng.IntN(6))
				var admitted []row.Row
				for _, batch := range admitByRule(batches, delay) {
					for _, change := range batch {
						admitted = append(admitted, change.Row)
					}
				}
				got := integrateWatermarked(t, test, delay, batches, rng.Uint64())
				if want := test.want(admitted); !slices.Equal(got, want) {
					t.Fatalf("round %d, delay %d:\n got %v\nwant %v\nbatches %v", round, delay, got, want, batches)
				}
			}
		})
	}
}

// integrateWatermarked runs the batches through a run of the case and
// returns the table it leaves. After some batches (picked by the bits of
// crashes) it saves the stage and the watermark, as the engine does, and
// goes on with a new run restored from the last full snapshot and the
// deltas after it.
func integrateWatermarked(t *testing.T, test watermarkedCase, delay int64, batches []zset.Batch[row.Row], crashes uint64) []string {
	t.Helper()
	run := newWatermarkedRun(test, delay)
	var full, mark []byte
	var deltas [][]byte
	table := map[row.Row]int64{}
	for index, batch := range batches {
		for _, change := range run.step(t, batch) {
			table[test.line(change.Row)] += change.Weight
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
			if err := run.deltas(t).snapshotDelta(&saved); err != nil {
				t.Fatal(err)
			}
			deltas = append(deltas, saved.Bytes())
		}
		run.deltas(t).clearDelta()
		if err := run.node.Snapshot(&savedMark); err != nil {
			t.Fatal(err)
		}
		mark = savedMark.Bytes()
		if bits != 3 {
			continue
		}
		run = newWatermarkedRun(test, delay)
		if err := run.stage.restore(bytes.NewReader(full)); err != nil {
			t.Fatal(err)
		}
		for _, delta := range deltas {
			if err := run.deltas(t).restoreDelta(bytes.NewReader(delta)); err != nil {
				t.Fatal(err)
			}
		}
		if err := run.node.Restore(bytes.NewReader(mark)); err != nil {
			t.Fatal(err)
		}
	}
	return tableLines(t, table)
}

// statePieces returns what a stage holds: its events, or its tombstones
// for plain SCD type 1.
func statePieces(t *testing.T, stage Stage[row.Row, row.Row]) int {
	t.Helper()
	total := 0
	switch stage := stage.(type) {
	case *scd1[row.Row, row.Row]:
		for shard := range stage.state {
			for entry := range stage.state[shard].entries() {
				if !entry.value.gone && entry.value.Deleted {
					total++
				}
			}
		}
	case *scd2[row.Row, row.Row, row.Row]:
		for entry := range stage.state.entries() {
			total += len(entry.value)
		}
	case *cdcMerge[row.Row, row.Row, row.Row]:
		for entry := range stage.state.entries() {
			total += len(entry.value.events)
		}
	default:
		t.Fatalf("cannot count the state of %T", stage)
	}
	return total
}

// TestWatermarkedCDCStateSize checks the bound of each new case over a
// long stream of updates and deletes. A key is deleted now and then and
// comes back, and a new key is deleted every epoch. The bounded stage
// keeps the events (or tombstones) of about the delay, while the stage
// without a watermark keeps more with every epoch; once the watermark
// passes the delete of every key, the keys go, and the keyTable is built
// again without them.
func TestWatermarkedCDCStateSize(t *testing.T) {
	const keys, epochs, delay = 100, 300, 5
	for _, test := range watermarkedCases() {
		t.Run(test.name, func(t *testing.T) {
			bounded := newWatermarkedRun(test, delay)
			unbounded := test.unbounded()
			most := 0
			for epoch := range int64(epochs) {
				var batch zset.Batch[row.Row]
				for key := range int64(keys) {
					// Two events a key an epoch, one of them out of order,
					// and now and then a delete.
					deletes := (epoch+key)%17 == 0
					batch = append(batch,
						zset.Change[row.Row]{Row: mergeEventRow(key, 2*epoch+1, row.Int((epoch*key)%97), false), Weight: 1},
						zset.Change[row.Row]{Row: mergeEventRow(key, 2*epoch, row.Int(epoch), deletes), Weight: 1})
				}
				// A key that is written once and deleted at once.
				once := keys + epoch
				batch = append(batch,
					zset.Change[row.Row]{Row: mergeEventRow(once, 2*epoch, row.Int(1), false), Weight: 1},
					zset.Change[row.Row]{Row: mergeEventRow(once, 2*epoch+1, row.Null(), true), Weight: 1})
				if _, err := unbounded.step(batch); err != nil {
					t.Fatal(err)
				}
				bounded.step(t, batch)
				bounded.checkBound(t)
				most = max(most, statePieces(t, bounded.stage))
			}
			// The watermark trails the newest sequence by the delay, so a
			// key keeps the events of about delay sequences, and one more
			// with history.
			if limit := (keys + delay) * (delay + 3); most > limit {
				t.Errorf("the bounded stage kept up to %d, want at most %d", most, limit)
			}
			if kept, least := statePieces(t, unbounded), epochs; kept < least {
				t.Errorf("the stage without a watermark kept %d, want at least %d (the test does not show the bound)", kept, least)
			}
			if got, least := unbounded.stateSize(), keys+epochs; got < least {
				t.Errorf("the stage without a watermark has %d keys, want at least %d", got, least)
			}
			if got, most := bounded.stage.stateSize(), keys+delay; got > most {
				t.Errorf("the bounded stage has %d keys, want at most %d", got, most)
			}

			// Delete every key: once the watermark passes the deletes, the
			// keys go, and the keyTable is built again without them.
			var deletes zset.Batch[row.Row]
			for key := range int64(keys + epochs) {
				deletes = append(deletes, zset.Change[row.Row]{Row: mergeEventRow(key, 2*epochs, row.Null(), true), Weight: 1})
			}
			bounded.step(t, deletes)
			bounded.step(t, zset.Batch[row.Row]{{Row: mergeEventRow(keys+epochs, 2*epochs+2*delay, row.Int(1), false), Weight: 1}})
			bounded.checkBound(t)
			if got := bounded.stage.stateSize(); got != 1 {
				t.Errorf("after the deletes the state has %d keys, want 1 (the new key)", got)
			}
			// Plain SCD type 1 builds each of its shards again on its own.
			limit := 2 * minCompact
			if _, sharded := bounded.stage.(*scd1[row.Row, row.Row]); sharded {
				limit = scd1Shards * minCompact
			}
			if places := keyPlaces(t, bounded.stage); places > limit {
				t.Errorf("the keyTable holds %d places, want it built again", places)
			}
			if expiring, ok := bounded.stage.(expiringStage); !ok || expiring.stateExpired() == 0 {
				t.Error("the last step let nothing go")
			}
		})
	}
}

// keyPlaces returns the places of a stage's keyTables, gone ones included.
func keyPlaces(t *testing.T, stage Stage[row.Row, row.Row]) int {
	t.Helper()
	switch stage := stage.(type) {
	case *scd1[row.Row, row.Row]:
		total := 0
		for shard := range stage.state {
			total += stage.state[shard].size()
		}
		return total
	case *scd2[row.Row, row.Row, row.Row]:
		return stage.state.size()
	case *cdcMerge[row.Row, row.Row, row.Row]:
		return stage.state.size()
	}
	t.Fatalf("cannot count the places of %T", stage)
	return 0
}

// TestWatermarkedCDCDelta checks that a delta carries the keys a
// watermark took out, so a restore from a full snapshot and the delta
// does not bring them back, and that a key left with its open version
// still has it closed by a later event.
func TestWatermarkedCDCDelta(t *testing.T) {
	for _, test := range watermarkedCases() {
		t.Run(test.name, func(t *testing.T) {
			run := newWatermarkedRun(test, 0)
			run.step(t, mergeBatches([][]mergeStep{{{1, 1, 5, false}, {2, 1, 6, false}, {1, 2, nil, true}}})[0])
			var full bytes.Buffer
			if err := run.stage.snapshot(&full); err != nil {
				t.Fatal(err)
			}
			run.deltas(t).clearDelta()
			run.step(t, mergeBatches([][]mergeStep{{{2, 9, 7, false}}})[0])
			if got := run.stage.stateSize(); got != 1 {
				t.Fatalf("the state has %d keys, want 1: key 1 was deleted below the watermark", got)
			}
			var delta bytes.Buffer
			if err := run.deltas(t).snapshotDelta(&delta); err != nil {
				t.Fatal(err)
			}
			restored := newWatermarkedRun(test, 0)
			if err := restored.stage.restore(bytes.NewReader(full.Bytes())); err != nil {
				t.Fatal(err)
			}
			if got := restored.stage.stateSize(); got != 2 {
				t.Fatalf("the full snapshot has %d keys, want 2", got)
			}
			if err := restored.deltas(t).restoreDelta(bytes.NewReader(delta.Bytes())); err != nil {
				t.Fatal(err)
			}
			if got := restored.stage.stateSize(); got != 1 {
				t.Fatalf("after the delta the state has %d keys, want 1", got)
			}
			// Key 1 comes back as a new row. Key 2 has its events at 1 and
			// 9 (the one at 1 let go, unless it holds the version that
			// 9 closes), and an event at 10.
			changes, err := restored.stage.step(mergeBatches([][]mergeStep{{{1, 10, 3, false}, {2, 10, 8, false}}})[0])
			if err != nil {
				t.Fatal(err)
			}
			whole := test.unbounded()
			var events []row.Row
			for _, batch := range mergeBatches([][]mergeStep{{{1, 1, 5, false}, {2, 1, 6, false}, {1, 2, nil, true}}, {{2, 9, 7, false}}}) {
				if _, err := whole.step(batch); err != nil {
					t.Fatal(err)
				}
				for _, change := range batch {
					events = append(events, change.Row)
				}
			}
			wantChanges, err := whole.step(mergeBatches([][]mergeStep{{{1, 10, 3, false}, {2, 10, 8, false}}})[0])
			if err != nil {
				t.Fatal(err)
			}
			got, want := map[row.Row]int64{}, map[row.Row]int64{}
			for _, change := range changes {
				got[test.line(change.Row)] += change.Weight
			}
			for _, change := range wantChanges {
				want[test.line(change.Row)] += change.Weight
			}
			if !maps.Equal(got, want) {
				t.Fatalf("changes %v, want %v as with every event kept", got, want)
			}
		})
	}
}

// TestSCD2RefusesOldState checks that a binary SCD type 2 state of the
// layout before version 6, whose delta neither says whether it is whole
// nor lists the keys taken out, is refused with ErrStateFormat asking for
// a full refresh.
func TestSCD2RefusesOldState(t *testing.T) {
	stage := SCD2Stage(firstCol, mergeSeq, mergeDeletes, mergeVersion)
	if _, err := stage.step(mergeBatches([][]mergeStep{{{1, 1, 5, false}}})[0]); err != nil {
		t.Fatal(err)
	}
	var saved bytes.Buffer
	if err := stage.snapshot(&saved); err != nil {
		t.Fatal(err)
	}
	if saved.Bytes()[1] != scd2StateVersion {
		t.Fatalf("the state is written as version %d, want %d", saved.Bytes()[1], scd2StateVersion)
	}
	old := bytes.Clone(saved.Bytes())
	old[1] = scd2StateVersion - 1
	for _, fresh := range []Stage[row.Row, row.Row]{
		SCD2Stage(firstCol, mergeSeq, mergeDeletes, mergeVersion),
		BoundedSCD2Stage(firstCol, mergeSeq, mergeDeletes, mergeVersion, (&Watermark{}).Load),
	} {
		err := fresh.restore(bytes.NewReader(old))
		if !errors.Is(err, ErrStateFormat) || !strings.Contains(err.Error(), "full refresh") {
			t.Errorf("restore of a version %d state: %v, want ErrStateFormat asking for a full refresh", old[1], err)
		}
		saver := fresh.(interface{ deltas() deltaNode }).deltas()
		err = saver.restoreDelta(bytes.NewReader(old))
		if !errors.Is(err, ErrStateFormat) {
			t.Errorf("restore of a version %d delta: %v, want ErrStateFormat", old[1], err)
		}
	}
	restored := SCD2Stage(firstCol, mergeSeq, mergeDeletes, mergeVersion)
	if err := restored.restore(bytes.NewReader(saved.Bytes())); err != nil {
		t.Fatal(err)
	}
	if got := restored.stateSize(); got != 1 {
		t.Fatalf("restored %d keys, want 1", got)
	}
}

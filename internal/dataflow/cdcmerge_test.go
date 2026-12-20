package dataflow

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The events of these tests are rows (key, seq, value, op): value may be
// NULL, and op 1 marks a delete.

func mergeEventRow(key, seq int64, value row.Value, deletes bool) row.Row {
	op := int64(0)
	if deletes {
		op = 1
	}
	return row.Make(row.Int(key), row.Int(seq), value, row.Int(op))
}

func mergeSeq(event row.Row) int64        { return event.Get(1).Int() }
func mergeDeletes(event row.Row) bool     { return event.Get(3).Int() == 1 }
func mergeCurrent(folded row.Row) row.Row { return row.Make(folded.Get(0), folded.Get(2)) }
func mergeVersion(folded row.Row, from, upto int64, current bool) row.Row {
	return row.Make(folded.Get(0), folded.Get(2), row.Int(from), row.Int(upto), row.Bool(current))
}

// withValue returns the event source with its value set.
func withValue(source row.Row, value row.Value) row.Row {
	return row.Make(source.Get(0), source.Get(1), value, source.Get(3))
}

// mergeRules are the rule kinds, as functions over the value column.
var mergeRules = map[string]func(target, source row.Row) row.Row{
	"overwrite": func(_, source row.Row) row.Row { return source },
	"keep":      func(target, source row.Row) row.Row { return withValue(source, target.Get(2)) },
	"greatest": func(target, source row.Row) row.Row {
		old, value := target.Get(2), source.Get(2)
		if value.IsNull() || (!old.IsNull() && old.Int() > value.Int()) {
			value = old
		}
		return withValue(source, value)
	},
	"least": func(target, source row.Row) row.Row {
		old, value := target.Get(2), source.Get(2)
		if value.IsNull() || (!old.IsNull() && old.Int() < value.Int()) {
			value = old
		}
		return withValue(source, value)
	},
	"ignore nulls": func(target, source row.Row) row.Row {
		if source.Get(2).IsNull() {
			return withValue(source, target.Get(2))
		}
		return source
	},
	// ordered depends on the order of the events, so a fold in the wrong
	// order shows.
	"ordered": func(target, source row.Row) row.Row {
		old, value := target.Get(2), source.Get(2)
		if old.IsNull() || value.IsNull() {
			return source
		}
		return withValue(source, row.Int((old.Int()*7+value.Int())%10007))
	},
}

type mergeStep struct {
	key, seq int64
	value    any // an int64, or nil for NULL
	deletes  bool
}

func (step mergeStep) event() row.Row {
	value := row.Null()
	if number, ok := step.value.(int); ok {
		value = row.Int(int64(number))
	}
	return mergeEventRow(step.key, step.seq, value, step.deletes)
}

// batches turns lists of steps into batches of events.
func mergeBatches(epochs [][]mergeStep) []zset.Batch[row.Row] {
	var out []zset.Batch[row.Row]
	for _, epoch := range epochs {
		var batch zset.Batch[row.Row]
		for _, step := range epoch {
			batch = append(batch, zset.Change[row.Row]{Row: step.event(), Weight: 1})
		}
		out = append(out, batch)
	}
	return out
}

// integrateMerge runs the batches through a stage and returns the table it
// leaves: each row with its weight, which must be 1.
func integrateMerge(t *testing.T, stage Stage[row.Row, row.Row], batches []zset.Batch[row.Row]) []string {
	t.Helper()
	table := map[row.Row]int64{}
	for _, batch := range batches {
		out, err := stage.step(batch)
		if err != nil {
			t.Fatal(err)
		}
		for _, change := range out {
			table[change.Row] += change.Weight
		}
	}
	return tableLines(t, table)
}

func tableLines(t *testing.T, table map[row.Row]int64) []string {
	t.Helper()
	var lines []string
	for line, weight := range table {
		switch weight {
		case 0:
		case 1:
			lines = append(lines, line.String())
		default:
			t.Fatalf("row %s has weight %d", line, weight)
		}
	}
	slices.Sort(lines)
	return lines
}

// TestMergeRuleKinds checks each rule kind on both SCD types with inserts,
// updates, deletes, a row after a delete, and late events.
func TestMergeRuleKinds(t *testing.T) {
	// Key 1: 10, 5, NULL, 20. Key 2: 3, deleted at 4, then 8 (a new row).
	// Key 3 arrives out of order: 9 (seq 3), then 1 (seq 1), then 4 (seq 2).
	// Key 4: a late update (seq 1) after its delete (seq 3) changes nothing
	// in the current row.
	epochs := [][]mergeStep{
		{{1, 1, 10, false}, {2, 1, 3, false}, {3, 3, 9, false}, {4, 2, 6, false}},
		{{1, 2, 5, false}, {2, 4, nil, true}, {3, 1, 1, false}, {4, 3, nil, true}},
		{{1, 3, nil, false}, {2, 5, 8, false}, {3, 2, 4, false}, {4, 1, 2, false}},
		{{1, 4, 20, false}},
	}
	tests := []struct {
		rule    string
		current []string // SCD type 1: (key, value)
		history []string // SCD type 2: (key, value, from, to, current)
	}{
		{"overwrite",
			[]string{"(1, 20)", "(2, 8)", "(3, 9)"},
			[]string{"(1, 10, 1, 2, false)", "(1, 5, 2, 3, false)", "(1, NULL, 3, 4, false)", "(1, 20, 4, 0, true)",
				"(2, 3, 1, 4, false)", "(2, 8, 5, 0, true)",
				"(3, 1, 1, 2, false)", "(3, 4, 2, 3, false)", "(3, 9, 3, 0, true)",
				"(4, 2, 1, 2, false)", "(4, 6, 2, 3, false)"}},
		{"keep",
			[]string{"(1, 10)", "(2, 8)", "(3, 1)"},
			[]string{"(1, 10, 1, 2, false)", "(1, 10, 2, 3, false)", "(1, 10, 3, 4, false)", "(1, 10, 4, 0, true)",
				"(2, 3, 1, 4, false)", "(2, 8, 5, 0, true)",
				"(3, 1, 1, 2, false)", "(3, 1, 2, 3, false)", "(3, 1, 3, 0, true)",
				"(4, 2, 1, 2, false)", "(4, 2, 2, 3, false)"}},
		{"greatest",
			[]string{"(1, 20)", "(2, 8)", "(3, 9)"},
			[]string{"(1, 10, 1, 2, false)", "(1, 10, 2, 3, false)", "(1, 10, 3, 4, false)", "(1, 20, 4, 0, true)",
				"(2, 3, 1, 4, false)", "(2, 8, 5, 0, true)",
				"(3, 1, 1, 2, false)", "(3, 4, 2, 3, false)", "(3, 9, 3, 0, true)",
				"(4, 2, 1, 2, false)", "(4, 6, 2, 3, false)"}},
		{"ignore nulls",
			[]string{"(1, 20)", "(2, 8)", "(3, 9)"},
			[]string{"(1, 10, 1, 2, false)", "(1, 5, 2, 3, false)", "(1, 5, 3, 4, false)", "(1, 20, 4, 0, true)",
				"(2, 3, 1, 4, false)", "(2, 8, 5, 0, true)",
				"(3, 1, 1, 2, false)", "(3, 4, 2, 3, false)", "(3, 9, 3, 0, true)",
				"(4, 2, 1, 2, false)", "(4, 6, 2, 3, false)"}},
	}
	for _, test := range tests {
		t.Run(test.rule, func(t *testing.T) {
			merge := mergeRules[test.rule]
			slices.Sort(test.current)
			slices.Sort(test.history)
			current := integrateMerge(t, SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeCurrent), mergeBatches(epochs))
			if !slices.Equal(current, test.current) {
				t.Errorf("SCD type 1:\n got %v\nwant %v", current, test.current)
			}
			history := integrateMerge(t, SCD2MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeVersion), mergeBatches(epochs))
			if !slices.Equal(history, test.history) {
				t.Errorf("SCD type 2:\n got %v\nwant %v", history, test.history)
			}
		})
	}
}

// TestMergeTombstone checks that an SCD type 1 table keeps only the events
// from a key's last delete on, and that an event older than that delete
// neither brings the row back nor changes the state.
func TestMergeTombstone(t *testing.T) {
	stage := SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, mergeRules["greatest"], mergeCurrent).(*cdcMerge[row.Row, row.Row, row.Row])
	batches := mergeBatches([][]mergeStep{
		{{1, 1, 10, false}, {1, 2, 30, false}, {1, 5, nil, true}},
		{{1, 3, 50, false}},
		{{1, 7, 4, false}, {1, 6, 2, false}},
	})
	steps := []struct {
		changes []string
		events  int
	}{
		{nil, 1},
		{nil, 1},
		{[]string{"+(1, 4)"}, 3},
	}
	for index, batch := range batches {
		out, err := stage.step(batch)
		if err != nil {
			t.Fatal(err)
		}
		var changes []string
		for _, change := range out {
			sign := "+"
			if change.Weight < 0 {
				sign = "-"
			}
			changes = append(changes, sign+change.Row.String())
		}
		if !slices.Equal(changes, steps[index].changes) {
			t.Errorf("batch %d: changes %v, want %v", index, changes, steps[index].changes)
		}
		entry := stage.state.at(stage.state.find(stage.hash(row.Make(row.Int(1))), row.Make(row.Int(1))))
		if got := len(entry.value.events); got != steps[index].events {
			t.Errorf("batch %d: %d events kept, want %d", index, got, steps[index].events)
		}
	}
	if updated, _ := stage.stateChanges(); updated != 1 {
		t.Errorf("the last step changed %d keys, want 1", updated)
	}
}

// mergeReference folds the events of each key as a full recompute does:
// by sequence, the first to arrive counting among equal sequences. It
// returns the SCD type 1 table and the SCD type 2 table.
func mergeReference(events []row.Row, merge func(target, source row.Row) row.Row) (current, history []string) {
	byKey := map[int64][]row.Row{}
	for _, event := range events {
		key := event.Get(0).Int()
		if slices.ContainsFunc(byKey[key], func(seen row.Row) bool { return mergeSeq(seen) == mergeSeq(event) }) {
			continue
		}
		byKey[key] = append(byKey[key], event)
	}
	for _, key := range slices.Sorted(maps.Keys(byKey)) {
		list := byKey[key]
		slices.SortFunc(list, func(left, right row.Row) int { return cmp.Compare(mergeSeq(left), mergeSeq(right)) })
		var folded row.Row
		live := false
		for index, event := range list {
			if mergeDeletes(event) {
				live = false
				continue
			}
			if live {
				folded = merge(folded, event)
			} else {
				folded, live = event, true
			}
			upto, last := int64(0), index == len(list)-1
			if !last {
				upto = mergeSeq(list[index+1])
			}
			history = append(history, mergeVersion(folded, mergeSeq(event), upto, last).String())
		}
		if live {
			current = append(current, mergeCurrent(folded).String())
		}
	}
	slices.Sort(current)
	slices.Sort(history)
	return current, history
}

// randomMergeEvents returns events over a few keys with sequences that
// repeat and come out of order, NULL values and deletes, split at random
// into batches.
func randomMergeEvents(rng *rand.Rand) []zset.Batch[row.Row] {
	return randomEventBatches(rng, true)
}

// randomEventBatches is randomMergeEvents, with deletes or without.
func randomEventBatches(rng *rand.Rand, deletes bool) []zset.Batch[row.Row] {
	keys := 1 + rng.IntN(4)
	count := rng.IntN(40)
	var batches []zset.Batch[row.Row]
	var batch zset.Batch[row.Row]
	for range count {
		value := row.Int(rng.Int64N(100))
		if rng.IntN(5) == 0 {
			value = row.Null()
		}
		event := mergeEventRow(rng.Int64N(int64(keys)), rng.Int64N(30), value, deletes && rng.IntN(6) == 0)
		batch = append(batch, zset.Change[row.Row]{Row: event, Weight: 1})
		if rng.IntN(4) == 0 {
			batches = append(batches, batch)
			batch = nil
		}
	}
	return append(batches, batch)
}

// TestMergeMatchesRecompute is the brute-force test: over random event
// sequences split at random into batches, the table the stage keeps up
// to date equals a full recompute over all the events, for every rule
// kind and both SCD types. Now and then the stage is saved (in full or as
// a delta) and a new stage restored from what was saved takes over, as
// after a crash: the result must not change.
func TestMergeMatchesRecompute(t *testing.T) {
	for _, name := range slices.Sorted(maps.Keys(mergeRules)) {
		merge := mergeRules[name]
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(37, uint64(len(name))))
			for round := range 300 {
				batches := randomMergeEvents(rng)
				var all []row.Row
				for _, batch := range batches {
					for _, change := range batch {
						all = append(all, change.Row)
					}
				}
				wantCurrent, wantHistory := mergeReference(all, merge)
				makeCurrent := func() Stage[row.Row, row.Row] {
					return SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeCurrent)
				}
				makeHistory := func() Stage[row.Row, row.Row] {
					return SCD2MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeVersion)
				}
				crash := rng.Uint64()
				if got := integrateWithCrashes(t, makeCurrent, batches, crash); !slices.Equal(got, wantCurrent) {
					t.Fatalf("round %d, SCD type 1:\n got %v\nwant %v\nevents %v", round, got, wantCurrent, all)
				}
				if got := integrateWithCrashes(t, makeHistory, batches, crash); !slices.Equal(got, wantHistory) {
					t.Fatalf("round %d, SCD type 2:\n got %v\nwant %v\nevents %v", round, got, wantHistory, all)
				}
			}
		})
	}
}

// integrateWithCrashes is integrateMerge, but after some batches (picked by
// the bits of crashes) it saves the stage, as the engine does, and goes on
// with a new stage restored from the saved state: the full snapshot of the
// last save in full and the deltas saved after it.
func integrateWithCrashes(t *testing.T, newStage func() Stage[row.Row, row.Row], batches []zset.Batch[row.Row], crashes uint64) []string {
	t.Helper()
	stage := newStage()
	var full []byte
	var deltas [][]byte
	table := map[row.Row]int64{}
	for index, batch := range batches {
		out, err := stage.step(batch)
		if err != nil {
			t.Fatal(err)
		}
		for _, change := range out {
			table[change.Row] += change.Weight
		}
		bits := crashes >> (2 * (index % 32)) & 3
		if bits == 0 {
			continue
		}
		delta := stage.(deltaStage).deltas()
		var saved bytes.Buffer
		if full == nil || bits == 1 {
			if err := stage.snapshot(&saved); err != nil {
				t.Fatal(err)
			}
			full, deltas = saved.Bytes(), nil
		} else {
			if err := delta.snapshotDelta(&saved); err != nil {
				t.Fatal(err)
			}
			deltas = append(deltas, saved.Bytes())
		}
		delta.clearDelta()
		if bits != 3 {
			continue
		}
		stage = newStage()
		if err := stage.restore(bytes.NewReader(full)); err != nil {
			t.Fatal(err)
		}
		for _, saved := range deltas {
			if err := stage.(deltaStage).deltas().restoreDelta(bytes.NewReader(saved)); err != nil {
				t.Fatal(err)
			}
		}
	}
	return tableLines(t, table)
}

// TestMergeLateEventCost checks that an event in order costs the same
// whatever the length of its key's history: it is folded onto the row the
// key has, not onto all its events again.
func TestMergeLateEventCost(t *testing.T) {
	calls := 0
	merge := func(target, source row.Row) row.Row {
		calls++
		return mergeRules["greatest"](target, source)
	}
	for _, history := range []bool{false, true} {
		var stage Stage[row.Row, row.Row]
		if history {
			stage = SCD2MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeVersion)
		} else {
			stage = SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeCurrent)
		}
		for seq := range int64(500) {
			calls = 0
			batch := zset.Batch[row.Row]{{Row: mergeEventRow(1, seq, row.Int(seq), false), Weight: 1}}
			if _, err := stage.step(batch); err != nil {
				t.Fatal(err)
			}
			if seq > 0 && calls != 1 {
				t.Fatalf("history %t: event %d ran the rules %d times, want once", history, seq, calls)
			}
		}
		// A late event folds the row again from its place on.
		calls = 0
		batch := zset.Batch[row.Row]{{Row: mergeEventRow(1, -1, row.Int(7), false), Weight: 1}}
		if _, err := stage.step(batch); err != nil {
			t.Fatal(err)
		}
		if calls < 500 {
			t.Fatalf("history %t: a late event ran the rules %d times, want at least 500", history, calls)
		}
	}
}

// TestMergeStateGob checks the state of a stage whose types have no
// binary codec: it is saved with encoding/gob and restores the same rows.
func TestMergeStateGob(t *testing.T) {
	type event struct {
		Key, Seq, Value int64
		Delete          bool
	}
	key := func(item event) int64 { return item.Key }
	seq := func(item event) int64 { return item.Seq }
	deletes := func(item event) bool { return item.Delete }
	merge := func(target, source event) event { source.Value += target.Value; return source }
	current := func(item event) string { return fmt.Sprintf("%d=%d", item.Key, item.Value) }
	stage := SCD1MergeStage(key, seq, deletes, merge, current)
	if _, err := stage.step(zset.Batch[event]{{Row: event{1, 1, 5, false}, Weight: 1}, {Row: event{1, 2, 6, false}, Weight: 1}}); err != nil {
		t.Fatal(err)
	}
	var saved bytes.Buffer
	if err := stage.snapshot(&saved); err != nil {
		t.Fatal(err)
	}
	restored := SCD1MergeStage(key, seq, deletes, merge, current)
	if err := restored.restore(&saved); err != nil {
		t.Fatal(err)
	}
	out, err := restored.step(zset.Batch[event]{{Row: event{1, 3, 1, false}, Weight: 1}})
	if err != nil {
		t.Fatal(err)
	}
	var changes []string
	for _, change := range out {
		changes = append(changes, fmt.Sprintf("%d %s", change.Weight, change.Row))
	}
	if got, want := strings.Join(changes, ", "), "-1 1=11, 1 1=12"; got != want {
		t.Fatalf("changes %q, want %q", got, want)
	}
}

// orderFree are the rule kinds whose result does not depend on the order
// of the events, which SCD1FoldStage takes.
var orderFree = []string{"overwrite", "keep", "greatest", "least"}

// foldReference folds the events of each key as SCD1FoldStage defines it
// for a full recompute: the distinct events in the order of their
// sequence, then their content.
func foldReference(events []row.Row, merge func(target, source row.Row) row.Row) []string {
	byKey := map[int64][]row.Row{}
	for _, event := range events {
		key := event.Get(0).Int()
		if !slices.Contains(byKey[key], event) {
			byKey[key] = append(byKey[key], event)
		}
	}
	var current []string
	for _, list := range byKey {
		slices.SortFunc(list, func(left, right row.Row) int {
			if order := cmp.Compare(mergeSeq(left), mergeSeq(right)); order != 0 {
				return order
			}
			return CompareRows(left, right)
		})
		folded := list[0]
		for _, event := range list[1:] {
			folded = merge(folded, event)
		}
		current = append(current, mergeCurrent(folded).String())
	}
	slices.Sort(current)
	return current
}

// TestFoldMatchesRecompute is the brute-force test of SCD1FoldStage,
// which keeps one row per key: over random events with no deletes, with
// sequences that repeat and come out of order, split at random into
// batches and with saves and restores between them, the table equals a
// full recompute: the reference fold, and the stage over all the events
// in one batch. When no sequence of a key repeats, it also equals the
// stage that keeps every event (SCD1MergeStage).
func TestFoldMatchesRecompute(t *testing.T) {
	for _, name := range orderFree {
		merge := mergeRules[name]
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(41, uint64(len(name))))
			newFold := func() Stage[row.Row, row.Row] {
				return SCD1FoldStage(firstCol, mergeSeq, CompareRows, merge, mergeCurrent)
			}
			for round := range 400 {
				batches := randomEventBatches(rng, false)
				var all []row.Row
				for _, batch := range batches {
					for _, change := range batch {
						all = append(all, change.Row)
					}
				}
				want := foldReference(all, merge)
				if got := integrateWithCrashes(t, newFold, batches, rng.Uint64()); !slices.Equal(got, want) {
					t.Fatalf("round %d: incremental\n got %v\nwant %v\nevents %v", round, got, want, all)
				}
				var whole zset.Batch[row.Row]
				for _, batch := range batches {
					whole = append(whole, batch...)
				}
				if got := integrateMerge(t, newFold(), []zset.Batch[row.Row]{whole}); !slices.Equal(got, want) {
					t.Fatalf("round %d: one batch\n got %v\nwant %v", round, got, want)
				}
				// The same events with no sequence twice for a key.
				seen := map[[2]int64]bool{}
				var unique []zset.Batch[row.Row]
				for _, batch := range batches {
					var kept zset.Batch[row.Row]
					for _, change := range batch {
						place := [2]int64{change.Row.Get(0).Int(), mergeSeq(change.Row)}
						if !seen[place] {
							seen[place] = true
							kept = append(kept, change)
						}
					}
					unique = append(unique, kept)
				}
				events := integrateMerge(t, SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, merge, mergeCurrent), unique)
				if got := integrateMerge(t, newFold(), unique); !slices.Equal(got, events) {
					t.Fatalf("round %d: unique sequences\n got %v\nwant %v (the stage that keeps the events)", round, got, events)
				}
			}
		})
	}
}

// TestFoldStateIsOneRowPerKey checks that the state does not grow with
// the events: a thousand updates of one key leave one entry, saved in
// about the size of three rows, and a state of the earlier layout (the
// events of each key) is refused.
func TestFoldStateIsOneRowPerKey(t *testing.T) {
	stage := SCD1FoldStage(firstCol, mergeSeq, CompareRows, mergeRules["greatest"], mergeCurrent).(*cdcFold[row.Row, row.Row, row.Row])
	for seq := range int64(1000) {
		batch := zset.Batch[row.Row]{{Row: mergeEventRow(1, 1000-seq, row.Int(seq%97), false), Weight: 1}}
		if _, err := stage.step(batch); err != nil {
			t.Fatal(err)
		}
	}
	if stage.stateSize() != 1 {
		t.Fatalf("state has %d keys, want 1", stage.stateSize())
	}
	var saved bytes.Buffer
	if err := stage.snapshot(&saved); err != nil {
		t.Fatal(err)
	}
	if saved.Len() > 200 {
		t.Fatalf("the state of one key takes %d bytes", saved.Len())
	}
	events := SCD1MergeStage(firstCol, mergeSeq, mergeDeletes, mergeRules["greatest"], mergeCurrent)
	if _, err := events.step(zset.Batch[row.Row]{{Row: mergeEventRow(1, 1, row.Int(1), false), Weight: 1}}); err != nil {
		t.Fatal(err)
	}
	var old bytes.Buffer
	if err := events.snapshot(&old); err != nil {
		t.Fatal(err)
	}
	old.Bytes()[1] = 3 // as the stage that keeps the events wrote it before
	if err := stage.restore(bytes.NewReader(old.Bytes())); !errors.Is(err, ErrStateFormat) {
		t.Fatalf("restore of the events layout: %v, want ErrStateFormat", err)
	}
}

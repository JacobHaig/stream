package typed_test

import (
	"cmp"
	"fmt"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/internal/ref"
	"github.com/uhstray-io/stream/typed/typedtest"
	"github.com/uhstray-io/stream/zset"
)

// event is a change event for an AUTO CDC table.
type event struct {
	ID      int64
	Seq     int64
	Name    string
	Deleted bool
}

func eventID(e event) int64                   { return e.ID }
func eventSeq(e event) int64                  { return e.Seq }
func eventDeleted(e event) bool               { return e.Deleted }
func upsert(id, seq int64, name string) event { return event{ID: id, Seq: seq, Name: name} }
func del(id, seq int64) event                 { return event{ID: id, Seq: seq, Deleted: true} }

// cdcPipeline defines an SCD1 and an SCD2 table over the same events.
func cdcPipeline(src typed.Source[event]) (*typed.Pipeline, typed.Stream[event], typed.Stream[typed.Versioned[event]]) {
	p := typed.NewPipeline("cdc")
	events := p.Read(src)
	current := p.AutoCDC("current", events,
		typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted))
	history := p.AutoCDCHistory("history", events,
		typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted))
	return p, current, history
}

// randomEvents returns events for a few keys with unique sequences per key,
// in random order.
func randomEvents(seed int) []event {
	rng := rngFor(seed)
	var evs []event
	for id := range int64(4) {
		n := 1 + rng.IntN(6)
		for _, s := range rng.Perm(n + 3)[:n] {
			if rng.IntN(4) == 0 {
				evs = append(evs, del(id, int64(s+1)))
			} else {
				evs = append(evs, upsert(id, int64(s+1), fmt.Sprintf("n%d", rng.IntN(3))))
			}
		}
	}
	rng.Shuffle(len(evs), func(i, j int) { evs[i], evs[j] = evs[j], evs[i] })
	return evs
}

// The result must equal applying the events sorted by sequence, whatever
// the arrival order and the split into epochs.
func TestAutoCDCShuffledProperty(t *testing.T) {
	for seed := range 60 {
		evs := randomEvents(seed)
		src := typedtest.NewSource[event]("events")
		p, current, history := cdcPipeline(src)
		h := typedtest.MustNew(t, p)
		rng := rngFor(seed + 1000)
		for sent := 0; sent < len(evs); {
			n := min(1+rng.IntN(4), len(evs)-sent)
			src.Insert(evs[sent : sent+n]...)
			sent += n
			h.MustStep(t)
			where := fmt.Sprintf("seed %d after %d events", seed, sent)
			so := evs[:sent]
			assertMultiset(t, where+" SCD1", typedtest.Contents(h, current), ref.SCD1(so, eventID, eventSeq, eventDeleted))
			assertMultiset(t, where+" SCD2", typedtest.Contents(h, history), ref.SCD2(so, eventID, eventSeq, eventDeleted))
		}
	}
}

func TestAutoCDCLateUpdateAfterDelete(t *testing.T) {
	src := typedtest.NewSource[event]("events")
	p, current, history := cdcPipeline(src)
	h := typedtest.MustNew(t, p)

	src.Insert(upsert(1, 1, "a"), del(1, 3))
	h.MustStep(t)
	assertMultiset(t, "after delete", typedtest.Contents(h, current), map[event]int64{})

	// A late update older than the delete must not bring the row back.
	src.Insert(upsert(1, 2, "late"))
	h.MustStep(t)
	assertMultiset(t, "after late update", typedtest.Contents(h, current), map[event]int64{})
	if d := typedtest.Delta(h, current); len(d) != 0 {
		t.Fatalf("late update changed the table: %v", d)
	}

	// The history gets the late version between the first one and the delete.
	assertMultiset(t, "history", typedtest.Contents(h, history), map[typed.Versioned[event]]int64{
		{Row: upsert(1, 1, "a"), ValidFrom: 1, ValidTo: 2}:    1,
		{Row: upsert(1, 2, "late"), ValidFrom: 2, ValidTo: 3}: 1,
	})

	// A newer update after the delete re-creates the row.
	src.Insert(upsert(1, 4, "back"))
	h.MustStep(t)
	assertMultiset(t, "after newer update", typedtest.Contents(h, current), map[event]int64{upsert(1, 4, "back"): 1})
}

func TestAutoCDCHistoryRepairsNeighbours(t *testing.T) {
	src := typedtest.NewSource[event]("events")
	p, _, history := cdcPipeline(src)
	h := typedtest.MustNew(t, p)

	src.Insert(upsert(7, 10, "a"), upsert(7, 30, "c"))
	h.MustStep(t)
	src.Insert(upsert(7, 20, "b"))
	h.MustStep(t)

	// Only the version before the late event changes: -old +new, plus the
	// new version itself.
	want := zset.Batch[typed.Versioned[event]]{
		{Row: typed.Versioned[event]{Row: upsert(7, 10, "a"), ValidFrom: 10, ValidTo: 30}, Weight: -1},
		{Row: typed.Versioned[event]{Row: upsert(7, 10, "a"), ValidFrom: 10, ValidTo: 20}, Weight: 1},
		{Row: typed.Versioned[event]{Row: upsert(7, 20, "b"), ValidFrom: 20, ValidTo: 30}, Weight: 1},
	}
	if got := typedtest.Delta(h, history); !zset.Equal(got, want) {
		t.Fatalf("delta = %v, want %v", got, want)
	}

	// A delete closes the current version.
	src.Insert(del(7, 40))
	h.MustStep(t)
	want = zset.Batch[typed.Versioned[event]]{
		{Row: typed.Versioned[event]{Row: upsert(7, 30, "c"), ValidFrom: 30, Current: true}, Weight: -1},
		{Row: typed.Versioned[event]{Row: upsert(7, 30, "c"), ValidFrom: 30, ValidTo: 40}, Weight: 1},
	}
	if got := typedtest.Delta(h, history); !zset.Equal(got, want) {
		t.Fatalf("delta = %v, want %v", got, want)
	}
}

func TestAutoCDCIgnoresStaleAndDuplicateEvents(t *testing.T) {
	src := typedtest.NewSource[event]("events")
	p, current, history := cdcPipeline(src)
	h := typedtest.MustNew(t, p)

	src.Insert(upsert(1, 5, "new"))
	h.MustStep(t)
	src.Insert(upsert(1, 4, "old"), upsert(1, 5, "dup"))
	h.MustStep(t)
	if d := typedtest.Delta(h, current); len(d) != 0 {
		t.Fatalf("stale events changed SCD1: %v", d)
	}
	assertMultiset(t, "SCD1", typedtest.Contents(h, current), map[event]int64{upsert(1, 5, "new"): 1})
	// SCD2 inserts the older event into the history, but ignores the
	// duplicate sequence.
	assertMultiset(t, "SCD2", typedtest.Contents(h, history), map[typed.Versioned[event]]int64{
		{Row: upsert(1, 4, "old"), ValidFrom: 4, ValidTo: 5}:    1,
		{Row: upsert(1, 5, "new"), ValidFrom: 5, Current: true}: 1,
	})
}

// customer is the projection of an event that the AutoCDCAs tables store:
// no sequence and no delete flag.
type customer struct {
	ID   int64
	Name string
}

func toCustomer(e event) customer { return customer{ID: e.ID, Name: e.Name} }

func projectVersion(v typed.Versioned[event]) typed.Versioned[customer] {
	return typed.Versioned[customer]{Row: toCustomer(v.Row), ValidFrom: v.ValidFrom, ValidTo: v.ValidTo, Current: v.Current}
}

// The projected tables equal the projection of the reference, whatever the
// arrival order and the split into epochs.
func TestAutoCDCAsShuffledProperty(t *testing.T) {
	for seed := range 60 {
		evs := randomEvents(seed)
		src := typedtest.NewSource[event]("events")
		sink := typedtest.NewSink[customer]("export")
		p := typed.NewPipeline("cdc")
		events := p.Read(src)
		current := p.AutoCDCAs("current", events, toCustomer,
			typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted),
			typed.ExportTo[customer](sink))
		history := p.AutoCDCHistoryAs("history", events, toCustomer,
			typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted))
		h := typedtest.MustNew(t, p)
		rng := rngFor(seed + 2000)
		for sent := 0; sent < len(evs); {
			n := min(1+rng.IntN(4), len(evs)-sent)
			src.Insert(evs[sent : sent+n]...)
			sent += n
			h.MustStep(t)
			where := fmt.Sprintf("seed %d after %d events", seed, sent)
			so := evs[:sent]
			assertMultiset(t, where+" SCD1", typedtest.Contents(h, current),
				ref.Map(ref.SCD1(so, eventID, eventSeq, eventDeleted), toCustomer))
			assertMultiset(t, where+" SCD2", typedtest.Contents(h, history),
				ref.Map(ref.SCD2(so, eventID, eventSeq, eventDeleted), projectVersion))
		}
		assertMultiset(t, "sink", sink.Contents(), typedtest.Contents(h, current))
	}
}

// A newer event whose projection equals the stored row changes nothing.
func TestAutoCDCAsSkipsUnchangedProjection(t *testing.T) {
	src := typedtest.NewSource[event]("events")
	p := typed.NewPipeline("cdc")
	current := p.AutoCDCAs("current", p.Read(src), toCustomer,
		typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted))
	h := typedtest.MustNew(t, p)
	src.Insert(upsert(1, 1, "a"))
	h.MustStep(t)
	src.Insert(upsert(1, 2, "a"))
	h.MustStep(t)
	if d := typedtest.Delta(h, current); len(d) != 0 {
		t.Fatalf("delta = %v, want none", d)
	}
	assertMultiset(t, "current", typedtest.Contents(h, current), map[customer]int64{{ID: 1, Name: "a"}: 1})
}

// joinNames is a merge rule whose result depends on the order of the
// events, so a fold in the wrong order shows: the name becomes the names
// of the row's events, in sequence order.
func joinNames(target, source event) event {
	source.Name = target.Name + "+" + source.Name
	return source
}

// mergeReference folds the events of each key as ADR-0037 says: by
// sequence, the first to arrive counting among equal sequences; the first
// event after a delete (or of all) as it is, each later one merged onto
// the row so far, a delete ending the row. It returns the SCD type 1 and
// the SCD type 2 tables.
func mergeReference(events []event, merge func(target, source event) event) (map[event]int64, map[typed.Versioned[event]]int64) {
	byKey := map[int64][]event{}
	for _, arrived := range events {
		if slices.ContainsFunc(byKey[arrived.ID], func(seen event) bool { return seen.Seq == arrived.Seq }) {
			continue
		}
		byKey[arrived.ID] = append(byKey[arrived.ID], arrived)
	}
	current, history := map[event]int64{}, map[typed.Versioned[event]]int64{}
	for _, list := range byKey {
		slices.SortFunc(list, func(left, right event) int { return cmp.Compare(left.Seq, right.Seq) })
		var folded event
		live := false
		for index, item := range list {
			if item.Deleted {
				live = false
				continue
			}
			if live {
				folded = merge(folded, item)
			} else {
				folded, live = item, true
			}
			version := typed.Versioned[event]{Row: folded, ValidFrom: item.Seq, Current: index == len(list)-1}
			if !version.Current {
				version.ValidTo = list[index+1].Seq
			}
			history[version]++
		}
		if live {
			current[folded]++
		}
	}
	return current, history
}

// The merge rule of the typed API: over random events in random order,
// split at random into epochs, the SCD type 1 and type 2 tables with a
// rule, and their projections, equal the events folded in sequence order.
func TestAutoCDCOnUpdateProperty(t *testing.T) {
	for seed := range 60 {
		events := randomEvents(seed)
		// Some sequences twice: the first to arrive counts.
		for index := range len(events) / 3 {
			repeat := events[index*2]
			repeat.Name += "again"
			events = append(events, repeat)
		}
		source := typedtest.NewSource[event]("events")
		pipeline := typed.NewPipeline("cdc")
		read := pipeline.Read(source)
		options := []typed.Option{typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted), typed.OnUpdate(joinNames)}
		current := pipeline.AutoCDC("current", read, options...)
		history := pipeline.AutoCDCHistory("history", read, options...)
		projected := pipeline.AutoCDCAs("projected", read, toCustomer, options...)
		projectedHistory := pipeline.AutoCDCHistoryAs("projected_history", read, toCustomer, options...)
		harness := typedtest.MustNew(t, pipeline)
		rng := rngFor(seed + 3000)
		for sent := 0; sent < len(events); {
			count := min(1+rng.IntN(4), len(events)-sent)
			source.Insert(events[sent : sent+count]...)
			sent += count
			harness.MustStep(t)
			where := fmt.Sprintf("seed %d after %d events", seed, sent)
			wantCurrent, wantHistory := mergeReference(events[:sent], joinNames)
			assertMultiset(t, where+" SCD1", typedtest.Contents(harness, current), wantCurrent)
			assertMultiset(t, where+" SCD2", typedtest.Contents(harness, history), wantHistory)
			assertMultiset(t, where+" SCD1 projected", typedtest.Contents(harness, projected), ref.Map(wantCurrent, toCustomer))
			assertMultiset(t, where+" SCD2 projected", typedtest.Contents(harness, projectedHistory), ref.Map(wantHistory, projectVersion))
		}
	}
}

// A keep rule: the row keeps the name of its first event, and takes the
// rest from the latest one. A late event older than the first takes over
// the name.
func TestAutoCDCOnUpdateKeep(t *testing.T) {
	source := typedtest.NewSource[event]("events")
	pipeline := typed.NewPipeline("cdc")
	keep := func(target, source event) event {
		source.Name = target.Name
		return source
	}
	current := pipeline.AutoCDC("current", pipeline.Read(source),
		typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted), typed.OnUpdate(keep))
	harness := typedtest.MustNew(t, pipeline)
	source.Insert(upsert(1, 5, "first"), upsert(1, 7, "second"))
	harness.MustStep(t)
	assertMultiset(t, "in order", typedtest.Contents(harness, current), map[event]int64{{ID: 1, Seq: 7, Name: "first"}: 1})
	source.Insert(upsert(1, 2, "late"))
	harness.MustStep(t)
	assertMultiset(t, "after a late event", typedtest.Contents(harness, current), map[event]int64{{ID: 1, Seq: 7, Name: "late"}: 1})
	source.Insert(del(1, 8), upsert(1, 9, "again"))
	harness.MustStep(t)
	assertMultiset(t, "after a delete", typedtest.Contents(harness, current), map[event]int64{{ID: 1, Seq: 9, Name: "again"}: 1})
}

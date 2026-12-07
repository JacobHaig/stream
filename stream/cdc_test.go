package stream_test

import (
	"fmt"
	"testing"

	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/stream/streamtest"
	"github.com/uhstray-io/stream/stream/streamtest/ref"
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
func cdcPipeline(src stream.Source[event]) (*stream.Pipeline, stream.Stream[event], stream.Stream[stream.Versioned[event]]) {
	p := stream.NewPipeline("cdc")
	events := p.Read(src)
	current := p.AutoCDC("current", events,
		stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted))
	history := p.AutoCDCHistory("history", events,
		stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted))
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
		src := streamtest.NewSource[event]("events")
		p, current, history := cdcPipeline(src)
		h := streamtest.MustNew(t, p)
		rng := rngFor(seed + 1000)
		for sent := 0; sent < len(evs); {
			n := min(1+rng.IntN(4), len(evs)-sent)
			src.Insert(evs[sent : sent+n]...)
			sent += n
			h.MustStep(t)
			where := fmt.Sprintf("seed %d after %d events", seed, sent)
			so := evs[:sent]
			assertMultiset(t, where+" SCD1", streamtest.Contents(h, current), ref.SCD1(so, eventID, eventSeq, eventDeleted))
			assertMultiset(t, where+" SCD2", streamtest.Contents(h, history), ref.SCD2(so, eventID, eventSeq, eventDeleted))
		}
	}
}

func TestAutoCDCLateUpdateAfterDelete(t *testing.T) {
	src := streamtest.NewSource[event]("events")
	p, current, history := cdcPipeline(src)
	h := streamtest.MustNew(t, p)

	src.Insert(upsert(1, 1, "a"), del(1, 3))
	h.MustStep(t)
	assertMultiset(t, "after delete", streamtest.Contents(h, current), map[event]int64{})

	// A late update older than the delete must not bring the row back.
	src.Insert(upsert(1, 2, "late"))
	h.MustStep(t)
	assertMultiset(t, "after late update", streamtest.Contents(h, current), map[event]int64{})
	if d := streamtest.Delta(h, current); len(d) != 0 {
		t.Fatalf("late update changed the table: %v", d)
	}

	// The history gets the late version between the first one and the delete.
	assertMultiset(t, "history", streamtest.Contents(h, history), map[stream.Versioned[event]]int64{
		{Row: upsert(1, 1, "a"), ValidFrom: 1, ValidTo: 2}:    1,
		{Row: upsert(1, 2, "late"), ValidFrom: 2, ValidTo: 3}: 1,
	})

	// A newer update after the delete re-creates the row.
	src.Insert(upsert(1, 4, "back"))
	h.MustStep(t)
	assertMultiset(t, "after newer update", streamtest.Contents(h, current), map[event]int64{upsert(1, 4, "back"): 1})
}

func TestAutoCDCHistoryRepairsNeighbours(t *testing.T) {
	src := streamtest.NewSource[event]("events")
	p, _, history := cdcPipeline(src)
	h := streamtest.MustNew(t, p)

	src.Insert(upsert(7, 10, "a"), upsert(7, 30, "c"))
	h.MustStep(t)
	src.Insert(upsert(7, 20, "b"))
	h.MustStep(t)

	// Only the version before the late event changes: -old +new, plus the
	// new version itself.
	want := zset.Batch[stream.Versioned[event]]{
		{Row: stream.Versioned[event]{Row: upsert(7, 10, "a"), ValidFrom: 10, ValidTo: 30}, Weight: -1},
		{Row: stream.Versioned[event]{Row: upsert(7, 10, "a"), ValidFrom: 10, ValidTo: 20}, Weight: 1},
		{Row: stream.Versioned[event]{Row: upsert(7, 20, "b"), ValidFrom: 20, ValidTo: 30}, Weight: 1},
	}
	if got := streamtest.Delta(h, history); !zset.Equal(got, want) {
		t.Fatalf("delta = %v, want %v", got, want)
	}

	// A delete closes the current version.
	src.Insert(del(7, 40))
	h.MustStep(t)
	want = zset.Batch[stream.Versioned[event]]{
		{Row: stream.Versioned[event]{Row: upsert(7, 30, "c"), ValidFrom: 30, Current: true}, Weight: -1},
		{Row: stream.Versioned[event]{Row: upsert(7, 30, "c"), ValidFrom: 30, ValidTo: 40}, Weight: 1},
	}
	if got := streamtest.Delta(h, history); !zset.Equal(got, want) {
		t.Fatalf("delta = %v, want %v", got, want)
	}
}

func TestAutoCDCIgnoresStaleAndDuplicateEvents(t *testing.T) {
	src := streamtest.NewSource[event]("events")
	p, current, history := cdcPipeline(src)
	h := streamtest.MustNew(t, p)

	src.Insert(upsert(1, 5, "new"))
	h.MustStep(t)
	src.Insert(upsert(1, 4, "old"), upsert(1, 5, "dup"))
	h.MustStep(t)
	if d := streamtest.Delta(h, current); len(d) != 0 {
		t.Fatalf("stale events changed SCD1: %v", d)
	}
	assertMultiset(t, "SCD1", streamtest.Contents(h, current), map[event]int64{upsert(1, 5, "new"): 1})
	// SCD2 inserts the older event into the history, but ignores the
	// duplicate sequence.
	assertMultiset(t, "SCD2", streamtest.Contents(h, history), map[stream.Versioned[event]]int64{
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

func projectVersion(v stream.Versioned[event]) stream.Versioned[customer] {
	return stream.Versioned[customer]{Row: toCustomer(v.Row), ValidFrom: v.ValidFrom, ValidTo: v.ValidTo, Current: v.Current}
}

// The projected tables equal the projection of the reference, whatever the
// arrival order and the split into epochs.
func TestAutoCDCAsShuffledProperty(t *testing.T) {
	for seed := range 60 {
		evs := randomEvents(seed)
		src := streamtest.NewSource[event]("events")
		sink := streamtest.NewSink[customer]("export")
		p := stream.NewPipeline("cdc")
		events := p.Read(src)
		current := p.AutoCDCAs("current", events, toCustomer,
			stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted),
			stream.ExportTo[customer](sink))
		history := p.AutoCDCHistoryAs("history", events, toCustomer,
			stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted))
		h := streamtest.MustNew(t, p)
		rng := rngFor(seed + 2000)
		for sent := 0; sent < len(evs); {
			n := min(1+rng.IntN(4), len(evs)-sent)
			src.Insert(evs[sent : sent+n]...)
			sent += n
			h.MustStep(t)
			where := fmt.Sprintf("seed %d after %d events", seed, sent)
			so := evs[:sent]
			assertMultiset(t, where+" SCD1", streamtest.Contents(h, current),
				ref.Map(ref.SCD1(so, eventID, eventSeq, eventDeleted), toCustomer))
			assertMultiset(t, where+" SCD2", streamtest.Contents(h, history),
				ref.Map(ref.SCD2(so, eventID, eventSeq, eventDeleted), projectVersion))
		}
		assertMultiset(t, "sink", sink.Contents(), streamtest.Contents(h, current))
	}
}

// A newer event whose projection equals the stored row changes nothing.
func TestAutoCDCAsSkipsUnchangedProjection(t *testing.T) {
	src := streamtest.NewSource[event]("events")
	p := stream.NewPipeline("cdc")
	current := p.AutoCDCAs("current", p.Read(src), toCustomer,
		stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted))
	h := streamtest.MustNew(t, p)
	src.Insert(upsert(1, 1, "a"))
	h.MustStep(t)
	src.Insert(upsert(1, 2, "a"))
	h.MustStep(t)
	if d := streamtest.Delta(h, current); len(d) != 0 {
		t.Fatalf("delta = %v, want none", d)
	}
	assertMultiset(t, "current", streamtest.Contents(h, current), map[customer]int64{{ID: 1, Name: "a"}: 1})
}

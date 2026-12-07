package stream_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/stream/streamtest"
	"github.com/uhstray-io/stream/zset"
)

func valIsSmall(i item) bool { return i.Val < 100 }

func TestExpectationPolicies(t *testing.T) {
	src := streamtest.NewSource[item]("items")
	p := stream.NewPipeline("expect")
	in := p.Read(src)
	warned := p.StreamingTable("warned", in, stream.Expect("positive", positive, stream.Warn))
	dropped := p.StreamingTable("dropped", in,
		stream.Expect("positive", positive, stream.Drop),
		stream.Expect("small", valIsSmall, stream.Warn))
	h := streamtest.MustNew(t, p)

	src.Push(zset.Batch[item]{
		{Row: item{ID: 1, Val: 5}, Weight: 1},
		{Row: item{ID: 2, Val: -5}, Weight: 2},
		{Row: item{ID: 3, Val: 500}, Weight: 1},
	})
	h.MustStep(t)

	if got := len(streamtest.Contents(h, warned)); got != 3 {
		t.Errorf("Warn kept %d rows, want 3", got)
	}
	assertMultiset(t, "dropped", streamtest.Contents(h, dropped), map[item]int64{{ID: 1, Val: 5}: 1, {ID: 3, Val: 500}: 1})

	want := []streamtest.ExpectationCount{{Name: "positive", Policy: stream.Warn, Passed: 2, Failed: 2}}
	if got := h.Expectations("warned"); !reflect.DeepEqual(got, want) {
		t.Errorf("warned counts = %+v, want %+v", got, want)
	}
	want = []streamtest.ExpectationCount{
		{Name: "positive", Policy: stream.Drop, Passed: 2, Failed: 2},
		{Name: "small", Policy: stream.Warn, Passed: 3, Failed: 1},
	}
	if got := h.Expectations("dropped"); !reflect.DeepEqual(got, want) {
		t.Errorf("dropped counts = %+v, want %+v", got, want)
	}
}

func TestExpectationFailRollsBack(t *testing.T) {
	src := streamtest.NewSource[item]("items")
	sink := streamtest.NewSink[item]("export")
	p := stream.NewPipeline("expect")
	in := p.Read(src)
	totals := p.MaterializedView("totals", in.GroupBy(itemKey).Sum(itemVal))
	strict := p.StreamingTable("strict", in,
		stream.Expect("positive", positive, stream.Fail), stream.ExportTo[item](sink))
	h := streamtest.MustNew(t, p)

	src.Insert(item{ID: 1, Val: 5})
	h.MustStep(t)
	before := streamtest.Contents(h, totals)

	src.Insert(item{ID: 2, Val: 7}, item{ID: 3, Val: -1})
	err := h.Step(context.Background())
	var ee *stream.ExpectationError
	if !errors.As(err, &ee) {
		t.Fatalf("Step error = %v, want an ExpectationError", err)
	}
	if ee.Table != "strict" || ee.Expectation != "positive" || ee.Failed != 1 || ee.Row != (item{ID: 3, Val: -1}) {
		t.Errorf("error = %+v", ee)
	}
	// Nothing of the failed epoch is visible, and state rolled back.
	if h.Epoch() != 1 || len(sink.Epochs()) != 1 {
		t.Errorf("epoch = %d, sink epochs = %v; want 1 and [1]", h.Epoch(), sink.Epochs())
	}
	assertMultiset(t, "strict", streamtest.Contents(h, strict), map[item]int64{{ID: 1, Val: 5}: 1})
	assertMultiset(t, "totals", streamtest.Contents(h, totals), before)
}

func TestStreamingTableRejectsRetractionsAtRunTime(t *testing.T) {
	src := streamtest.NewSource[item]("items") // claims to be append-only
	p := stream.NewPipeline("append")
	p.StreamingTable("items", p.Read(src))
	h := streamtest.MustNew(t, p)
	src.Insert(item{ID: 1})
	h.MustStep(t)
	src.Delete(item{ID: 1})
	if err := h.Step(context.Background()); !errors.Is(err, stream.ErrNotAppendOnly) {
		t.Fatalf("Step error = %v, want ErrNotAppendOnly", err)
	}
}

func TestExportTo(t *testing.T) {
	src := streamtest.NewSource[item]("items").AllowRetractions()
	sink := streamtest.NewSink[stream.KV[int64, int64]]("sums")
	p := stream.NewPipeline("export")
	sums := p.MaterializedView("sums", p.Read(src).GroupBy(itemKey).Sum(itemVal), stream.ExportTo[stream.KV[int64, int64]](sink))
	h := streamtest.MustNew(t, p)
	g := newGen(rngFor(1), randItem)
	for range 5 {
		src.Push(g.next())
		h.MustStep(t)
	}
	for i, d := range streamtest.Deltas(h, sums) {
		if got := sink.Delta(uint64(i + 1)); !reflect.DeepEqual(got, d) {
			t.Fatalf("epoch %d: sink got %v, table delta %v", i+1, got, d)
		}
	}
	assertMultiset(t, "sink", sink.Contents(), streamtest.Contents(h, sums))
}

func TestLocations(t *testing.T) {
	src := streamtest.NewSource[item]("items")
	p := stream.NewPipeline("loc", stream.Storage("s3://lake/sales/?region=eu-west-1"))
	in := p.Read(src)
	p.StreamingTable("a", in)
	p.StreamingTable("b", in, stream.Location("file:///tmp/b"))
	h := streamtest.MustNew(t, p)
	if got := h.Location("a"); got != "s3://lake/sales/a?region=eu-west-1" {
		t.Errorf("a: %q", got)
	}
	if got := h.Location("b"); got != "file:///tmp/b" {
		t.Errorf("b: %q", got)
	}
}

func TestStreamLocation(t *testing.T) {
	const storage = "s3://b/lake?region=x"
	p := stream.NewPipeline("loc", stream.Storage(storage))
	in := p.Read(streamtest.NewSource[item]("items"))
	orders := p.StreamingTable("orders", in)
	view := p.MaterializedView("view", in.GroupBy(itemKey).Count(), stream.Location("mem://elsewhere/v"))
	e := p.Read(streamtest.NewSource[event]("events"))
	cdc := p.AutoCDCAs("customers", e, toCustomer, stream.Key(eventID), stream.SequenceBy(eventSeq))
	hist := p.AutoCDCHistory("history", e, stream.Key(eventID), stream.SequenceBy(eventSeq))
	tests := []struct{ got, want string }{
		{orders.Location(), "s3://b/lake/orders?region=x"},
		{orders.Location(), stream.TableLocation(storage, "orders")},
		{view.Location(), "mem://elsewhere/v"},
		{cdc.Location(), "s3://b/lake/customers?region=x"},
		{hist.Location(), "s3://b/lake/history?region=x"},
		{in.Location(), ""},
		{in.Filter(positive).Location(), ""},
		{stream.TableLocation("", "t"), ""},
		{stream.TableLocation("/data/lake/", "t"), "/data/lake/t"},
		{stream.TableLocation("mem://x", "t"), "mem://x/t"},
	}
	for i, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("case %d: got %q, want %q", i, tt.got, tt.want)
		}
	}
	// The stream's location is the one the built graph (and so the engine) uses.
	h := streamtest.MustNew(t, p)
	for _, s := range []string{orders.Location(), view.Location(), cdc.Location(), hist.Location()} {
		found := false
		for _, name := range h.Tables() {
			found = found || h.Location(name) == s
		}
		if !found {
			t.Errorf("location %q is not a table location of the graph", s)
		}
	}
}

func itemName(i item) string { return "x" }

func TestBuildValidation(t *testing.T) {
	appendOnly := func() stream.Source[item] { return streamtest.NewSource[item]("items") }
	retracting := func() stream.Source[item] { return streamtest.NewSource[item]("items").AllowRetractions() }
	tests := []struct {
		name   string
		define func(p *stream.Pipeline)
		want   string // substring of the error; "" means Build succeeds
	}{
		{"no tables", func(p *stream.Pipeline) { p.Read(appendOnly()) }, "no tables"},
		{"ok", func(p *stream.Pipeline) { p.StreamingTable("t", p.Read(appendOnly())) }, ""},
		{"duplicate table", func(p *stream.Pipeline) {
			s := p.Read(appendOnly())
			p.StreamingTable("t", s)
			p.MaterializedView("t", s)
		}, "already exists"},
		{"duplicate source", func(p *stream.Pipeline) {
			p.StreamingTable("a", p.Read(appendOnly()))
			p.StreamingTable("b", p.Read(appendOnly()))
		}, "already read"},
		{"bad table name", func(p *stream.Pipeline) { p.StreamingTable("a/b", p.Read(appendOnly())) }, "invalid name"},
		{"streaming table over aggregate", func(p *stream.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()).GroupBy(itemKey).Count())
		}, "not append-only (Count updates its results)"},
		{"streaming table over retracting source", func(p *stream.Pipeline) {
			p.StreamingTable("t", p.Read(retracting()))
		}, "not append-only"},
		{"streaming table over left join", func(p *stream.Pipeline) {
			o := p.Read(streamtest.NewSource[other]("o"))
			p.StreamingTable("t", stream.LeftJoin(p.Read(appendOnly()), o, itemKey, otherKey))
		}, "LeftJoin retracts"},
		{"streaming table over anti join", func(p *stream.Pipeline) {
			o := p.Read(streamtest.NewSource[other]("o"))
			p.StreamingTable("t", p.Read(appendOnly()).AntiJoin(o, itemKey, otherKey))
		}, "AntiJoin retracts"},
		{"streaming table over inner join of append-only streams", func(p *stream.Pipeline) {
			o := p.Read(streamtest.NewSource[other]("o"))
			p.StreamingTable("t", stream.Join(p.Read(appendOnly()), o, itemKey, otherKey))
		}, ""},
		{"streaming table over lookup join of a view", func(p *stream.Pipeline) {
			v := p.MaterializedView("v", p.Read(streamtest.NewSource[other]("o")).DistinctBy(otherKey))
			p.StreamingTable("t", stream.LookupJoin(p.Read(appendOnly()), v, itemKey, otherKey))
		}, ""},
		{"streaming table over a view of an aggregate", func(p *stream.Pipeline) {
			v := p.MaterializedView("v", p.Read(appendOnly()).GroupBy(itemKey).Count())
			p.StreamingTable("t", v)
		}, "not append-only"},
		{"auto cdc without key", func(p *stream.Pipeline) {
			p.AutoCDC("t", p.Read(streamtest.NewSource[event]("e")), stream.SequenceBy(eventSeq))
		}, "Key option is required"},
		{"auto cdc without sequence", func(p *stream.Pipeline) {
			p.AutoCDCHistory("t", p.Read(streamtest.NewSource[event]("e")), stream.Key(eventID))
		}, "SequenceBy option is required"},
		{"auto cdc over retractions", func(p *stream.Pipeline) {
			e := streamtest.NewSource[event]("e").AllowRetractions()
			p.AutoCDC("t", p.Read(e), stream.Key(eventID), stream.SequenceBy(eventSeq))
		}, "change events cannot be retracted"},
		{"auto cdc with nil projection", func(p *stream.Pipeline) {
			p.AutoCDCAs("t", p.Read(streamtest.NewSource[event]("e")), (func(event) customer)(nil),
				stream.Key(eventID), stream.SequenceBy(eventSeq))
		}, "the projection is nil"},
		{"auto cdc as with a sink of events", func(p *stream.Pipeline) {
			p.AutoCDCAs("t", p.Read(streamtest.NewSource[event]("e")), toCustomer,
				stream.Key(eventID), stream.SequenceBy(eventSeq), stream.ExportTo[event](streamtest.NewSink[event]("s")))
		}, "ExportTo for rows of type stream_test.event does not match"},
		{"key on streaming table", func(p *stream.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()), stream.Key(itemKey))
		}, "Key applies only to AutoCDC"},
		{"expectation for another row type", func(p *stream.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()), stream.Expect("x", eventDeleted, stream.Drop))
		}, `Expect("x") for rows of type stream_test.event does not match`},
		{"invalid policy", func(p *stream.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()), stream.Expect("x", positive, stream.Policy(9)))
		}, "invalid policy"},
		{"duplicate expectation", func(p *stream.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()),
				stream.Expect("x", positive, stream.Drop), stream.Expect("x", positive, stream.Warn))
		}, "given twice"},
		{"nil function", func(p *stream.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()).Filter(nil))
		}, "Filter: the function is nil"},
		{"stream from another pipeline", func(p *stream.Pipeline) {
			q := stream.NewPipeline("other")
			p.StreamingTable("t", q.Read(appendOnly()))
		}, `belongs to pipeline "other"`},
		{"bad parallelism", func(p *stream.Pipeline) {
			stream.Parallelism(0)(p)
			p.StreamingTable("t", p.Read(appendOnly()))
		}, "Parallelism(0)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := stream.NewPipeline("p")
			tt.define(p)
			_, err := p.Build()
			switch {
			case tt.want == "" && err != nil:
				t.Fatalf("Build: %v", err)
			case tt.want != "" && err == nil:
				t.Fatalf("Build succeeded, want error containing %q", tt.want)
			case tt.want != "" && !strings.Contains(err.Error(), tt.want):
				t.Fatalf("Build error = %v\nwant it to contain %q", err, tt.want)
			}
		})
	}
}

func TestBuildReportsAllErrors(t *testing.T) {
	p := stream.NewPipeline("p")
	p.StreamingTable("t", p.Read(streamtest.NewSource[item]("items")).GroupBy(itemKey).Count())
	p.AutoCDC("c", p.Read(streamtest.NewSource[event]("e")))
	_, err := p.Build()
	if err == nil {
		t.Fatal("Build succeeded")
	}
	for _, want := range []string{"not append-only", "Key option is required", "SequenceBy option is required"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %q:\n%v", want, err)
		}
	}
}

// statefulPipeline uses every stateful operator.
func statefulPipeline(items stream.Source[item], others stream.Source[other], events stream.Source[event]) *stream.Pipeline {
	p := stream.NewPipeline("stateful", stream.Parallelism(4))
	a, b := p.Read(items), p.Read(others)
	p.MaterializedView("join", stream.Join(a, b, itemKey, otherKey))
	p.MaterializedView("left", stream.LeftJoin(a, b, itemKey, otherKey))
	p.MaterializedView("full", stream.FullJoin(a, b, itemKey, otherKey))
	p.MaterializedView("semi", a.SemiJoin(b, itemKey, otherKey))
	p.MaterializedView("anti", a.AntiJoin(b, itemKey, otherKey))
	p.MaterializedView("lookup", stream.LookupJoin(a, b, itemKey, otherKey))
	p.MaterializedView("distinct", a.DistinctBy(itemKey))
	p.MaterializedView("count", a.GroupBy(itemKey).Count())
	p.MaterializedView("min", a.GroupBy(itemKey).Min(itemVal))
	p.MaterializedView("max", a.GroupBy(itemKey).Max(itemVal))
	p.MaterializedView("avg", a.GroupBy(itemKey).Avg(valFloat))
	p.MaterializedView("squares", a.GroupBy(itemKey).Aggregate(stream.Aggregator[item, int64, int64](sumOfSquares{})))
	e := p.Read(events)
	p.AutoCDC("scd1", e, stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted))
	p.AutoCDCHistory("scd2", e, stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted))
	p.AutoCDCAs("scd1_projected", e, toCustomer, stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted))
	p.AutoCDCHistoryAs("scd2_projected", e, toCustomer, stream.Key(eventID), stream.SequenceBy(eventSeq), stream.DeleteWhen(eventDeleted))
	return p
}

// traces returns the trace of every table.
func traces(h *streamtest.Harness) map[string]string {
	out := map[string]string{}
	for _, name := range h.Tables() {
		out[name] = h.Trace(name)
	}
	return out
}

// A run restored from a checkpoint produces exactly the same deltas (same
// rows, same order) as the run that wrote the checkpoint.
func TestSnapshotRestoreRoundTrip(t *testing.T) {
	for seed := range 10 {
		rng := rngFor(seed)
		items := streamtest.NewSource[item]("items").AllowRetractions()
		others := streamtest.NewSource[other]("others").AllowRetractions()
		events := streamtest.NewSource[event]("events")
		p := statefulPipeline(items, others, events)
		gi, go_ := newGen(rng, randItem), newGen(rng, randOther)
		evs := randomEvents(seed)
		push := func(epoch int) {
			items.Push(gi.next())
			others.Push(go_.next())
			if epoch < len(evs) {
				events.Insert(evs[epoch])
			}
		}

		a := streamtest.MustNew(t, p)
		for epoch := range 5 {
			push(epoch)
			a.MustStep(t)
		}
		cp, err := a.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		b := streamtest.MustNew(t, p)
		if err := b.Restore(cp); err != nil {
			t.Fatal(err)
		}
		for epoch := 5; epoch < 10; epoch++ {
			push(epoch)
			a.MustStep(t)
			b.MustStep(t)
		}
		if da, db := traces(a), traces(b); !reflect.DeepEqual(da, db) {
			for name := range da {
				if da[name] != db[name] {
					t.Fatalf("seed %d: table %s differs after restore:\noriginal: %s\nrestored: %s", seed, name, da[name], db[name])
				}
			}
		}
	}
}

// The output does not depend on Parallelism: deltas are identical, in order.
func TestParallelExecIsDeterministic(t *testing.T) {
	items := streamtest.NewSource[item]("items").AllowRetractions()
	others := streamtest.NewSource[other]("others").AllowRetractions()
	events := streamtest.NewSource[event]("events")
	rng := rngFor(42)
	gi, go_ := newGen(rng, randItem), newGen(rng, randOther)
	for _, e := range randomEvents(42) {
		events.Insert(e)
		items.Push(gi.next())
		others.Push(go_.next())
	}
	run := func(par int) map[string]string {
		p := statefulPipeline(items, others, events)
		stream.Parallelism(par)(p)
		h := streamtest.MustNew(t, p)
		for h.Epoch() < uint64(items.Len()) {
			h.MustStep(t)
		}
		return traces(h)
	}
	if seq, par := run(1), run(8); !reflect.DeepEqual(seq, par) {
		t.Fatal("parallel and sequential runs differ")
	}
}

func TestRestoreRejectsAnotherPipeline(t *testing.T) {
	src := streamtest.NewSource[item]("items")
	p := stream.NewPipeline("one")
	p.MaterializedView("c", p.Read(src).GroupBy(itemKey).Count())
	q := stream.NewPipeline("one")
	q.MaterializedView("c", q.Read(src).DistinctBy(itemKey))
	cp, err := streamtest.MustNew(t, p).Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := streamtest.MustNew(t, q).Restore(cp); err == nil {
		t.Fatal("Restore succeeded on a different pipeline")
	}
}

func TestSourceOriginIsTheReadSource(t *testing.T) {
	src := streamtest.NewSource[item]("items")
	p := stream.NewPipeline("origin")
	p.StreamingTable("t", p.Read(src))
	g, err := p.Build()
	if err != nil {
		t.Fatal(err)
	}
	if got := g.Sources()[0].Origin(); got != stream.Source[item](src) {
		t.Fatalf("Origin = %v, want the source given to Read", got)
	}
}

// An ExportTo sink that implements stream.ResettableSink is reachable as a
// dataflow.Resetter from the built graph, and Reset reaches the typed sink.
func TestExportToResettableSink(t *testing.T) {
	src := streamtest.NewSource[item]("items")
	sink := streamtest.NewSink[item]("export")
	p := stream.NewPipeline("reset")
	p.StreamingTable("t", p.Read(src), stream.ExportTo[item](sink))
	g, err := p.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s := g.Tables()[0].Sinks()[0]
	if err := s.Commit(ctx, 1, zset.Insert(item{ID: 1})); err != nil {
		t.Fatal(err)
	}
	r, ok := s.(dataflow.Resetter)
	if !ok {
		t.Fatal("the erased sink is not a dataflow.Resetter")
	}
	if err := r.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sink.Epochs()) != 0 || len(sink.Contents()) != 0 {
		t.Fatalf("sink not reset: epochs %v", sink.Epochs())
	}
}

package typed_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/typed/typedtest"
	"github.com/uhstray-io/stream/zset"
)

func valIsSmall(i item) bool { return i.Val < 100 }

func TestExpectationPolicies(t *testing.T) {
	src := typedtest.NewSource[item]("items")
	p := typed.NewPipeline("expect")
	in := p.Read(src)
	warned := p.StreamingTable("warned", in, typed.Expect("positive", positive, typed.Warn))
	dropped := p.StreamingTable("dropped", in,
		typed.Expect("positive", positive, typed.Drop),
		typed.Expect("small", valIsSmall, typed.Warn))
	h := typedtest.MustNew(t, p)

	src.Push(zset.Batch[item]{
		{Row: item{ID: 1, Val: 5}, Weight: 1},
		{Row: item{ID: 2, Val: -5}, Weight: 2},
		{Row: item{ID: 3, Val: 500}, Weight: 1},
	})
	h.MustStep(t)

	if got := len(typedtest.Contents(h, warned)); got != 3 {
		t.Errorf("Warn kept %d rows, want 3", got)
	}
	assertMultiset(t, "dropped", typedtest.Contents(h, dropped), map[item]int64{{ID: 1, Val: 5}: 1, {ID: 3, Val: 500}: 1})

	want := []typedtest.ExpectationCount{{Name: "positive", Policy: typed.Warn, Passed: 2, Failed: 2}}
	if got := h.Expectations("warned"); !reflect.DeepEqual(got, want) {
		t.Errorf("warned counts = %+v, want %+v", got, want)
	}
	want = []typedtest.ExpectationCount{
		{Name: "positive", Policy: typed.Drop, Passed: 2, Failed: 2},
		{Name: "small", Policy: typed.Warn, Passed: 3, Failed: 1},
	}
	if got := h.Expectations("dropped"); !reflect.DeepEqual(got, want) {
		t.Errorf("dropped counts = %+v, want %+v", got, want)
	}
}

func TestExpectationFailRollsBack(t *testing.T) {
	src := typedtest.NewSource[item]("items")
	sink := typedtest.NewSink[item]("export")
	p := typed.NewPipeline("expect")
	in := p.Read(src)
	totals := p.MaterializedView("totals", in.GroupBy(itemKey).Sum(itemVal))
	strict := p.StreamingTable("strict", in,
		typed.Expect("positive", positive, typed.Fail), typed.ExportTo[item](sink))
	h := typedtest.MustNew(t, p)

	src.Insert(item{ID: 1, Val: 5})
	h.MustStep(t)
	before := typedtest.Contents(h, totals)

	src.Insert(item{ID: 2, Val: 7}, item{ID: 3, Val: -1})
	err := h.Step(context.Background())
	var ee *typed.ExpectationError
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
	assertMultiset(t, "strict", typedtest.Contents(h, strict), map[item]int64{{ID: 1, Val: 5}: 1})
	assertMultiset(t, "totals", typedtest.Contents(h, totals), before)
}

// TestExpectationErrorNamesTableOnce checks the message a user reads. The
// graph prefixes a node error with the node's label ("table orders"), so the
// error itself must not repeat it.
func TestExpectationErrorNamesTableOnce(t *testing.T) {
	src := typedtest.NewSource[item]("items")
	p := typed.NewPipeline("expect")
	p.StreamingTable("orders", p.Read(src), typed.Expect("positive", positive, typed.Fail))
	h := typedtest.MustNew(t, p)
	src.Insert(item{ID: 3, Val: -1})

	err := h.Step(context.Background())
	if err == nil {
		t.Fatal("Step succeeded, want an ExpectationError")
	}
	msg := err.Error()
	if n := strings.Count(msg, "table orders"); n != 1 {
		t.Errorf("message names the table %d times, want 1: %s", n, msg)
	}
	if !strings.HasPrefix(msg, "table orders: expectation positive failed") {
		t.Errorf("message = %q", msg)
	}
	var ee *typed.ExpectationError
	if !errors.As(err, &ee) || ee.Table != "orders" {
		t.Errorf("errors.As lost the table name: %+v", ee)
	}
}

func TestStreamingTableRejectsRetractionsAtRunTime(t *testing.T) {
	src := typedtest.NewSource[item]("items") // claims to be append-only
	p := typed.NewPipeline("append")
	p.StreamingTable("items", p.Read(src))
	h := typedtest.MustNew(t, p)
	src.Insert(item{ID: 1})
	h.MustStep(t)
	src.Delete(item{ID: 1})
	if err := h.Step(context.Background()); !errors.Is(err, typed.ErrNotAppendOnly) {
		t.Fatalf("Step error = %v, want ErrNotAppendOnly", err)
	}
}

func TestExportTo(t *testing.T) {
	src := typedtest.NewSource[item]("items").AllowRetractions()
	sink := typedtest.NewSink[typed.KV[int64, int64]]("sums")
	p := typed.NewPipeline("export")
	sums := p.MaterializedView("sums", p.Read(src).GroupBy(itemKey).Sum(itemVal), typed.ExportTo[typed.KV[int64, int64]](sink))
	h := typedtest.MustNew(t, p)
	g := newGen(rngFor(1), randItem)
	for range 5 {
		src.Push(g.next())
		h.MustStep(t)
	}
	for i, d := range typedtest.Deltas(h, sums) {
		if got := sink.Delta(uint64(i + 1)); !reflect.DeepEqual(got, d) {
			t.Fatalf("epoch %d: sink got %v, table delta %v", i+1, got, d)
		}
	}
	assertMultiset(t, "sink", sink.Contents(), typedtest.Contents(h, sums))
}

func TestLocations(t *testing.T) {
	src := typedtest.NewSource[item]("items")
	p := typed.NewPipeline("loc", typed.Storage("s3://lake/sales/?region=eu-west-1"))
	in := p.Read(src)
	p.StreamingTable("a", in)
	p.StreamingTable("b", in, typed.Location("file:///tmp/b"))
	h := typedtest.MustNew(t, p)
	if got := h.Location("a"); got != "s3://lake/sales/a?region=eu-west-1" {
		t.Errorf("a: %q", got)
	}
	if got := h.Location("b"); got != "file:///tmp/b" {
		t.Errorf("b: %q", got)
	}
}

func TestStreamLocation(t *testing.T) {
	const storage = "s3://b/lake?region=x"
	p := typed.NewPipeline("loc", typed.Storage(storage))
	in := p.Read(typedtest.NewSource[item]("items"))
	orders := p.StreamingTable("orders", in)
	view := p.MaterializedView("view", in.GroupBy(itemKey).Count(), typed.Location("mem://elsewhere/v"))
	e := p.Read(typedtest.NewSource[event]("events"))
	cdc := p.AutoCDCAs("customers", e, toCustomer, typed.Key(eventID), typed.SequenceBy(eventSeq))
	hist := p.AutoCDCHistory("history", e, typed.Key(eventID), typed.SequenceBy(eventSeq))
	tests := []struct{ got, want string }{
		{orders.Location(), "s3://b/lake/orders?region=x"},
		{orders.Location(), dataflow.TableLocation(storage, "orders")},
		{view.Location(), "mem://elsewhere/v"},
		{cdc.Location(), "s3://b/lake/customers?region=x"},
		{hist.Location(), "s3://b/lake/history?region=x"},
		{in.Location(), ""},
		{in.Filter(positive).Location(), ""},
		{dataflow.TableLocation("", "t"), ""},
		{dataflow.TableLocation("/data/lake/", "t"), "/data/lake/t"},
		{dataflow.TableLocation("mem://x", "t"), "mem://x/t"},
	}
	for i, tt := range tests {
		if tt.got != tt.want {
			t.Errorf("case %d: got %q, want %q", i, tt.got, tt.want)
		}
	}
	// The stream's location is the one the built graph (and so the engine) uses.
	h := typedtest.MustNew(t, p)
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
	appendOnly := func() typed.Source[item] { return typedtest.NewSource[item]("items") }
	retracting := func() typed.Source[item] { return typedtest.NewSource[item]("items").AllowRetractions() }
	tests := []struct {
		name   string
		define func(p *typed.Pipeline)
		want   string // substring of the error; "" means Build succeeds
	}{
		{"no tables", func(p *typed.Pipeline) { p.Read(appendOnly()) }, "no tables"},
		{"ok", func(p *typed.Pipeline) { p.StreamingTable("t", p.Read(appendOnly())) }, ""},
		{"duplicate table", func(p *typed.Pipeline) {
			s := p.Read(appendOnly())
			p.StreamingTable("t", s)
			p.MaterializedView("t", s)
		}, "already exists"},
		{"duplicate source", func(p *typed.Pipeline) {
			p.StreamingTable("a", p.Read(appendOnly()))
			p.StreamingTable("b", p.Read(appendOnly()))
		}, "already read"},
		{"bad table name", func(p *typed.Pipeline) { p.StreamingTable("a/b", p.Read(appendOnly())) }, "invalid name"},
		{"streaming table over aggregate", func(p *typed.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()).GroupBy(itemKey).Count())
		}, "not append-only (Count updates its results)"},
		{"streaming table over retracting source", func(p *typed.Pipeline) {
			p.StreamingTable("t", p.Read(retracting()))
		}, "not append-only"},
		{"streaming table over left join", func(p *typed.Pipeline) {
			o := p.Read(typedtest.NewSource[other]("o"))
			p.StreamingTable("t", typed.LeftJoin(p.Read(appendOnly()), o, itemKey, otherKey))
		}, "LeftJoin retracts"},
		{"streaming table over anti join", func(p *typed.Pipeline) {
			o := p.Read(typedtest.NewSource[other]("o"))
			p.StreamingTable("t", p.Read(appendOnly()).AntiJoin(o, itemKey, otherKey))
		}, "AntiJoin retracts"},
		{"streaming table over inner join of append-only streams", func(p *typed.Pipeline) {
			o := p.Read(typedtest.NewSource[other]("o"))
			p.StreamingTable("t", typed.Join(p.Read(appendOnly()), o, itemKey, otherKey))
		}, ""},
		{"streaming table over lookup join of a view", func(p *typed.Pipeline) {
			v := p.MaterializedView("v", p.Read(typedtest.NewSource[other]("o")).DistinctBy(otherKey))
			p.StreamingTable("t", typed.LookupJoin(p.Read(appendOnly()), v, itemKey, otherKey))
		}, ""},
		{"streaming table over a view of an aggregate", func(p *typed.Pipeline) {
			v := p.MaterializedView("v", p.Read(appendOnly()).GroupBy(itemKey).Count())
			p.StreamingTable("t", v)
		}, "not append-only"},
		{"auto cdc without key", func(p *typed.Pipeline) {
			p.AutoCDC("t", p.Read(typedtest.NewSource[event]("e")), typed.SequenceBy(eventSeq))
		}, "Key option is required"},
		{"auto cdc without sequence", func(p *typed.Pipeline) {
			p.AutoCDCHistory("t", p.Read(typedtest.NewSource[event]("e")), typed.Key(eventID))
		}, "SequenceBy option is required"},
		{"auto cdc over retractions", func(p *typed.Pipeline) {
			e := typedtest.NewSource[event]("e").AllowRetractions()
			p.AutoCDC("t", p.Read(e), typed.Key(eventID), typed.SequenceBy(eventSeq))
		}, "change events cannot be retracted"},
		{"auto cdc with nil projection", func(p *typed.Pipeline) {
			p.AutoCDCAs("t", p.Read(typedtest.NewSource[event]("e")), (func(event) customer)(nil),
				typed.Key(eventID), typed.SequenceBy(eventSeq))
		}, "the projection is nil"},
		{"auto cdc as with a sink of events", func(p *typed.Pipeline) {
			p.AutoCDCAs("t", p.Read(typedtest.NewSource[event]("e")), toCustomer,
				typed.Key(eventID), typed.SequenceBy(eventSeq), typed.ExportTo[event](typedtest.NewSink[event]("s")))
		}, "ExportTo for rows of type typed_test.event does not match"},
		{"merge rule on streaming table", func(pipeline *typed.Pipeline) {
			pipeline.StreamingTable("t", pipeline.Read(appendOnly()), typed.OnUpdate(func(target, _ item) item { return target }))
		}, "OnUpdate applies only to AutoCDC"},
		{"merge rule given twice", func(pipeline *typed.Pipeline) {
			rule := typed.OnUpdate(joinNames)
			pipeline.AutoCDC("t", pipeline.Read(typedtest.NewSource[event]("e")), typed.Key(eventID), typed.SequenceBy(eventSeq), rule, rule)
		}, "OnUpdate is given twice"},
		{"nil merge rule", func(pipeline *typed.Pipeline) {
			pipeline.AutoCDC("t", pipeline.Read(typedtest.NewSource[event]("e")), typed.Key(eventID), typed.SequenceBy(eventSeq),
				typed.OnUpdate[event](nil))
		}, "OnUpdate has a nil function"},
		{"merge rule for another row type", func(pipeline *typed.Pipeline) {
			pipeline.AutoCDC("t", pipeline.Read(typedtest.NewSource[event]("e")), typed.Key(eventID), typed.SequenceBy(eventSeq),
				typed.OnUpdate(func(target, _ item) item { return target }))
		}, "OnUpdate for rows of type typed_test.item does not match"},
		{"key on streaming table", func(p *typed.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()), typed.Key(itemKey))
		}, "Key applies only to AutoCDC"},
		{"expectation for another row type", func(p *typed.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()), typed.Expect("x", eventDeleted, typed.Drop))
		}, `Expect("x") for rows of type typed_test.event does not match`},
		{"invalid policy", func(p *typed.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()), typed.Expect("x", positive, typed.Policy(9)))
		}, "invalid policy"},
		{"quarantine policy", func(pipeline *typed.Pipeline) {
			pipeline.StreamingTable("t", pipeline.Read(appendOnly()), typed.Expect("x", positive, typed.Policy(dataflow.Quarantine)))
		}, "invalid policy"},
		{"duplicate expectation", func(p *typed.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()),
				typed.Expect("x", positive, typed.Drop), typed.Expect("x", positive, typed.Warn))
		}, "given twice"},
		{"nil function", func(p *typed.Pipeline) {
			p.StreamingTable("t", p.Read(appendOnly()).Filter(nil))
		}, "Filter: the function is nil"},
		{"stream from another pipeline", func(p *typed.Pipeline) {
			q := typed.NewPipeline("other")
			p.StreamingTable("t", q.Read(appendOnly()))
		}, `belongs to pipeline "other"`},
		{"bad parallelism", func(p *typed.Pipeline) {
			typed.Parallelism(0)(p)
			p.StreamingTable("t", p.Read(appendOnly()))
		}, "Parallelism(0)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := typed.NewPipeline("p")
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
	p := typed.NewPipeline("p")
	p.StreamingTable("t", p.Read(typedtest.NewSource[item]("items")).GroupBy(itemKey).Count())
	p.AutoCDC("c", p.Read(typedtest.NewSource[event]("e")))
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
func statefulPipeline(items typed.Source[item], others typed.Source[other], events typed.Source[event]) *typed.Pipeline {
	p := typed.NewPipeline("stateful", typed.Parallelism(4))
	a, b := p.Read(items), p.Read(others)
	p.MaterializedView("join", typed.Join(a, b, itemKey, otherKey))
	p.MaterializedView("left", typed.LeftJoin(a, b, itemKey, otherKey))
	p.MaterializedView("full", typed.FullJoin(a, b, itemKey, otherKey))
	p.MaterializedView("semi", a.SemiJoin(b, itemKey, otherKey))
	p.MaterializedView("anti", a.AntiJoin(b, itemKey, otherKey))
	p.MaterializedView("lookup", typed.LookupJoin(a, b, itemKey, otherKey))
	p.MaterializedView("distinct", a.DistinctBy(itemKey))
	p.MaterializedView("count", a.GroupBy(itemKey).Count())
	p.MaterializedView("min", a.GroupBy(itemKey).Min(itemVal))
	p.MaterializedView("max", a.GroupBy(itemKey).Max(itemVal))
	p.MaterializedView("avg", a.GroupBy(itemKey).Avg(valFloat))
	p.MaterializedView("squares", a.GroupBy(itemKey).Aggregate(typed.Aggregator[item, int64, int64](sumOfSquares{})))
	e := p.Read(events)
	p.AutoCDC("scd1", e, typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted))
	p.AutoCDCHistory("scd2", e, typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted))
	p.AutoCDCAs("scd1_projected", e, toCustomer, typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted))
	p.AutoCDCHistoryAs("scd2_projected", e, toCustomer, typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(eventDeleted))
	return p
}

// traces returns the trace of every table.
func traces(h *typedtest.Harness) map[string]string {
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
		items := typedtest.NewSource[item]("items").AllowRetractions()
		others := typedtest.NewSource[other]("others").AllowRetractions()
		events := typedtest.NewSource[event]("events")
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

		a := typedtest.MustNew(t, p)
		for epoch := range 5 {
			push(epoch)
			a.MustStep(t)
		}
		cp, err := a.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		b := typedtest.MustNew(t, p)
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
	items := typedtest.NewSource[item]("items").AllowRetractions()
	others := typedtest.NewSource[other]("others").AllowRetractions()
	events := typedtest.NewSource[event]("events")
	rng := rngFor(42)
	gi, go_ := newGen(rng, randItem), newGen(rng, randOther)
	for _, e := range randomEvents(42) {
		events.Insert(e)
		items.Push(gi.next())
		others.Push(go_.next())
	}
	run := func(par int) map[string]string {
		p := statefulPipeline(items, others, events)
		typed.Parallelism(par)(p)
		h := typedtest.MustNew(t, p)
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
	src := typedtest.NewSource[item]("items")
	p := typed.NewPipeline("one")
	p.MaterializedView("c", p.Read(src).GroupBy(itemKey).Count())
	q := typed.NewPipeline("one")
	q.MaterializedView("c", q.Read(src).DistinctBy(itemKey))
	cp, err := typedtest.MustNew(t, p).Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	if err := typedtest.MustNew(t, q).Restore(cp); err == nil {
		t.Fatal("Restore succeeded on a different pipeline")
	}
}

func TestSourceOriginIsTheReadSource(t *testing.T) {
	src := typedtest.NewSource[item]("items")
	p := typed.NewPipeline("origin")
	p.StreamingTable("t", p.Read(src))
	g, err := p.Build()
	if err != nil {
		t.Fatal(err)
	}
	if got := g.Sources()[0].Origin(); got != typed.Source[item](src) {
		t.Fatalf("Origin = %v, want the source given to Read", got)
	}
}

// An ExportTo sink that implements typed.ResettableSink is reachable as a
// dataflow.Resetter from the built graph, and Reset reaches the typed sink.
func TestExportToResettableSink(t *testing.T) {
	src := typedtest.NewSource[item]("items")
	sink := typedtest.NewSink[item]("export")
	p := typed.NewPipeline("reset")
	p.StreamingTable("t", p.Read(src), typed.ExportTo[item](sink))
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

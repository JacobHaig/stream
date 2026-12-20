package observe

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

var t0 = time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

func info() *PipelineInfo {
	return &PipelineInfo{Name: "shop", Tables: []*TableInfo{
		{Name: "bronze", Kind: KindStreamingTable, Layer: "bronze", Inputs: []string{"source:raw"}},
		{Name: "gold", Kind: KindMaterializedView, Layer: "silver", Inputs: []string{"bronze"}},
	}}
}

// run feeds the events of one engine run with one epoch, timed from t0.
func run(recorder *Recorder, epoch uint64, rows int) { runFrom(recorder, t0, epoch, rows) }

// runFrom feeds the events of one engine run with one epoch, timed from
// base. An update ends when its last event says it did, so a test that
// moves the clock between runs must move their events with it.
func runFrom(recorder *Recorder, base time.Time, epoch uint64, rows int) {
	after := func(millis int) time.Time { return base.Add(time.Duration(millis) * time.Millisecond) }
	handle := recorder.Handle
	handle(engine.Event{Time: after(0), Pipeline: "shop", Type: engine.EventRunStarted, Message: "triggered"})
	handle(engine.Event{Time: after(1), Pipeline: "shop", Type: engine.EventTableDecision, Table: "gold", Decision: engine.DecisionRecompute, Message: "definition changed"})
	handle(engine.Event{Time: after(10), Pipeline: "shop", Type: engine.EventEpochPlanned, Epoch: epoch,
		Sources: []engine.SourceEvent{{Name: "raw", To: []byte(`{"read":1}`)}}})
	handle(engine.Event{Time: after(12), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: epoch, Attempt: 1})
	handle(engine.Event{Time: after(13), Pipeline: "shop", Type: engine.EventEpochRetry, Epoch: epoch, Attempt: 1, Error: "flaky"})
	handle(engine.Event{Time: after(40), Pipeline: "shop", Type: engine.EventSchemaChanged, Epoch: epoch, Table: "bronze",
		Changes: []string{`compatible: add column "seq" int at 2`}, Schema: "a int, seq int"})
	handle(engine.Event{Time: after(50), Pipeline: "shop", Type: engine.EventEpochCommitted, Epoch: epoch, DurationMS: 38,
		Nodes: []engine.NodeEvent{{ID: 0, Label: "source raw", Rows: rows}, {ID: 1, Label: "table bronze", Rows: rows}},
		Tables: []engine.TableEvent{
			{Name: "bronze", Rows: rows, Added: int64(rows), Version: 3, Committed: true,
				Expectations: []engine.ExpectationEvent{{Name: "has_a", Policy: "drop", Passed: int64(rows) - 1, Failed: 1}}},
			{Name: "gold", Rows: 2, Added: 1, Removed: 1, Version: 7, Committed: true, Recomputed: true, RowsComputed: 9},
		}})
	handle(engine.Event{Time: after(60), Pipeline: "shop", Type: engine.EventRunCompleted, DurationMS: 60})
}

func TestRecorderUpdate(t *testing.T) {
	m := NewMetrics()
	r := NewRecorder(WithMetrics(m))
	r.now = func() time.Time { return at(60) }
	r.Register(info(), "every 30s")
	if id := r.Begin("shop", CauseNewData, "", false); id != 1 {
		t.Fatalf("Begin = %d", id)
	}
	cur, ok := r.Current("shop")
	if !ok || cur.State != UpdateQueued || cur.FlowsTotal != 2 {
		t.Fatalf("queued = %+v", cur)
	}
	run(r, 4, 5)
	if _, open := r.Current("shop"); open {
		t.Fatal("update still open")
	}
	u, ok := r.Update("shop", 1)
	if !ok {
		t.Fatal("no update 1")
	}
	if u.State != UpdateCompleted || u.Cause != CauseNewData || u.Trigger != "every 30s" || u.DurationMS != 60 ||
		u.Rows != 7 || u.RowsAdded != 6 || u.RowsRemoved != 1 || u.RowsRead != 5 || u.Retries != 1 ||
		u.Expectations != (Expectations{Passed: 4, Failed: 1}) || fmt.Sprint(u.Recomputed) != "[gold]" ||
		fmt.Sprint(u.SchemaChanges) != "[bronze]" || fmt.Sprint(u.Epochs) != "[4]" || u.FlowsDone != 2 || u.Progress != 1 {
		t.Errorf("update = %+v", u.Summary())
	}
	b, g := u.Flows[0], u.Flows[1]
	if b.Table != "bronze" || b.State != FlowCompleted || b.Rows != 5 || fmt.Sprint(b.Versions) != "[3]" ||
		len(b.Expectations) != 1 || len(b.SchemaChanges) != 1 || b.StartMS != 12 || b.DurationMS != 38 || len(b.Stages) != 2 {
		t.Errorf("bronze flow = %+v", b)
	}
	if g.Decision == nil || g.Decision.Kind != "recompute" || !g.Recomputed || g.RowsComputed != 9 || g.Kind != KindMaterializedView {
		t.Errorf("gold flow = %+v", g)
	}
	// update, epoch, plan, run, two flows.
	if len(u.Spans) != 6 || u.Spans[1].Kind != "epoch" || u.Spans[3].Name != "run" || u.Spans[4].Parent != 3 {
		t.Errorf("spans = %+v", u.Spans)
	}
	if len(u.Events) != 8 || u.Events[0].UpdateID != 1 || u.Events[4].Level != "warn" {
		t.Errorf("events = %+v", u.Events)
	}
	if value := m.RowsWritten.With("shop", "gold", "removed").Value(); value != 1 {
		t.Errorf("removed rows metric = %v", value)
	}
	if value := m.ExpectationFailed.With("shop", "bronze", "has_a").Value(); value != 1 {
		t.Errorf("expectation metric = %v", value)
	}
	if value := m.Updates.With("shop", CauseNewData, "completed").Value(); value != 1 {
		t.Errorf("updates metric = %v", value)
	}
}

func TestRecorderNoopAndWaiting(t *testing.T) {
	r := NewRecorder()
	r.Register(info(), "every 1m")
	noop := func(cause string) {
		r.Begin("shop", cause, "", false)
		r.Handle(engine.Event{Pipeline: "shop", Type: engine.EventRunStarted})
		r.Handle(engine.Event{Pipeline: "shop", Type: engine.EventEpochSkipped, Epoch: 2})
		r.Handle(engine.Event{Pipeline: "shop", Type: engine.EventRunCompleted})
	}
	noop(CauseNewData)
	if h := r.History("shop"); len(h) != 0 {
		t.Fatalf("a no-op update was kept: %+v", h)
	}
	// The dropped update's id is not given out again: its events carry it.
	noop(CauseManual)
	if h := r.History("shop"); len(h) != 1 || h[0].ID != 2 {
		t.Fatalf("manual update: %+v", h)
	}
	wait := func() {
		r.Begin("shop", CauseNewData, "", false)
		r.Handle(engine.Event{Pipeline: "shop", Type: engine.EventRunStarted})
		r.Handle(engine.Event{Pipeline: "shop", Type: engine.EventRunCompleted, Message: "waiting for column x"})
	}
	wait()
	wait()
	h := r.History("shop")
	if len(h) != 2 || h[1].State != UpdateWaiting || h[1].Message != "waiting for column x" || h[1].ID != 3 {
		t.Fatalf("waiting updates: %d, last %+v", len(h), h[len(h)-1].Summary())
	}
	// A run without Begin opens an update with cause "run"; a failure is kept.
	r.Handle(engine.Event{Pipeline: "shop", Type: engine.EventRunStarted})
	r.Handle(engine.Event{Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: 3})
	r.Handle(engine.Event{Pipeline: "shop", Type: engine.EventRunFailed, Error: "boom"})
	last, _ := r.Last("shop")
	if last.Cause != CauseRun || last.State != UpdateFailed || last.Error != "boom" || last.Flows[0].State != FlowFailed {
		t.Errorf("failed update = %+v", last)
	}
	// Cancel before the engine started.
	r.Begin("shop", CauseManual, "", false)
	r.Cancel("shop", UpdateCanceled, "canceled")
	if last, _ := r.Last("shop"); last.State != UpdateCanceled || last.Flows[0].State != FlowSkipped {
		t.Errorf("canceled update = %+v", last.Summary())
	}
	if got := r.Updates("shop", 0, 2); len(got) != 2 || got[0].ID != 6 || got[0].Flows != nil {
		t.Errorf("Updates = %+v", got)
	}
	if got := r.Updates("shop", 5, 10); len(got) != 2 || got[0].ID != 3 {
		t.Errorf("Updates before 5 = %+v", got)
	}
	// The run at service start is kept even when it finds nothing.
	r = NewRecorder()
	r.Register(info(), "every 1m")
	noop(CauseStartup)
	if h := r.History("shop"); len(h) != 1 || h[0].Cause != CauseStartup {
		t.Errorf("startup run not kept: %+v", h)
	}
}

func TestRecorderPersistAndSubscribe(t *testing.T) {
	url := fmt.Sprintf("mem://recorder-%d", time.Now().UnixNano())
	r := NewRecorder(Persist(url), HistoryLimit(2))
	r.Register(info(), "manual")
	_, _, sub := r.Subscribe(0)
	for i := range 3 {
		r.Begin("shop", CauseManual, "", false)
		run(r, uint64(i+1), 2)
	}
	r2 := NewRecorder(Persist(url), HistoryLimit(5))
	if err := r2.Load(t.Context(), "shop"); err != nil {
		t.Fatal(err)
	}
	h := r2.History("shop")
	if len(h) != 2 || h[0].ID != 2 || h[1].ID != 3 || len(h[1].Flows) != 2 {
		t.Fatalf("loaded history: %d updates", len(h))
	}
	if id := r2.Begin("shop", CauseManual, "", false); id != 4 {
		t.Errorf("next id = %d, want 4", id)
	}

	// Live messages arrived in order; a late subscriber catches up.
	var kinds []string
	for len(sub.C) > 0 {
		m := <-sub.C
		kinds = append(kinds, m.Kind)
	}
	if len(kinds) < 10 || kinds[0] != "update" || !strings.Contains(strings.Join(kinds, ","), "event") {
		t.Errorf("messages = %v", kinds)
	}
	replay, complete, sub2 := r.Subscribe(r.Seq() - 3)
	if len(replay) != 3 || !complete {
		t.Errorf("replay = %d complete %v", len(replay), complete)
	}
	sub2.Close()
	sub.Close()
	evs := r.Events(EventFilter{Pipeline: "shop", Type: "epoch_committed"})
	if len(evs) != 3 || evs[0].Epoch != 1 || evs[0].Rows != 4 {
		t.Errorf("events = %+v", evs)
	}
	if evs := r.Events(EventFilter{Level: "warn"}); len(evs) != 3 {
		t.Errorf("warn events = %d", len(evs))
	}
	var e Event
	if err := json.Unmarshal(replay[0].Data, &e); err != nil {
		t.Error(err)
	}
}

// A record of the history on local disk is ordered but not flushed on its
// own: on macOS it costs no full flush of the drive (two before). A new
// recorder reads it back.
func TestRecorderPersistLocalNoFullSync(t *testing.T) {
	dir := t.TempDir()
	r := NewRecorder(Persist(dir))
	r.Register(info(), "manual")
	before := storage.LocalSyncStats()
	for i := range 3 {
		r.Begin("shop", CauseManual, "", false)
		run(r, uint64(i+1), 2)
	}
	syncs := storage.LocalSyncStats().Sub(before)
	if runtime.GOOS == "darwin" && (syncs.FullSyncs != 0 || syncs.Barriers == 0) {
		t.Errorf("saving 3 updates: %d full syncs and %d barriers, want none and some", syncs.FullSyncs, syncs.Barriers)
	}
	r2 := NewRecorder(Persist(dir))
	if err := r2.Load(t.Context(), "shop"); err != nil {
		t.Fatal(err)
	}
	if h := r2.History("shop"); len(h) != 3 || h[2].ID != 3 {
		t.Fatalf("loaded %d updates, want 3", len(h))
	}
}

func TestRecorderRetention(t *testing.T) {
	url := fmt.Sprintf("mem://retention-%d", time.Now().UnixNano())
	clock := t0
	r := NewRecorder(Persist(url), Retention(time.Hour))
	r.now = func() time.Time { return clock }
	r.Register(info(), "manual")
	for i := range 3 {
		clock = t0.Add(time.Duration(i) * 50 * time.Minute)
		r.Begin("shop", CauseManual, "", false)
		runFrom(r, clock, uint64(i+1), 1)
	}
	// Update 1 ended at 0:00, 2 at 0:50, 3 at 1:40: update 1 is past an hour.
	if h := r.History("shop"); len(h) != 2 || h[0].ID != 2 {
		t.Fatalf("history = %d updates, first %d", len(h), h[0].ID)
	}
	r2 := NewRecorder(Persist(url), Retention(time.Hour))
	r2.now = func() time.Time { return t0.Add(150 * time.Minute) } // 2:30: only 3 is kept
	if err := r2.Load(t.Context(), "shop"); err != nil {
		t.Fatal(err)
	}
	if h := r2.History("shop"); len(h) != 1 || h[0].ID != 3 {
		t.Fatalf("loaded = %d updates", len(h))
	}
	if id := r2.Begin("shop", CauseManual, "", false); id != 4 {
		t.Errorf("next id = %d", id)
	}
}

func TestOffsets(t *testing.T) {
	files2 := []byte(`{"read":2}`)
	files5 := []byte(`{"read":5}`)
	if n, u, ok := Backlog(files2, files5); !ok || n != 3 || u != "files" {
		t.Errorf("files backlog = %d %s", n, u)
	}
	if n, u, ok := Backlog(nil, []byte(`{"table":"x","version":7}`)); !ok || n != 7 || u != "versions" {
		t.Errorf("version backlog = %d %s", n, u)
	}
	if _, _, ok := Backlog(nil, []byte("opaque")); ok {
		t.Error("an opaque offset has a backlog")
	}
	for off, want := range map[string]string{"": "start", `{"read":1}`: "1 file", `{"version":3}`: "version 3", "x": ""} {
		if got := DescribeOffset([]byte(off)); got != want {
			t.Errorf("DescribeOffset(%q) = %q, want %q", off, got, want)
		}
	}
}

func TestDescribeLayersAndPlanText(t *testing.T) {
	p := &PipelineInfo{Tables: []*TableInfo{
		{Name: "a", Inputs: []string{"source:s"}}, {Name: "b", Inputs: []string{"a"}},
		{Name: "c", Inputs: []string{"b", "a"}}, {Name: "d", Inputs: []string{"c"}},
	}}
	setLayers(p)
	var got []string
	for _, t := range p.Tables {
		got = append(got, t.Layer)
	}
	if fmt.Sprint(got) != "[bronze silver gold gold]" {
		t.Errorf("layers = %v", got)
	}
}

// The engine's stages, node timings and table commit times fill the flow
// stages, the operators and the operator spans.
func TestRecorderStagesAndOperators(t *testing.T) {
	m := NewMetrics()
	r := NewRecorder(WithMetrics(m))
	r.now = func() time.Time { return at(60) }
	pi := &PipelineInfo{Name: "shop", Tables: []*TableInfo{{Name: "bronze", Kind: KindStreamingTable, Inputs: []string{"source:raw"},
		Explain: &plan.Explain{Op: "table", NodeID: 1, Children: []*plan.Explain{{Op: "scan", Detail: "raw", NodeID: 0}}}}}}
	r.Register(pi, "every 1m")
	r.Begin("shop", CauseNewData, "", false)
	h := r.Handle
	h(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
	h(engine.Event{Time: at(10), Pipeline: "shop", Type: engine.EventEpochPlanned, Epoch: 1})
	h(engine.Event{Time: at(12), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: 1, Attempt: 1})
	h(engine.Event{Time: at(50), Pipeline: "shop", Type: engine.EventEpochCommitted, Epoch: 1, DurationMS: 40,
		Stages: []engine.StageEvent{{Name: "plan", DurationUS: 2000}, {Name: "read", DurationUS: 10000},
			{Name: "compute", DurationUS: 8000}, {Name: "write", DurationUS: 15000}, {Name: "checkpoint", DurationUS: 5000}},
		Nodes: []engine.NodeEvent{{ID: 0, Label: "source raw", Rows: 4, DurationUS: 9000, Origin: engine.NodeStoredRows},
			{ID: 1, Label: "table bronze", Rows: 4, RowsIn: 4, DurationUS: 300, DurationNS: 300400, StateBytes: 128}},
		Tables: []engine.TableEvent{{Name: "bronze", Rows: 4, Added: 4, Version: 1, Committed: true, DurationMS: 12, BytesWritten: 900}}})
	h(engine.Event{Time: at(55), Pipeline: "shop", Type: engine.EventRunCompleted})

	u, ok := r.Update("shop", 1)
	if !ok {
		t.Fatal("no update")
	}
	f := u.Flows[0]
	var names []string
	for _, s := range f.Stages {
		names = append(names, s.Name)
	}
	// The stages end when the epoch committed (50 ms), back to back; the
	// flow's write stage is its own commit (12 ms of the 15 ms).
	if fmt.Sprint(names) != "[plan read compute write checkpoint]" || f.Stages[0].StartMS != 10 ||
		f.Stages[3].DurationUS != 12000 || f.StartMS != 10 {
		t.Errorf("stages = %+v (start %d)", f.Stages, f.StartMS)
	}
	if f.Bytes != 900 || u.BytesWritten != 900 {
		t.Errorf("bytes = %d, update %d", f.Bytes, u.BytesWritten)
	}
	op := f.Operators[0]
	if op.Kind != "table" || op.RowsIn != 4 || op.RowsOut != 4 || op.TimeUS != 300 || op.TimeNS != 300400 || op.TimeMS != 0 || op.StateBytes != 128 {
		t.Errorf("table operator = %+v", op)
	}
	if scan := f.Operators[1]; scan.Kind != "scan" || scan.Origin != "stored_table_rows" || op.Origin != "" {
		t.Errorf("scan operator = %+v", scan)
	}
	var ops []Span
	for _, s := range u.Spans {
		if s.Kind == "operator" {
			ops = append(ops, s)
		}
	}
	if len(ops) != 2 || ops[0].Table != "bronze" || ops[0].Node == nil || *ops[0].Node != 1 ||
		ops[1].StartMS != 12 || ops[1].DurationUS != 9000 || u.Spans[ops[0].Parent].Kind != "flow" {
		t.Errorf("operator spans = %+v", ops)
	}
	if v := m.BytesWritten.With("shop", "bronze").Value(); v != 900 {
		t.Errorf("bytes metric = %v", v)
	}
}

// The engine decides every table of every update; the latest decision of
// a table wins. A full refresh's tables are full_refresh and recomputed,
// and a "new" after it (the table is recreated) does not replace it.
// Expectations carry their rule.
func TestRecorderDecisions(t *testing.T) {
	r := NewRecorder()
	r.now = func() time.Time { return at(60) }
	pi := info()
	pi.Tables[0].Expectations = []Expectation{{Name: "has_a", Policy: "drop", Rule: "a IS NOT NULL"}}
	r.Register(pi, "every 1m")
	commit := func(epoch uint64, events ...engine.Event) {
		h := r.Handle
		h(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
		for _, ev := range events {
			ev.Pipeline = "shop"
			h(ev)
		}
		h(engine.Event{Time: at(10), Pipeline: "shop", Type: engine.EventEpochPlanned, Epoch: epoch})
		h(engine.Event{Time: at(12), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: epoch, Attempt: 1})
		h(engine.Event{Time: at(40), Pipeline: "shop", Type: engine.EventSchemaChanged, Epoch: epoch, Table: "bronze",
			Changes: []string{`append: add column "seq" int at 2`}, Schema: "a int, seq int"})
		h(engine.Event{Time: at(50), Pipeline: "shop", Type: engine.EventEpochCommitted, Epoch: epoch,
			Tables: []engine.TableEvent{{Name: "bronze", Rows: 1, Added: 1, Committed: true,
				Expectations: []engine.ExpectationEvent{{Name: "has_a", Policy: "drop", Passed: 1}}}, {Name: "gold", Rows: 1, Added: 1, Committed: true}}})
		h(engine.Event{Time: at(55), Pipeline: "shop", Type: engine.EventRunCompleted})
	}
	r.Begin("shop", CauseNewData, "new input in raw", false)
	commit(2,
		engine.Event{Type: engine.EventTableDecision, Table: "bronze", Decision: "unchanged", Message: "same definition and schema"},
		engine.Event{Type: engine.EventTableDecision, Table: "gold", Decision: "unchanged", Message: "same definition and schema"},
		engine.Event{Type: engine.EventTableDecision, Table: "bronze", Decision: "schema_grew", Message: "column seq added upstream"})
	u, _ := r.Update("shop", 1)
	b, g := u.Flows[0], u.Flows[1]
	if b.Decision == nil || b.Decision.Kind != "schema_grew" || g.Decision == nil || g.Decision.Kind != "unchanged" || u.Reason != "new input in raw" {
		t.Errorf("decisions = %+v, %+v", b.Decision, g.Decision)
	}
	if len(b.Expectations) != 1 || b.Expectations[0].Rule != "a IS NOT NULL" || b.Expectations[0].Passed != 1 {
		t.Errorf("expectations = %+v", b.Expectations)
	}

	r.Begin("shop", CauseFullRefresh, "full refresh of upstream ingest", true)
	commit(1, engine.Event{Type: engine.EventFullRefresh},
		engine.Event{Type: engine.EventTableDecision, Table: "bronze", Decision: engine.DecisionFullRefresh, Message: "full refresh of upstream ingest"},
		engine.Event{Type: engine.EventTableDecision, Table: "gold", Decision: engine.DecisionFullRefresh, Message: "full refresh of upstream ingest"},
		engine.Event{Type: engine.EventTableDecision, Table: "bronze", Decision: "new", Message: "first run"})
	u, _ = r.Update("shop", 2)
	for _, f := range u.Flows {
		if f.Decision == nil || f.Decision.Kind != string(engine.DecisionFullRefresh) || f.Decision.Reason != "full refresh of upstream ingest" || !f.Recomputed {
			t.Errorf("full refresh flow %s = %+v", f.Table, f.Decision)
		}
	}
	if len(u.Recomputed) != 2 {
		t.Errorf("recomputed = %v", u.Recomputed)
	}
}

// A pipeline whose input is missing when it is added has no compiled plan,
// so an update that opens before the first successful compile records its
// flows without one. When the compile succeeds the flows must gain the
// plan: the update is running it, and nothing else ever fills it in, so
// otherwise it stays in the history as a completed update the dashboard
// cannot explain. This is the deterministic form of the e2e failure where
// a day 1 update reported "0 operators, plan """.
func TestRecorderFillsThePlanOfAnOpenUpdate(t *testing.T) {
	recorder := NewRecorder()
	noPlan := &PipelineInfo{Name: "shop", CompileError: "no files to infer the schema from",
		Tables: []*TableInfo{{Name: "bronze", Kind: KindStreamingTable}}}
	recorder.Register(noPlan, "every 1m")
	recorder.Begin("shop", CauseNewData, "", false)

	update, found := recorder.Update("shop", 1)
	if !found {
		t.Fatal("no update")
	}
	if got := update.Flows[0]; len(got.Operators) != 0 || got.Plan != "" {
		t.Fatalf("the update opened with a plan it could not have: %d operators, plan %q", len(got.Operators), got.Plan)
	}

	// The input is there now and the pipeline compiles.
	compiled := &PipelineInfo{Name: "shop", Tables: []*TableInfo{{Name: "bronze", Kind: KindStreamingTable,
		Definition: "SELECT * FROM raw",
		Explain:    &plan.Explain{Op: "table", NodeID: 1, Children: []*plan.Explain{{Op: "scan", Detail: "raw", NodeID: 0}}}}}}
	recorder.Register(compiled, "every 1m")

	update, found = recorder.Update("shop", 1)
	if !found {
		t.Fatal("no update after the recompile")
	}
	filled := update.Flows[0]
	if len(filled.Operators) == 0 {
		t.Error("the flow has no operators after the recompile")
	}
	if filled.Plan == "" {
		t.Error("the flow has no plan text after the recompile")
	}
	if filled.SQL != "SELECT * FROM raw" {
		t.Errorf("the flow's definition is %q", filled.SQL)
	}
}

// Filling the plan must not throw away an operator list that is already
// there: it carries the row counters of the run so far.
func TestRecorderKeepsTheCountersOfAFlowThatHasAPlan(t *testing.T) {
	recorder := NewRecorder()
	explain := &plan.Explain{Op: "table", NodeID: 1, Children: []*plan.Explain{{Op: "scan", Detail: "raw", NodeID: 0}}}
	info := &PipelineInfo{Name: "shop", Tables: []*TableInfo{{Name: "bronze", Kind: KindStreamingTable, Explain: explain}}}
	recorder.Register(info, "every 1m")
	recorder.Begin("shop", CauseNewData, "", false)

	// The run reports rows through the operators of the open update.
	handle := recorder.Handle
	handle(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
	handle(engine.Event{Time: at(50), Pipeline: "shop", Type: engine.EventEpochCommitted, Epoch: 1, Attempt: 1,
		Nodes:  []engine.NodeEvent{{ID: 1, Label: "table bronze", Rows: 4, RowsIn: 4, DurationUS: 300}},
		Tables: []engine.TableEvent{{Name: "bronze", Rows: 4, Added: 4, Version: 1, Committed: true}}})

	// A later describe (the layers pass, say) must leave those alone.
	recorder.Register(info, "every 1m")

	update, found := recorder.Update("shop", 1)
	if !found {
		t.Fatal("no update")
	}
	var rowsIn int64
	for _, operator := range update.Flows[0].Operators {
		rowsIn += operator.RowsIn
	}
	if rowsIn != 4 {
		t.Errorf("the operators lost their counters: rows in = %d, want 4", rowsIn)
	}
}

func TestCloseInterruptedLeavesOtherPipelinesRunning(t *testing.T) {
	recorder := NewRecorder()
	recovered := recorder.Begin("recovered", CauseManual, "old run", false)
	active := recorder.Begin("active", CauseNewData, "new rows", false)
	recorder.CloseInterrupted("interrupted", "recovered")
	if update, found := recorder.Update("recovered", recovered); !found || update.State != UpdateCanceled {
		t.Fatalf("recovered update = %+v", update)
	}
	if update, open := recorder.Current("active"); !open || update.ID != active {
		t.Fatalf("active update = %+v", update)
	}
}

// An update records the settings hash its run_started event names, both
// when the scheduler opened it with Begin and when the event log alone
// opens it.
func TestRecorderSettingsHash(t *testing.T) {
	recorder := NewRecorder()
	recorder.now = func() time.Time { return at(60) }
	recorder.Register(info(), "manual")
	settled := func(settings string, epoch uint64) {
		recorder.Handle(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted, Settings: settings})
		recorder.Handle(engine.Event{Time: at(2), Pipeline: "shop", Type: engine.EventEpochPlanned, Epoch: epoch})
		recorder.Handle(engine.Event{Time: at(4), Pipeline: "shop", Type: engine.EventEpochCommitted, Epoch: epoch,
			Tables: []engine.TableEvent{{Name: "bronze", Rows: 1, Added: 1, Version: int64(epoch), Committed: true}}})
		recorder.Handle(engine.Event{Time: at(5), Pipeline: "shop", Type: engine.EventRunCompleted})
	}
	begun := recorder.Begin("shop", CauseManual, "settings changed", false)
	settled("a3f9", 1)
	settled("b7c2", 2) // no Begin: as a replay of the log opens it
	first, _ := recorder.Update("shop", begun)
	second, _ := recorder.Update("shop", begun+1)
	if first.SettingsHash != "a3f9" || second.SettingsHash != "b7c2" {
		t.Fatalf("settings hashes %q and %q, want a3f9 and b7c2", first.SettingsHash, second.SettingsHash)
	}
	data, err := json.Marshal(first.Summary())
	if err != nil || !strings.Contains(string(data), `"settings_hash":"a3f9"`) {
		t.Fatalf("summary JSON %s: %v", data, err)
	}
}

// TestRecorderFinishedWindow checks that the finished updates of a window
// come newest first, that since and before bound them by the time they
// ended, and that more says when the limit cut the list.
func TestRecorderFinishedWindow(t *testing.T) {
	recorder := NewRecorder()
	recorder.Register(info(), "manual")
	for index := range 5 {
		recorder.Begin("shop", CauseManual, "", false)
		runFrom(recorder, t0.Add(time.Duration(index)*time.Minute), uint64(index+1), 1)
	}
	// Update n ends at (n-1) minutes and 60 ms.
	ids := func(updates []Update) []int64 {
		out := []int64{}
		for _, update := range updates {
			out = append(out, update.ID)
		}
		return out
	}
	cases := []struct {
		name   string
		window FinishedWindow
		want   []int64
		more   bool
	}{
		{"all", FinishedWindow{Limit: 20}, []int64{5, 4, 3, 2, 1}, false},
		{"limit", FinishedWindow{Limit: 2}, []int64{5, 4}, true},
		{"since", FinishedWindow{Since: t0.Add(2 * time.Minute), Limit: 20}, []int64{5, 4, 3}, false},
		{"before", FinishedWindow{Before: t0.Add(3*time.Minute + 60*time.Millisecond), Limit: 20}, []int64{3, 2, 1}, false},
		{"before and limit", FinishedWindow{Before: t0.Add(3*time.Minute + 60*time.Millisecond), Limit: 1}, []int64{3}, true},
		{"both", FinishedWindow{Since: t0.Add(time.Minute), Before: t0.Add(3 * time.Minute), Limit: 20}, []int64{3, 2}, false},
	}
	for _, test := range cases {
		got, more := recorder.Finished(test.window)
		if fmt.Sprint(ids(got)) != fmt.Sprint(test.want) || more != test.more {
			t.Errorf("%s: got %v more %v, want %v more %v", test.name, ids(got), more, test.want, test.more)
		}
	}
}

package observe

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/storage"
)

// TestRecorderCarriesEpochMetrics checks that everything the engine now
// reports per epoch reaches the run model the API returns.
func TestRecorderCarriesEpochMetrics(t *testing.T) {
	r := NewRecorder(WithMetrics(NewMetrics()))
	r.Register(info(), "manual")
	r.Begin("shop", CauseManual, "", false)
	h := r.Handle
	h(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
	h(engine.Event{Time: at(10), Pipeline: "shop", Type: engine.EventEpochPlanned, Epoch: 1,
		Sources: []engine.SourceEvent{{Name: "raw", To: []byte(`{"files":[{"key":"a"},{"key":"b"}]}`)}}})
	h(engine.Event{Time: at(12), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: 1, Attempt: 1})
	h(engine.Event{Time: at(50), Pipeline: "shop", Type: engine.EventEpochCommitted, Epoch: 1, DurationMS: 38,
		Sources: []engine.SourceEvent{{Name: "raw", To: []byte(`{"files":[{"key":"a"},{"key":"b"}]}`),
			Rows: 400, Bytes: 8192, ReadNS: 20_000_000}},
		Nodes: []engine.NodeEvent{
			{ID: 0, Label: "source raw", Rows: 400},
			{ID: 4, Label: "group", Rows: 7, RowsIn: 400, StateBytes: 2048,
				StateRows: 120, StateRowsUpdated: 7, StateRowsRemoved: 2}},
		Tables: []engine.TableEvent{{Name: "bronze", Rows: 400, Added: 400, Committed: true, Version: 1,
			BytesWritten: 5120, BytesData: 4096, BytesLog: 1024, FilesAdded: 1, FilesRemoved: 0, RowsTotal: 400,
			// Two drop rules rejected overlapping rows: 5 + 4 rejections,
			// but the table kept 6 rows out, and that is what the update
			// must report.
			Dropped: 6,
			Expectations: []engine.ExpectationEvent{
				{Name: "has_user", Policy: "drop", Passed: 395, Failed: 5, Dropped: 5},
				{Name: "has_page", Policy: "drop", Passed: 396, Failed: 4, Dropped: 4}}}},
		Stages: []engine.StageEvent{{Name: "read", DurationMS: 20, DurationUS: 20000}},
		Metrics: &engine.EpochMetrics{HeapBytes: 1 << 20, MappedBytes: 8 << 20, AllocBytes: 4096,
			AllocObjects: 64, GCCycles: 1, GCPauseNS: 1500, CPUSeconds: 0.25, Goroutines: 12, RowsPerSec: 10000}})
	h(engine.Event{Time: at(60), Pipeline: "shop", Type: engine.EventRunCompleted, DurationMS: 60})

	u, ok := r.Last("shop")
	if !ok {
		t.Fatal("no finished update")
	}
	if len(u.Sources) != 1 {
		t.Fatalf("update sources = %+v, want one", u.Sources)
	}
	src := u.Sources[0]
	if src.Name != "raw" || src.Rows != 400 || src.Bytes != 8192 || src.Offset != "2 files" {
		t.Errorf("source read = %+v", src)
	}
	if src.RowsPerSec != 20000 {
		t.Errorf("source rate = %v rows/s, want 20000 (400 rows in 20 ms)", src.RowsPerSec)
	}
	if u.BytesRead != 8192 {
		t.Errorf("update bytes_read = %d, want 8192", u.BytesRead)
	}
	// The rules rejected 9 rows between them, but only 6 rows were kept
	// out: a row that breaks two rules is still one row.
	if u.Expectations.Dropped != 6 {
		t.Errorf("update dropped = %d, want 6 (rows kept out, not 9 rule rejections)", u.Expectations.Dropped)
	}
	if got := u.Flows[0].Dropped; got != 6 {
		t.Errorf("flow dropped = %d, want 6", got)
	}
	if d := u.Flows[0].Expectations[0].Dropped + u.Flows[0].Expectations[1].Dropped; d != 9 {
		t.Errorf("the rules' own dropped counts = %d, want 9", d)
	}
	f := u.Flows[0]
	if f.FilesAdded != 1 || f.BytesData != 4096 || f.BytesLog != 1024 || f.RowsTotal != 400 {
		t.Errorf("flow = %+v", f)
	}
	if len(f.Expectations) != 2 || f.Expectations[0].Dropped != 5 || f.Expectations[1].Dropped != 4 {
		t.Errorf("flow expectations = %+v", f.Expectations)
	}
	if u.Process == nil {
		t.Fatal("update has no process metrics")
	}
	if u.Process.HeapBytes != 1<<20 || u.Process.PeakHeapBytes != 1<<20 || u.Process.AllocBytes != 4096 ||
		u.Process.GCPauseNS != 1500 || u.Process.CPUSeconds != 0.25 || u.Process.Goroutines != 12 {
		t.Errorf("process = %+v", u.Process)
	}

	// The operators of a real plan carry the same state numbers: that path
	// is covered end to end by server.TestEndToEnd and by the engine's
	// TestEventLogCarriesEpochMetrics. The pipeline here has no compiled
	// plan, so it has no operators to bind node 4 to.
}

// TestRecorderFailureCountsAndKinds checks that a failed epoch is counted
// and classified in the run model.
func TestRecorderFailureCountsAndKinds(t *testing.T) {
	r := NewRecorder(WithMetrics(NewMetrics()))
	r.Register(info(), "manual")
	r.Begin("shop", CauseManual, "", false)
	h := r.Handle
	h(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
	h(engine.Event{Time: at(5), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: 1, Attempt: 1})
	h(engine.Event{Time: at(6), Pipeline: "shop", Type: engine.EventEpochRetry, Epoch: 1, Attempt: 1,
		Error: "source raw: read: boom", ErrorKind: engine.ErrorKindSource})
	h(engine.Event{Time: at(9), Pipeline: "shop", Type: engine.EventEpochFailed, Epoch: 1,
		Error: "source raw: read: boom", ErrorKind: engine.ErrorKindSource,
		Stages: []engine.StageEvent{{Name: "plan", DurationUS: 400}, {Name: "read", DurationUS: 900}}})
	h(engine.Event{Time: at(10), Pipeline: "shop", Type: engine.EventRunFailed,
		Error: "source raw: read: boom", ErrorKind: engine.ErrorKindSource})

	u, ok := r.Last("shop")
	if !ok {
		t.Fatal("no finished update")
	}
	if u.State != UpdateFailed || u.Failures != 1 || u.Retries != 1 {
		t.Errorf("update = state %s, failures %d, retries %d; want failed, 1, 1", u.State, u.Failures, u.Retries)
	}
	if u.ErrorKind != engine.ErrorKindSource {
		t.Errorf("update error_kind = %q, want %q", u.ErrorKind, engine.ErrorKindSource)
	}
	var kinds []string
	for _, ev := range u.Events {
		if ev.ErrorKind != "" {
			kinds = append(kinds, ev.Type+":"+ev.ErrorKind)
		}
	}
	if len(kinds) != 3 {
		t.Errorf("events with an error kind = %v, want the retry, the failed epoch and the failed run", kinds)
	}
}

// TestLoadOldUpdateHistory checks that an update written before these
// fields existed still loads, with no null slice in its place.
func TestLoadOldUpdateHistory(t *testing.T) {
	url := fmt.Sprintf("mem://recorder-old-%d", time.Now().UnixNano())
	root, err := storage.Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	b, err := storage.Sub(root, "shop/updates")
	if err != nil {
		t.Fatal(err)
	}
	old := `{"pipeline":"shop","id":"7","cause":"manual","trigger":"manual","state":"completed",` +
		`"queued":"2026-12-07T10:00:00Z","started":"2026-12-07T10:00:00Z","ended":"2026-12-07T10:00:01Z",` +
		`"duration_ms":1000,"rows":3,"rows_added":3,"rows_removed":0,"rows_read":3,"bytes_written":512,` +
		`"retries":0,"expectations":{"passed":3,"failed":0},"recomputed":[],"schema_changes":[],` +
		`"flows_done":1,"flows_total":1,"progress":1}`
	if err := b.Put(t.Context(), fmt.Sprintf("%020d.json", 7), strings.NewReader(old)); err != nil {
		t.Fatal(err)
	}
	r := NewRecorder(Persist(url))
	if err := r.Load(t.Context(), "shop"); err != nil {
		t.Fatalf("an update written before the new fields no longer loads: %v", err)
	}
	h := r.History("shop")
	if len(h) != 1 || h[0].ID != 7 || h[0].Rows != 3 {
		t.Fatalf("loaded history = %+v", h)
	}
	u := h[0]
	if u.Sources == nil {
		t.Error("an old update has a null sources list; want an empty one")
	}
	if u.Process != nil || u.BytesRead != 0 || u.Failures != 0 || u.ErrorKind != "" {
		t.Errorf("new fields are not zero on an old update: %+v", u.Summary())
	}
	// It still serializes without a null where the dashboard reads a list.
	data, err := json.Marshal(u)
	if err != nil {
		t.Fatal(err)
	}
	var back map[string]any
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if _, ok := back["sources"].([]any); !ok {
		t.Errorf("sources serialized as %T, want a list", back["sources"])
	}
	if _, ok := back["process"]; ok {
		t.Error("process is present on an old update, want it left out")
	}
}

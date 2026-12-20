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
	metrics := NewMetrics()
	recorder := NewRecorder(WithMetrics(metrics))
	recorder.Register(info(), "manual")
	recorder.Begin("shop", CauseManual, "", false)
	handle := recorder.Handle
	handle(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
	handle(engine.Event{Time: at(10), Pipeline: "shop", Type: engine.EventEpochPlanned, Epoch: 1,
		Sources: []engine.SourceEvent{{Name: "raw", To: []byte(`{"read":2}`)}}})
	handle(engine.Event{Time: at(12), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: 1, Attempt: 1})
	handle(engine.Event{Time: at(14), Pipeline: "shop", Type: engine.EventEpochRetry, Epoch: 1,
		Sources: []engine.SourceEvent{{Name: "raw", Retries: 2, SkippedFiles: 1}}})
	handle(engine.Event{Time: at(50), Pipeline: "shop", Type: engine.EventEpochCommitted, Epoch: 1, DurationMS: 38,
		Sources: []engine.SourceEvent{{Name: "raw", To: []byte(`{"read":2}`),
			Rows: 400, Bytes: 8192, ReadNS: 20_000_000, Retries: 1, SkippedRecords: 4, SkippedSegments: 2, SkippedFiles: 1}},
		Nodes: []engine.NodeEvent{
			{ID: 0, Label: "source raw", Rows: 400},
			{ID: 4, Label: "group", Rows: 7, RowsIn: 400, StateBytes: 2048,
				StateRows: 120, StateRowsUpdated: 7, StateRowsRemoved: 2, StateRowsExpired: 30, StateCommitNS: 3_000_000},
			{ID: 2, Label: "watermark", Rows: 397, RowsIn: 400, LateRows: 3}},
		Tables: []engine.TableEvent{{Name: "bronze", Rows: 400, Added: 400, Committed: true, Version: 1,
			BytesWritten: 5120, BytesData: 4096, BytesLog: 1024, FilesAdded: 1, FilesRemoved: 0, RowsTotal: 400,
			// Two drop rules rejected overlapping rows: 5 + 4 rejections,
			// but the table kept 6 rows out, and that is what the update
			// must report.
			Dropped: 6,
			Expectations: []engine.ExpectationEvent{
				{Name: "has_user", Policy: "drop", Passed: 395, Failed: 5, Dropped: 5},
				{Name: "has_page", Policy: "drop", Passed: 396, Failed: 4, Dropped: 4}}}},
		Stages: []engine.StageEvent{{Name: "plan", DurationUS: 700}, {Name: "offset_log", DurationMS: 1, DurationUS: 1500},
			{Name: "read", DurationMS: 20, DurationUS: 20000}},
		Metrics: &engine.EpochMetrics{HeapBytes: 1 << 20, MappedBytes: 8 << 20, AllocBytes: 4096,
			AllocObjects: 64, GCCycles: 1, GCPauseNS: 1500, CPUSeconds: 0.25, Goroutines: 12,
			InputRows: 400, EpochNS: 40_000_000, TriggerNS: 2_000_000_000, InputRowsPerSec: 200, ProcessedRowsPerSec: 10_000}})
	handle(engine.Event{Time: at(60), Pipeline: "shop", Type: engine.EventRunCompleted, DurationMS: 60})

	update, found := recorder.Last("shop")
	if !found {
		t.Fatal("no finished update")
	}
	if len(update.Sources) != 1 {
		t.Fatalf("update sources = %+v, want one", update.Sources)
	}
	src := update.Sources[0]
	if src.Name != "raw" || src.Rows != 400 || src.Bytes != 8192 || src.Offset != "2 files" {
		t.Errorf("source read = %+v", src)
	}
	if src.Retries != 3 || src.SkippedRecords != 4 || src.SkippedSegments != 2 || src.SkippedFiles != 1 {
		t.Errorf("ingestion counters = %+v", src)
	}
	if src.RowsPerSec != 20000 {
		t.Errorf("source rate = %v rows/s, want 20000 (400 rows in 20 ms)", src.RowsPerSec)
	}
	if update.BytesRead != 8192 {
		t.Errorf("update bytes_read = %d, want 8192", update.BytesRead)
	}
	// The rules rejected 9 rows between them, but only 6 rows were kept
	// out: a row that breaks two rules is still one row.
	if update.Expectations.Dropped != 6 {
		t.Errorf("update dropped = %d, want 6 (rows kept out, not 9 rule rejections)", update.Expectations.Dropped)
	}
	if got := update.Flows[0].Dropped; got != 6 {
		t.Errorf("flow dropped = %d, want 6", got)
	}
	if ruleDropped := update.Flows[0].Expectations[0].Dropped + update.Flows[0].Expectations[1].Dropped; ruleDropped != 9 {
		t.Errorf("the rules' own dropped counts = %d, want 9", ruleDropped)
	}
	flow := update.Flows[0]
	if flow.FilesAdded != 1 || flow.BytesData != 4096 || flow.BytesLog != 1024 || flow.RowsTotal != 400 {
		t.Errorf("flow = %+v", flow)
	}
	if len(flow.Expectations) != 2 || flow.Expectations[0].Dropped != 5 || flow.Expectations[1].Dropped != 4 {
		t.Errorf("flow expectations = %+v", flow.Expectations)
	}
	if update.Process == nil {
		t.Fatal("update has no process metrics")
	}
	if update.Process.HeapBytes != 1<<20 || update.Process.PeakHeapBytes != 1<<20 || update.Process.AllocBytes != 4096 ||
		update.Process.GCPauseNS != 1500 || update.Process.CPUSeconds != 0.25 || update.Process.Goroutines != 12 {
		t.Errorf("process = %+v", update.Process)
	}
	// 400 input rows that arrived over 2 s and were processed in 40 ms.
	if update.Process.InputRows != 400 || update.Process.InputRowsPerSec != 200 || update.Process.ProcessedRowsPerSec != 10_000 {
		t.Errorf("process rates = %+v, want 400 rows at 200 rows/s in, 10000 rows/s processed", update.Process)
	}
	var text strings.Builder
	if err := metrics.Registry.WriteText(&text); err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		`stream_source_retries_total{pipeline="shop",source="raw"} 3`,
		`stream_source_skipped_total{pipeline="shop",source="raw",unit="record"} 4`,
		`stream_source_skipped_total{pipeline="shop",source="raw",unit="segment"} 2`,
		`stream_source_skipped_total{pipeline="shop",source="raw",unit="file"} 1`,
		`stream_epoch_input_rows_per_second{pipeline="shop"} 200`,
		`stream_epoch_processed_rows_per_second{pipeline="shop"} 10000`,
		`stream_state_commit_seconds_sum{pipeline="shop",node="4 group"} 0.003`,
		`stream_state_rows_expired_total{pipeline="shop",node="4 group"} 30`,
		`stream_late_rows_total{pipeline="shop",node="2 watermark"} 3`,
		`stream_epoch_stage_seconds_sum{pipeline="shop",stage="offset_log"} 0.0015`,
	} {
		if !strings.Contains(text.String(), line+"\n") {
			t.Errorf("/metrics lacks %s", line)
		}
	}

	// The operators of a real plan carry the same state numbers: that path
	// is covered end to end by server.TestEndToEnd and by the engine's
	// TestEventLogCarriesEpochMetrics. The pipeline here has no compiled
	// plan, so it has no operators to bind node 4 to.
}

// TestRecorderFailureCountsAndKinds checks that a failed epoch is counted
// and classified in the run model.
func TestRecorderFailureCountsAndKinds(t *testing.T) {
	recorder := NewRecorder(WithMetrics(NewMetrics()))
	recorder.Register(info(), "manual")
	recorder.Begin("shop", CauseManual, "", false)
	handle := recorder.Handle
	handle(engine.Event{Time: at(0), Pipeline: "shop", Type: engine.EventRunStarted})
	handle(engine.Event{Time: at(5), Pipeline: "shop", Type: engine.EventEpochStarted, Epoch: 1, Attempt: 1})
	handle(engine.Event{Time: at(6), Pipeline: "shop", Type: engine.EventEpochRetry, Epoch: 1, Attempt: 1,
		Error: "source raw: read: boom", ErrorKind: engine.ErrorKindSource})
	handle(engine.Event{Time: at(9), Pipeline: "shop", Type: engine.EventEpochFailed, Epoch: 1,
		Error: "source raw: read: boom", ErrorKind: engine.ErrorKindSource,
		Stages: []engine.StageEvent{{Name: "plan", DurationUS: 400}, {Name: "read", DurationUS: 900}}})
	handle(engine.Event{Time: at(10), Pipeline: "shop", Type: engine.EventRunFailed,
		Error: "source raw: read: boom", ErrorKind: engine.ErrorKindSource})

	update, found := recorder.Last("shop")
	if !found {
		t.Fatal("no finished update")
	}
	if update.State != UpdateFailed || update.Failures != 1 || update.Retries != 1 {
		t.Errorf("update = state %s, failures %d, retries %d; want failed, 1, 1", update.State, update.Failures, update.Retries)
	}
	if update.ErrorKind != engine.ErrorKindSource {
		t.Errorf("update error_kind = %q, want %q", update.ErrorKind, engine.ErrorKindSource)
	}
	var kinds []string
	for _, event := range update.Events {
		if event.ErrorKind != "" {
			kinds = append(kinds, event.Type+":"+event.ErrorKind)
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
	bucket, err := storage.Sub(root, "shop/updates")
	if err != nil {
		t.Fatal(err)
	}
	old := `{"pipeline":"shop","id":"7","cause":"manual","trigger":"manual","state":"completed",` +
		`"queued":"2026-12-07T10:00:00Z","started":"2026-12-07T10:00:00Z","ended":"2026-12-07T10:00:01Z",` +
		`"duration_ms":1000,"rows":3,"rows_added":3,"rows_removed":0,"rows_read":3,"bytes_written":512,` +
		`"retries":0,"expectations":{"passed":3,"failed":0},"recomputed":[],"schema_changes":[],` +
		`"flows_done":1,"flows_total":1,"progress":1}`
	if err := bucket.Put(t.Context(), fmt.Sprintf("%020d.json", 7), strings.NewReader(old)); err != nil {
		t.Fatal(err)
	}
	recorder := NewRecorder(Persist(url))
	if err := recorder.Load(t.Context(), "shop"); err != nil {
		t.Fatalf("an update written before the new fields no longer loads: %v", err)
	}
	history := recorder.History("shop")
	if len(history) != 1 || history[0].ID != 7 || history[0].Rows != 3 {
		t.Fatalf("loaded history = %+v", history)
	}
	update := history[0]
	if update.Sources == nil {
		t.Error("an old update has a null sources list; want an empty one")
	}
	if update.Process != nil || update.BytesRead != 0 || update.Failures != 0 || update.ErrorKind != "" {
		t.Errorf("new fields are not zero on an old update: %+v", update.Summary())
	}
	// It still serializes without a null where the dashboard reads a list.
	data, err := json.Marshal(update)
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

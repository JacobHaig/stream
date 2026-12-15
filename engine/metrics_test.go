package engine

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/storage"
)

// metered is a pipeline with everything the event log must report on: a
// files source (so a read has bytes), an expectation that drops rows, and
// an aggregate (so a node has state).
func metered(testLake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("metered", dyn.Storage(testLake.storage))
	// Two drop rules that both reject row 4: the table must report one
	// row kept out, while each rule reports the row it rejected.
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON),
		dyn.Expect("has_user", "user IS NOT NULL", dyn.Drop),
		dyn.Expect("small_amount", "amount < 50", dyn.Drop))
	pipeline.MaterializedView("gold", pipeline.ReadTable("bronze").GroupBy("user").Agg(dyn.Sum("amount").As("total")))
	return pipeline
}

// TestEventLogCarriesEpochMetrics runs a pipeline and reads its event log
// back from storage, the way a dashboard in another process would. Every
// metric the engine measures has to be in there.
func TestEventLogCarriesEpochMetrics(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"user":"a","amount":10}`, `{"id":2,"user":"b","amount":3}`,
		`{"id":3,"user":"a","amount":4}`, `{"id":4,"amount":99}`)
	testLake.mustRun(metered(testLake))

	committed := lastCommit(t, testLake.ckpt, "metered")

	// Per source: rows, bytes and the time the read took.
	if len(committed.Sources) != 1 {
		t.Fatalf("committed epoch has %d sources, want 1", len(committed.Sources))
	}
	src := committed.Sources[0]
	if src.Name != "raw" || src.Rows != 4 || src.Bytes <= 0 {
		t.Errorf("source read = %+v, want raw with 4 rows and some bytes", src)
	}
	if src.ReadNS <= 0 {
		t.Errorf("source read took %d ns, want more than 0", src.ReadNS)
	}

	// Per table: rows, the data and log bytes apart, files and live rows.
	tables := map[string]TableEvent{}
	for _, tableEvent := range committed.Tables {
		tables[tableEvent.Name] = tableEvent
	}
	bronze := tables["bronze"]
	if bronze.FilesAdded != 1 || bronze.FilesRemoved != 0 {
		t.Errorf("bronze files added/removed = %d/%d, want 1/0", bronze.FilesAdded, bronze.FilesRemoved)
	}
	if bronze.BytesData <= 0 || bronze.BytesLog <= 0 || bronze.BytesData+bronze.BytesLog != bronze.BytesWritten {
		t.Errorf("bronze bytes data %d + log %d != written %d", bronze.BytesData, bronze.BytesLog, bronze.BytesWritten)
	}
	if bronze.RowsTotal != 3 {
		t.Errorf("bronze live rows = %d, want 3 (the row with no user is dropped)", bronze.RowsTotal)
	}

	// Per expectation: the dropped row is counted as dropped, not only as
	// failed.
	if len(bronze.Expectations) != 2 {
		t.Fatalf("bronze has %d expectations, want 2", len(bronze.Expectations))
	}
	hasUser := bronze.Expectations[0]
	if hasUser.Name != "has_user" || hasUser.Policy != "drop" || hasUser.Passed != 3 || hasUser.Failed != 1 || hasUser.Dropped != 1 {
		t.Errorf("expectation = %+v, want has_user drop 3 passed, 1 failed, 1 dropped", hasUser)
	}
	// Row 4 breaks both rules, so each rule counts it, but it is one row
	// kept out of the table, not two.
	if smallAmount := bronze.Expectations[1]; smallAmount.Name != "small_amount" || smallAmount.Failed != 1 || smallAmount.Dropped != 1 {
		t.Errorf("expectation = %+v, want small_amount drop 1 failed, 1 dropped", smallAmount)
	}
	if bronze.Dropped != 1 {
		t.Errorf("bronze kept %d rows out, want 1: two rules rejected the same row", bronze.Dropped)
	}

	// Per operator: the aggregate's state in rows, not only in bytes.
	var agg NodeEvent
	for _, node := range committed.Nodes {
		if strings.HasPrefix(node.Label, "group") || strings.HasPrefix(node.Label, "aggregate") {
			agg = node
		}
	}
	if agg.Label == "" {
		t.Fatalf("no aggregate node in %v", labels(committed.Nodes))
	}
	if agg.StateRows != 2 || agg.StateRowsUpdated != 2 {
		t.Errorf("aggregate state = %d rows, %d updated, %d removed; want 2 rows and 2 updated",
			agg.StateRows, agg.StateRowsUpdated, agg.StateRowsRemoved)
	}

	// The process, per epoch.
	if committed.Metrics == nil {
		t.Fatal("committed epoch has no process metrics")
	}
	if committed.Metrics.HeapBytes <= 0 || committed.Metrics.MappedBytes <= 0 || committed.Metrics.Goroutines <= 0 {
		t.Errorf("process metrics = %+v, want a live heap, mapped memory and goroutines", committed.Metrics)
	}
	// The allocation figures are the change over the epoch, taken from
	// /gc/heap/allocs:bytes and :objects. The runtime publishes those
	// counters in chunks, as spans are refilled, not on every allocation:
	// over 200,000 windows that each really allocated, 99% of them showed
	// no change at all, and none showed less than a kibibyte. An epoch
	// over four rows is well under that granularity, so "it allocated
	// something" says nothing about this engine — only where the chunk
	// boundary happened to fall.
	//
	// What the epoch log can honestly promise is that the counters are
	// there, that neither runs backwards, and that the two agree. The
	// last of those has teeth: both are published at the same moment, so
	// one moving without the other means they were not read from the
	// window this epoch reports.
	allocBytes, allocObjects := committed.Metrics.AllocBytes, committed.Metrics.AllocObjects
	if allocBytes < 0 || allocObjects < 0 {
		t.Errorf("the epoch allocated %d bytes in %d objects; neither counter's change can be negative",
			allocBytes, allocObjects)
	}
	if (allocBytes > 0) != (allocObjects > 0) {
		t.Errorf("the epoch allocated %d bytes in %d objects; the two counters are published together, so they cannot disagree",
			allocBytes, allocObjects)
	}

	// Every stage of the epoch is timed.
	stages := map[string]bool{}
	for _, stage := range committed.Stages {
		stages[stage.Name] = true
	}
	for _, want := range stageNames {
		if !stages[want] {
			t.Errorf("committed epoch has no %q stage, only %v", want, stages)
		}
	}
}

func labels(nodes []NodeEvent) []string {
	out := make([]string, len(nodes))
	for i, node := range nodes {
		out[i] = node.Label
	}
	return out
}

// TestEventLogFailureCarriesCause checks that a failed epoch says where it
// failed and how far it got, instead of only leaving a sentence behind.
func TestEventLogFailureCarriesCause(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"user":"a","amount":10}`)
	testLake.mustRun(metered(testLake))

	// A file that is not JSON fails the read of the next epoch.
	landingBucket, err := storage.Open(t.Context(), testLake.landing)
	if err != nil {
		t.Fatal(err)
	}
	if err := landingBucket.Put(t.Context(), "day-999.json", strings.NewReader("not json\n")); err != nil {
		t.Fatal(err)
	}
	if _, err := testLake.run(metered(testLake), Retries(0)); err == nil {
		t.Fatal("the run with a broken file succeeded, want a failure")
	}

	evs, err := ReadEvents(t.Context(), testLake.ckpt, "metered")
	if err != nil {
		t.Fatal(err)
	}
	var failed Event
	for _, event := range evs {
		if event.Type == EventEpochFailed {
			failed = event
		}
	}
	if failed.Type == "" {
		t.Fatal("no epoch_failed event in the log")
	}
	if failed.ErrorKind != ErrorKindSource {
		t.Errorf("failed epoch error_kind = %q, want %q (error: %s)", failed.ErrorKind, ErrorKindSource, failed.Error)
	}
	// The broken file is found while the epoch is planned (the source is
	// asked for its schema), so the only stage the epoch reached is plan.
	// It still has to be reported: a reader has to be able to tell a
	// pipeline that dies while planning from one that dies while writing.
	if len(failed.Stages) == 0 {
		t.Fatal("failed epoch reports no stages, so there is no way to see how far it got")
	}
	if failed.Stages[0].Name != "plan" {
		t.Errorf("failed epoch reached stage %q, want plan", failed.Stages[0].Name)
	}
}

// TestEventLogFailureInReadCarriesSources checks that an epoch that fails
// after it was planned says what it had read.
func TestEventLogFailureInReadCarriesSources(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"id":1,"user":"a","amount":10}`)
	fail := withHook(func(_ string, point hookPoint, _ uint64) error {
		if point == hookAfterExec {
			return permanent(errors.New("metrics test: stop after the graph ran"))
		}
		return nil
	})
	if _, err := testLake.run(metered(testLake), Retries(0), fail); err == nil {
		t.Fatal("the run with a failing hook succeeded, want a failure")
	}
	evs, err := ReadEvents(t.Context(), testLake.ckpt, "metered")
	if err != nil {
		t.Fatal(err)
	}
	var failed Event
	for _, event := range evs {
		if event.Type == EventEpochFailed {
			failed = event
		}
	}
	if failed.Type == "" {
		t.Fatal("no epoch_failed event in the log")
	}
	if len(failed.Sources) != 1 || failed.Sources[0].Rows != 1 {
		t.Errorf("failed epoch sources = %+v, want the one source with the row it read", failed.Sources)
	}
	names := map[string]bool{}
	for _, stage := range failed.Stages {
		names[stage.Name] = true
	}
	if !names["plan"] || !names["read"] {
		t.Errorf("failed epoch stages = %v, want at least plan and read", names)
	}
}

// TestReadOldEventLog checks rule 11: an event log written before these
// fields existed still loads, and the new fields read as zero.
func TestReadOldEventLog(t *testing.T) {
	ckpt := memURL("oldevents")
	root, err := storage.Open(t.Context(), ckpt)
	if err != nil {
		t.Fatal(err)
	}
	pipelineBucket, err := storage.Sub(root, "shop")
	if err != nil {
		t.Fatal(err)
	}
	// Exactly what version 1 of the format wrote: no sources on a
	// committed epoch, no state rows, no process metrics, no error kind.
	old := strings.Join([]string{
		`{"time":"2026-12-07T10:00:00Z","pipeline":"shop","type":"run_started","message":"triggered"}`,
		`{"time":"2026-12-07T10:00:00.1Z","pipeline":"shop","type":"epoch_planned","epoch":1,` +
			`"sources":[{"name":"raw","from":null,"to":"eyJmaWxlcyI6W119"}]}`,
		`{"time":"2026-12-07T10:00:01Z","pipeline":"shop","type":"epoch_committed","epoch":1,"attempt":1,` +
			`"duration_ms":900,"nodes":[{"id":0,"label":"source raw","rows":3,"rows_in":3,` +
			`"duration_ms":0,"duration_us":120,"duration_ns":120400}],` +
			`"stages":[{"name":"plan","duration_ms":0,"duration_us":900}],` +
			`"tables":[{"name":"bronze","rows":3,"added":3,"removed":0,"version":1,"committed":true,` +
			`"expectations":[{"name":"has_user","policy":"drop","passed":2,"failed":1}],` +
			`"duration_ms":4,"bytes_written":512}]}`,
		`{"time":"2026-12-07T10:00:01.2Z","pipeline":"shop","type":"run_completed","duration_ms":1200}`,
	}, "\n") + "\n"
	if err := pipelineBucket.Put(t.Context(), eventsDir+"20261207T100000.000000000Z-00000001.jsonl", strings.NewReader(old)); err != nil {
		t.Fatal(err)
	}

	evs, err := ReadEvents(t.Context(), ckpt, "shop")
	if err != nil {
		t.Fatalf("an event log written before the new fields no longer loads: %v", err)
	}
	if len(evs) != 4 {
		t.Fatalf("read %d events, want 4", len(evs))
	}
	done := evs[2]
	if done.Type != EventEpochCommitted || done.DurationMS != 900 {
		t.Fatalf("third event = %+v, want the committed epoch", done)
	}
	if done.Tables[0].BytesWritten != 512 || done.Tables[0].Expectations[0].Failed != 1 {
		t.Errorf("old fields lost: %+v", done.Tables[0])
	}
	// The new fields are absent, so they read as zero, and nothing panics.
	if done.Metrics != nil || done.ErrorKind != "" || len(done.Sources) != 0 {
		t.Errorf("new fields are not zero on an old event: metrics %v, kind %q, sources %d",
			done.Metrics, done.ErrorKind, len(done.Sources))
	}
	if done.Nodes[0].StateRows != 0 || done.Tables[0].FilesAdded != 0 || done.Tables[0].Expectations[0].Dropped != 0 {
		t.Error("new fields are not zero on an old event")
	}

	// A new event still round-trips through the same encoding.
	data, err := json.Marshal(Event{Type: EventEpochCommitted, Epoch: 2,
		Sources: []SourceEvent{{Name: "raw", Rows: 7, Bytes: 99, ReadNS: 40_000}},
		Metrics: &EpochMetrics{HeapBytes: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	var back Event
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatal(err)
	}
	if back.Sources[0].Rows != 7 || back.Sources[0].Bytes != 99 || back.Metrics.HeapBytes != 1<<20 {
		t.Errorf("round trip lost fields: %s", data)
	}
}

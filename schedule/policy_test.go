package schedule_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/notify"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// dropBadFile writes a file the JSON reader cannot parse, so that every
// update of ingest fails until it is removed.
func (lake *lake) dropBadFile(t testing.TB) string {
	t.Helper()
	path := filepath.Join(lake.landing, "part-bad.json")
	if err := os.WriteFile(path, []byte("{\"user_id\": 1, \"page\": \"p1\"}\nnot json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// failedUpdates returns the failed updates of a pipeline.
func failedUpdates(rec *observe.Recorder, name string) []*observe.Update {
	var out []*observe.Update
	for _, update := range rec.History(name) {
		if update.State == observe.UpdateFailed {
			out = append(out, update)
		}
	}
	return out
}

// TestRetriesStopAfterTheirCount: with retries.count 2, a pipeline that
// keeps failing runs three updates (the first and two retries), then
// stops trying by itself and says why. A person's run still runs it, and
// Resume starts the retries again.
func TestRetriesStopAfterTheirCount(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	lake.dropBadFile(t)
	policy := schedule.Policy{Retries: schedule.Retries{Limited: true, Count: 2, Backoff: 5 * time.Millisecond}}
	harness := start(t, lake, func(ctx context.Context, svc *schedule.Service) {
		mustAdd(t, ctx, svc, lake.ingest(), schedule.Every(5*time.Millisecond), schedule.WithPolicy(policy))
	}, schedule.EngineOptions(engine.Retries(0)))
	waitFor(t, "the pipeline to stop retrying", func() bool {
		snapshot, _ := harness.svc.Snapshot("ingest")
		return snapshot.RetriesStopped != ""
	})
	time.Sleep(150 * time.Millisecond) // dozens of checks: none may start an update
	if got := len(failedUpdates(harness.rec, "ingest")); got != 3 {
		t.Fatalf("%d failed updates, want 3 (one and two retries)", got)
	}
	snapshot, _ := harness.svc.Snapshot("ingest")
	if !strings.Contains(snapshot.RetriesStopped, "retries.count is 2") || snapshot.NextCheck != nil {
		t.Fatalf("snapshot says %q with next check %v, want the count and no next check", snapshot.RetriesStopped, snapshot.NextCheck)
	}

	if err := harness.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the person's run", func() bool { return len(failedUpdates(harness.rec, "ingest")) == 4 })
	waitFor(t, "the pipeline to stop again", func() bool {
		snapshot, _ := harness.svc.Snapshot("ingest")
		return snapshot.RetriesStopped != "" && snapshot.State == observe.PipelineFailed
	})

	if err := harness.svc.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a retry after Resume", func() bool { return len(failedUpdates(harness.rec, "ingest")) >= 5 })
}

// TestRetriesOnlyOnTheirKinds: a failure whose kind is not in retries.on
// is not tried again; a settings change starts the pipeline again.
func TestRetriesOnlyOnTheirKinds(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	lake.dropBadFile(t)
	policy := schedule.Policy{Retries: schedule.Retries{Kinds: []string{engine.ErrorKindTimeout}, Backoff: 5 * time.Millisecond}}
	harness := start(t, lake, func(ctx context.Context, svc *schedule.Service) {
		mustAdd(t, ctx, svc, lake.ingest(), schedule.Every(5*time.Millisecond), schedule.WithPolicy(policy))
	}, schedule.EngineOptions(engine.Retries(0)))
	waitFor(t, "the pipeline to stop retrying", func() bool {
		snapshot, _ := harness.svc.Snapshot("ingest")
		return snapshot.RetriesStopped != ""
	})
	time.Sleep(100 * time.Millisecond)
	failed := failedUpdates(harness.rec, "ingest")
	if len(failed) != 1 {
		t.Fatalf("%d failed updates, want 1", len(failed))
	}
	snapshot, _ := harness.svc.Snapshot("ingest")
	if !strings.Contains(snapshot.RetriesStopped, "a "+failed[0].ErrorKind+" failure is not tried again") {
		t.Fatalf("snapshot says %q, want the kind %q", snapshot.RetriesStopped, failed[0].ErrorKind)
	}
	every := []string{}
	if _, err := harness.svc.Change(t.Context(), "ingest", schedule.Change{Policy: &schedule.Policy{Retries: schedule.Retries{Kinds: every, Backoff: 5 * time.Millisecond}}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the update after the change", func() bool { return len(failedUpdates(harness.rec, "ingest")) == 2 })
}

// TestATimedOutUpdateFails: an update longer than the pipeline's timeout
// is stopped and fails with the kind "timeout", and the next update,
// with a longer timeout, commits the input once.
func TestATimedOutUpdateFails(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 3)
	var slow atomic.Bool
	slow.Store(true)
	delay := stream.Func1("delay", func(value int64) int64 {
		if slow.Load() {
			time.Sleep(100 * time.Millisecond)
		}
		return value
	})
	pipeline := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	raw := pipeline.ReadFiles("view_files", lake.landing+"/", stream.JSON)
	pipeline.StreamingTable("views", raw.Select(delay.Call(stream.Col("user_id")).As("user_id"), stream.Col("page")))
	policy := schedule.Policy{Timeout: 50 * time.Millisecond, Retries: schedule.Retries{Limited: true, Count: 0}}
	harness := start(t, lake, func(ctx context.Context, svc *schedule.Service) {
		mustAdd(t, ctx, svc, pipeline, schedule.Manual(), schedule.WithPolicy(policy))
	}, schedule.EngineOptions(engine.Retries(0)))
	if err := harness.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the update to time out", func() bool { return len(failedUpdates(harness.rec, "ingest")) == 1 })
	failed := failedUpdates(harness.rec, "ingest")[0]
	if failed.ErrorKind != engine.ErrorKindTimeout || !strings.Contains(failed.Error, "timeout of 50ms") {
		t.Fatalf("failed update: kind %q, error %q; want the timeout", failed.ErrorKind, failed.Error)
	}
	waitFor(t, "the pipeline to stop retrying", func() bool {
		snapshot, _ := harness.svc.Snapshot("ingest")
		return snapshot.RetriesStopped != ""
	})

	slow.Store(false)
	longer := schedule.Policy{Timeout: time.Minute}
	if _, err := harness.svc.Change(t.Context(), "ingest", schedule.Change{Policy: &longer}); err != nil {
		t.Fatal(err)
	}
	if err := harness.svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the update to complete", func() bool {
		last, found := harness.rec.Last("ingest")
		return found && last.State == observe.UpdateCompleted
	})
	last, _ := harness.rec.Last("ingest")
	if last.Rows != 3 {
		t.Fatalf("the update after the timeout wrote %d rows, want 3", last.Rows)
	}
}

// TestFailureKindsMatchTheEngine: the kinds a retry policy may name in
// stream.yaml are the engine's failure kinds.
func TestFailureKindsMatchTheEngine(t *testing.T) {
	engineKinds := []string{engine.ErrorKindSource, engine.ErrorKindCompute, engine.ErrorKindTable, engine.ErrorKindSink,
		engine.ErrorKindState, engine.ErrorKindCheckpoint, engine.ErrorKindExpectation, engine.ErrorKindGate,
		engine.ErrorKindSchema, engine.ErrorKindContract, engine.ErrorKindUpstream, engine.ErrorKindTimeout,
		engine.ErrorKindBudget, engine.ErrorKindOther}
	if !slices.Equal(config.FailureKinds, engineKinds) {
		t.Fatalf("config.FailureKinds = %v, want %v", config.FailureKinds, engineKinds)
	}
}

// TestAFailedUpdateIsANotice: a failed update posts update_failed with
// its update, its error kind and what the retry policy does next.
func TestAFailedUpdateIsANotice(t *testing.T) {
	var guard sync.Mutex
	var got []notify.Payload
	receiver := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var payload notify.Payload
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Errorf("body: %v", err)
		}
		guard.Lock()
		got = append(got, payload)
		guard.Unlock()
	}))
	defer receiver.Close()
	notifier, err := notify.New("shop", []notify.Target{{Name: "ops", URL: receiver.URL}},
		[]notify.Rule{{Events: []string{notify.UpdateFailed}, Targets: []string{"ops"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer notifier.Close(t.Context())

	lake := newLake(t)
	lake.drop(t, 2)
	lake.dropBadFile(t)
	policy := schedule.Policy{Retries: schedule.Retries{Limited: true, Count: 1, Backoff: 5 * time.Millisecond}}
	harness := start(t, lake, func(ctx context.Context, svc *schedule.Service) {
		mustAdd(t, ctx, svc, lake.ingest(), schedule.Every(5*time.Millisecond), schedule.WithPolicy(policy))
	}, schedule.EngineOptions(engine.Retries(0)), schedule.Notifications(notifier))
	received := func() []notify.Payload {
		guard.Lock()
		defer guard.Unlock()
		return slices.Clone(got)
	}
	waitFor(t, "two notices", func() bool { return len(received()) == 2 })
	failed := failedUpdates(harness.rec, "ingest")
	first, second := received()[0], received()[1]
	if first.Event != notify.UpdateFailed || first.Pipeline != "ingest" || first.UpdateID != failed[0].ID ||
		first.ErrorKind != failed[0].ErrorKind || first.ErrorKind == "" || !strings.Contains(first.Message, "it is tried again in 5ms") {
		t.Fatalf("first notice %+v, update %+v", first, failed[0])
	}
	if !strings.Contains(second.Message, "it is not tried again by itself") || second.Details["retries_stopped"] == nil {
		t.Fatalf("second notice %+v", second)
	}
}

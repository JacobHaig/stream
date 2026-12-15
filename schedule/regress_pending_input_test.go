package schedule_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// waitingPipeline reads the landing folder into "bronze" and selects two
// columns out of it into "silver". While the folder holds no row with
// those columns the pipeline cannot bind them, so its update ends in
// "waiting": no error, and nothing committed.
func waitingPipeline(lake *lake) *stream.Pipeline {
	pipeline := stream.NewPipeline("tiers", stream.Storage(lake.storage))
	pipeline.StreamingTable("bronze", pipeline.ReadFiles("raw", lake.landing+"/", stream.JSON))
	pipeline.StreamingTable("silver", pipeline.ReadTable("bronze").Select("id", "amount"))
	return pipeline
}

// writeColumnless puts a file of rows with no columns in the landing
// folder. It is real input: the source lists it and nothing has read it.
// It just carries no schema the pipeline can bind.
func writeColumnless(test testing.TB, lake *lake, name string) {
	test.Helper()
	if err := os.WriteFile(filepath.Join(lake.landing, name), []byte("{}\n{}\n"), 0o644); err != nil {
		test.Fatal(err)
	}
}

// runsStarted counts the updates a pipeline actually started, from the
// engine's own event log. The recorder folds repeated waiting updates into
// one history entry, so the history cannot tell a pipeline that keeps
// trying from one that gave up; the event log can.
//
// This is polled while the pipeline runs, so it reads a log that is being
// written: a count that cannot be read right now is 0, to be read again on
// the next pass, never a failure. The log is also written behind the run —
// the engine buffers events and flushes them afterwards — so the count
// trails the runs that have really started and only ever climbs to the
// truth. Both are reasons to retry rather than to conclude.
func runsStarted(lake *lake, pipeline string) int {
	evs, err := engine.ReadEvents(context.Background(), lake.checkpoints, pipeline)
	if err != nil {
		return 0
	}
	started := 0
	for _, event := range evs {
		if event.Type == engine.EventRunStarted {
			started++
		}
	}
	return started
}

// TestWaitingPipelineKeepsReadingPendingInput: a pipeline must never go
// quiet while input it has not read sits in its source.
//
// An update that ends in "waiting" returns no error and commits no
// offsets, so the file that made it wait is still unread. The scheduler
// used to record what the sources held when the update started and then
// answer "no new input" at every later check, because the offsets had not
// moved since. The pipeline started one update and never looked again: a
// file on disk nobody reads, no error, and a dashboard that says
// "waiting". The committed offsets are the only honest memory here, and
// they say the file is unread.
func TestWaitingPipelineKeepsReadingPendingInput(t *testing.T) {
	lake := newLake(t)
	writeColumnless(t, lake, "part-000.json")
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, waitingPipeline(lake), schedule.Every(20*time.Millisecond))
	})

	// The pipeline waits, with the file listed and unread.
	harness.waitUpdate("tiers", func(update *observe.Update) bool { return update.State == observe.UpdateWaiting }, "the first waiting update")
	waitFor(t, "the unread file to show as backlog", func() bool {
		snap, _ := harness.svc.Snapshot("tiers")
		return snap.Waiting != nil && snap.Error == nil && snap.Backlog == 1
	})

	// The input is still unread, so the trigger must keep bringing the
	// pipeline back to it.
	waitFor(t, "the scheduler to try the unread file again", func() bool {
		return runsStarted(lake, "tiers") >= 3
	})

	// And once a file with the columns lands, the rows are read.
	if err := os.WriteFile(filepath.Join(lake.landing, "part-900.json"),
		[]byte(`{"id": 1, "amount": 10}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	harness.waitUpdate("tiers", func(update *observe.Update) bool {
		return update.State == observe.UpdateCompleted && update.Rows > 0
	}, "the update that reads the rows")
}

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
func waitingPipeline(l *lake) *stream.Pipeline {
	p := stream.NewPipeline("tiers", stream.Storage(l.storage))
	p.StreamingTable("bronze", p.ReadFiles("raw", l.landing+"/", stream.JSON))
	p.StreamingTable("silver", p.ReadTable("bronze").Select("id", "amount"))
	return p
}

// writeColumnless puts a file of rows with no columns in the landing
// folder. It is real input: the source lists it and nothing has read it.
// It just carries no schema the pipeline can bind.
func writeColumnless(t testing.TB, l *lake, name string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(l.landing, name), []byte("{}\n{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// runsStarted counts the updates a pipeline actually started, from the
// engine's own event log. The recorder folds repeated waiting updates into
// one history entry, so the history cannot tell a pipeline that keeps
// trying from one that gave up; the event log can.
func runsStarted(t testing.TB, l *lake, pipeline string) int {
	t.Helper()
	evs, err := engine.ReadEvents(context.Background(), l.checkpoints, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, ev := range evs {
		if ev.Type == engine.EventRunStarted {
			n++
		}
	}
	return n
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
	l := newLake(t)
	writeColumnless(t, l, "part-000.json")
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, waitingPipeline(l), schedule.Every(20*time.Millisecond))
	})

	// The pipeline waits, with the file listed and unread.
	h.waitUpdate("tiers", func(u *observe.Update) bool { return u.State == observe.UpdateWaiting }, "the first waiting update")
	waitFor(t, "the unread file to show as backlog", func() bool {
		snap, _ := h.svc.Snapshot("tiers")
		return snap.Waiting != nil && snap.Error == nil && snap.Backlog == 1
	})

	// The input is still unread, so the trigger must keep bringing the
	// pipeline back to it.
	waitFor(t, "the scheduler to try the unread file again", func() bool {
		return runsStarted(t, l, "tiers") >= 3
	})

	// And once a file with the columns lands, the rows are read.
	if err := os.WriteFile(filepath.Join(l.landing, "part-900.json"),
		[]byte(`{"id": 1, "amount": 10}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	h.waitUpdate("tiers", func(u *observe.Update) bool {
		return u.State == observe.UpdateCompleted && u.Rows > 0
	}, "the update that reads the rows")
}

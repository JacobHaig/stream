package schedule_test

import (
	"context"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// A gate at a PAUSE PIPELINE level pauses the pipeline after its update
// commits; new files wait until Resume. RunChecks measures the gates
// again over the stored table, with no update.
func TestGatePausesThePipeline(t *testing.T) {
	l := newLake(t)
	l.drop(t, 3)
	gated := stream.NewPipeline("ingest", stream.Storage(l.storage))
	gated.StreamingTable("views", gated.ReadFiles("view_files", l.landing+"/", stream.JSON),
		stream.Gate("small_ids", "range(user_id, 0, 1)", stream.ErrorAt(1).Then(stream.PausePipeline)))
	h := start(t, l, func(ctx context.Context, s *schedule.Service) {
		mustAdd(t, ctx, s, gated, schedule.Every(20*time.Millisecond))
	})
	first := h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Rows == 3 }, "first update")
	if first.State != observe.UpdateCompleted || first.Checks == nil || first.Checks.Error != 1 {
		t.Fatalf("first update %s, checks %+v", first.State, first.Checks)
	}
	waitFor(t, "the pause", func() bool {
		snapshot, _ := h.svc.Snapshot("ingest")
		return snapshot.State == observe.PipelinePaused && snapshot.Paused
	})
	updates := len(h.updates("ingest"))
	l.drop(t, 1)
	time.Sleep(150 * time.Millisecond)
	if now := len(h.updates("ingest")); now != updates {
		t.Fatalf("the paused pipeline ran: %d -> %d updates", updates, now)
	}

	checks, err := h.svc.RunChecks(t.Context(), "ingest", schedule.By("tester"))
	if err != nil {
		t.Fatal(err)
	}
	if len(checks.Tables) != 1 || checks.Tables[0].RowsTotal != 3 || len(checks.Tables[0].Gates) != 1 ||
		checks.Tables[0].Gates[0].Severity != "error" {
		t.Fatalf("checks %+v", checks)
	}
	if now := len(h.updates("ingest")); now != updates {
		t.Errorf("the checks run made an update: %d -> %d", updates, now)
	}

	if err := h.svc.Resume("ingest"); err != nil {
		t.Fatal(err)
	}
	h.waitUpdate("ingest", func(u *observe.Update) bool { return u.Rows == 1 }, "the update after resume")
}

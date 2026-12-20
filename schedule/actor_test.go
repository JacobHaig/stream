package schedule_test

import (
	"context"
	"testing"
	"time"

	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// TestActorIsRecorded checks that a control action records who asked for
// it in its event, and that the update it queues records it too, from the
// engine's run_started event, so a replay of the log keeps it. Every
// update, the service's own too, records the identity it ran as.
func TestActorIsRecorded(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 1)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Manual(), schedule.WithPolicy(schedule.Policy{RunAs: "ingest-bot"}))
	})
	actorOf := func(kind string) string {
		events := harness.rec.Events(observe.EventFilter{Pipeline: "ingest", Type: kind, Limit: 100})
		if len(events) == 0 {
			return "<none>"
		}
		return events[len(events)-1].Actor
	}

	if err := harness.svc.Pause("ingest", schedule.By("alice")); err != nil {
		t.Fatal(err)
	}
	if err := harness.svc.Resume("ingest", schedule.By("bob")); err != nil {
		t.Fatal(err)
	}
	if got := actorOf("paused"); got != "alice" {
		t.Errorf("paused actor = %q, want alice", got)
	}
	if got := actorOf("resumed"); got != "bob" {
		t.Errorf("resumed actor = %q, want bob", got)
	}

	if err := harness.svc.RunNow("ingest", schedule.By("carol")); err != nil {
		t.Fatal(err)
	}
	update := harness.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.Cause == observe.CauseManual && update.State == observe.UpdateCompleted
	}, "the manual run")
	if update.Actor != "carol" || update.RunAs != "ingest-bot" {
		t.Errorf("update actor = %q, run as %q; want carol, ingest-bot", update.Actor, update.RunAs)
	}
	if snapshot, _ := harness.svc.Snapshot("ingest"); snapshot.RunAs != "ingest-bot" {
		t.Errorf("pipeline runs as %q, want ingest-bot", snapshot.RunAs)
	}
	waitFor(t, "the queued event", func() bool { return actorOf("update_queued") == "carol" })
	if got := actorOf("run_started"); got != "carol" {
		t.Errorf("run_started actor = %q, want carol", got)
	}

	if err := harness.svc.FullRefresh("ingest", schedule.By("dave")); err != nil {
		t.Fatal(err)
	}
	refresh := harness.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.FullRefresh && update.State == observe.UpdateCompleted
	}, "the full refresh")
	if refresh.Actor != "dave" || actorOf("full_refresh_requested") != "dave" {
		t.Errorf("full refresh actor = %q, event actor %q, want dave", refresh.Actor, actorOf("full_refresh_requested"))
	}

	// The service's own updates name nobody.
	if _, err := harness.svc.Change(t.Context(), "ingest", schedule.Change{Trigger: new(schedule.Every(20 * time.Millisecond)), Actor: "erin"}); err != nil {
		t.Fatal(err)
	}
	if got := actorOf("settings_changed"); got != "erin" {
		t.Errorf("settings_changed actor = %q, want erin", got)
	}
	lake.drop(t, 1)
	scheduled := harness.waitUpdate("ingest", func(update *observe.Update) bool {
		return update.Cause != observe.CauseManual && !update.FullRefresh && update.Rows > 0
	}, "a scheduled update")
	if scheduled.Actor != "" || scheduled.RunAs != "ingest-bot" {
		t.Errorf("scheduled update actor = %q, run as %q; want none, ingest-bot", scheduled.Actor, scheduled.RunAs)
	}
}

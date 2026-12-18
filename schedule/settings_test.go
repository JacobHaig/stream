package schedule_test

import (
	"context"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// copier is a pipeline of its own name that copies the landing folder.
func (lake *lake) copier(name string) *stream.Pipeline {
	pipeline := stream.NewPipeline(name, stream.Storage(lake.storage))
	pipeline.StreamingTable(name+"_rows", pipeline.ReadFiles(name+"_files", lake.landing+"/", stream.JSON))
	return pipeline
}

// The pipelines of a pool with one slot all run, and a pipeline can move
// to another pool while the service runs.
func TestComputePoolLimitsItsUpdates(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 3)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		for _, name := range []string{"one", "two", "three"} {
			mustAdd(t, ctx, service, lake.copier(name), schedule.Every(15*time.Millisecond), schedule.Compute("single"))
		}
	}, schedule.ComputePool("single", 1), schedule.ComputePool("wide", 0))
	for range 3 {
		lake.drop(t, 2)
		time.Sleep(40 * time.Millisecond)
	}
	for _, name := range []string{"one", "two", "three"} {
		waitFor(t, name+" to read every row", func() bool {
			var rows int64
			for _, update := range harness.updates(name) {
				if update.State == observe.UpdateCompleted {
					rows += update.Rows
				}
			}
			return rows == 9
		})
	}
	finished := 0
	for _, name := range []string{"one", "two", "three"} {
		for _, update := range harness.updates(name) {
			if update.Ended != nil {
				finished++
			}
		}
	}
	pools := harness.svc.Pools()
	if len(pools) != 2 || pools[0].Name != "single" || pools[0].MaxConcurrentUpdates != 1 || len(pools[0].Pipelines) != 3 ||
		pools[1].Name != "wide" || len(pools[1].Pipelines) != 0 {
		t.Fatalf("pools: %+v", pools)
	}
	if finished < 3 {
		t.Fatalf("only %d updates ran", finished)
	}
	if err := harness.svc.SetCompute("three", "wide"); err != nil {
		t.Fatal(err)
	}
	if snapshot, _ := harness.svc.Snapshot("three"); snapshot.Compute != "wide" {
		t.Fatalf("three is in %q", snapshot.Compute)
	}
}

// The pool's running count never passes its limit.
func TestComputePoolRunningCount(t *testing.T) {
	lake := newLake(t)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		for _, name := range []string{"one", "two"} {
			mustAdd(t, ctx, service, lake.copier(name), schedule.Continuous(), schedule.Compute("single"))
		}
	}, schedule.ComputePool("single", 1))
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		lake.drop(t, 1)
		for _, pool := range harness.svc.Pools() {
			if pool.Name == "single" && pool.Running > 1 {
				t.Fatalf("pool single runs %d updates", pool.Running)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// SetTrigger changes when a running pipeline checks its sources.
func TestSetTrigger(t *testing.T) {
	lake := newLake(t)
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.ingest(), schedule.Manual())
	})
	waitFor(t, "a run to be taken", func() bool { return harness.svc.RunNow("ingest") == nil })
	harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first update")
	lake.drop(t, 3)
	time.Sleep(100 * time.Millisecond)
	for _, update := range harness.updates("ingest") {
		if update.Cause == observe.CauseNewData {
			t.Fatal("a manual pipeline ran on new data")
		}
	}
	if err := harness.svc.SetTrigger("ingest", schedule.Every(20*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	harness.waitUpdate("ingest", func(update *observe.Update) bool { return update.Cause == observe.CauseNewData && update.Rows == 3 }, "an update on new data")
	if snapshot, _ := harness.svc.Snapshot("ingest"); snapshot.Trigger.Kind != "every" || snapshot.Trigger.Every != "20ms" {
		t.Fatalf("trigger: %+v", snapshot.Trigger)
	}
	if err := harness.svc.SetTrigger("ingest", schedule.Once()); err == nil {
		t.Fatal("a once trigger was set on a running pipeline")
	}
	if err := harness.svc.SetTrigger("nowhere", schedule.Manual()); err == nil {
		t.Fatal("an unknown pipeline took a trigger")
	}
}

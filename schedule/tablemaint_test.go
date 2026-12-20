package schedule_test

import (
	"context"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/table"
)

// maintainedIngest is lake.ingest with maintenance properties on its
// table.
func (lake *lake) maintainedIngest(properties map[string]string) *stream.Pipeline {
	pipeline := stream.NewPipeline("ingest", stream.Storage(lake.storage))
	var opts []stream.TableOption
	for key, value := range properties {
		opts = append(opts, stream.Property(key, value))
	}
	pipeline.StreamingTable("views", pipeline.ReadFiles("view_files", lake.landing+"/", stream.JSON), opts...)
	return pipeline
}

// lastRun returns the recorded run of one tier of a table, and whether
// there is one.
func lastRun(t *testing.T, location string, tier table.Tier) (table.MaintenanceRun, bool) {
	t.Helper()
	runs, err := table.LastRuns(t.Context(), location)
	if err != nil {
		t.Fatal(err)
	}
	for _, run := range runs {
		if run.Tier == tier {
			return run, true
		}
	}
	return table.MaintenanceRun{}, false
}

// TestTableMaintenanceRunsOnlyInItsWindow: a tier set to 'window' never
// runs outside a maintenance window that holds the pipeline, runs once
// when one opens, and not again in the same window. A tier with an
// interval runs at the first idle point, and not again before the
// interval has passed.
func TestTableMaintenanceRunsOnlyInItsWindow(t *testing.T) {
	// Sunday 4 January 2026, an hour before the window opens at 02:00.
	var clock atomic.Pointer[time.Time]
	setClock := func(moment time.Time) { clock.Store(&moment) }
	setClock(time.Date(2026, 1, 4, 1, 0, 0, 0, time.UTC))
	cron, err := schedule.ParseCronIn("0 2 * * SUN", "UTC")
	if err != nil {
		t.Fatal(err)
	}
	lake := newLake(t)
	lake.drop(t, 2)
	lake.drop(t, 2)
	properties := map[string]string{
		"pipelines.maintenance.compact_full":  "window",
		"pipelines.maintenance.compact_light": "1 hour",
	}
	harness := start(t, lake, func(ctx context.Context, svc *schedule.Service) {
		mustAdd(t, ctx, svc, lake.maintainedIngest(properties), schedule.Every(5*time.Millisecond))
	}, schedule.Clock(func() time.Time { return *clock.Load() }),
		schedule.MaintenanceCheck(5*time.Millisecond), schedule.TableMaintenanceCheck(5*time.Millisecond),
		schedule.Maintenance(schedule.MaintenanceWindow{Pipeline: "ingest", Cron: cron, Duration: 2 * time.Hour, Reason: "compaction"}))
	location := filepath.Join(lake.storage, "views")
	waitFor(t, "the first update", func() bool {
		last, found := harness.rec.Last("ingest")
		return found && last.State == observe.UpdateCompleted
	})

	// Outside the window the interval tier runs, the window tier does not.
	waitFor(t, "the light compaction", func() bool { _, found := lastRun(t, location, table.TierLightCompaction); return found })
	light, _ := lastRun(t, location, table.TierLightCompaction)
	lake.drop(t, 2)
	time.Sleep(200 * time.Millisecond) // dozens of checks and idle points
	if run, found := lastRun(t, location, table.TierFullCompaction); found {
		t.Fatalf("the full compaction ran outside its window: %+v", run)
	}
	if again, _ := lastRun(t, location, table.TierLightCompaction); !again.Started.Equal(light.Started) {
		t.Fatalf("the light compaction ran again before its hour: %+v, then %+v", light, again)
	}

	// The window opens: the window tier runs once, and only once.
	setClock(time.Date(2026, 1, 4, 2, 0, 30, 0, time.UTC))
	waitFor(t, "the full compaction in the window", func() bool { _, found := lastRun(t, location, table.TierFullCompaction); return found })
	full, _ := lastRun(t, location, table.TierFullCompaction)
	if full.Error != "" || full.Version == 0 || !strings.Contains(full.Summary, "packed") {
		t.Fatalf("the full compaction: %+v", full)
	}
	time.Sleep(200 * time.Millisecond)
	if again, _ := lastRun(t, location, table.TierFullCompaction); !again.Started.Equal(full.Started) {
		t.Fatalf("the full compaction ran twice in one window: %+v, then %+v", full, again)
	}
	found := false
	for _, event := range harness.rec.Events(observe.EventFilter{Pipeline: "ingest"}) {
		if event.Type == "table_maintenance" && strings.Contains(event.Message, "table views: compact_full (in the maintenance window)") {
			found = true
		}
	}
	if !found {
		t.Fatal("no table_maintenance event for the full compaction")
	}

	// After the window, and after the light tier's hour, only the light
	// tier runs again.
	setClock(time.Date(2026, 1, 4, 4, 30, 0, 0, time.UTC))
	waitFor(t, "the light compaction after its hour", func() bool {
		again, _ := lastRun(t, location, table.TierLightCompaction)
		return again.Started.After(light.Started)
	})
	time.Sleep(100 * time.Millisecond)
	if again, _ := lastRun(t, location, table.TierFullCompaction); !again.Started.Equal(full.Started) {
		t.Fatalf("the full compaction ran after its window closed: %+v", again)
	}
}

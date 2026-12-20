package schedule_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uhstray-io/stream/notify"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// TestAMaintenanceWindowHoldsItsPool: while the window of its pool is
// open, a pipeline starts no update by itself, though new input arrives.
// The API shows the window, and the notices and events say when it opens
// and closes. When it closes, the pipeline runs what waited. A person's
// run is not held.
func TestAMaintenanceWindowHoldsItsPool(t *testing.T) {
	var guard sync.Mutex
	var notices []notify.Payload
	receiver := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var payload notify.Payload
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Errorf("body: %v", err)
		}
		guard.Lock()
		notices = append(notices, payload)
		guard.Unlock()
	}))
	defer receiver.Close()
	notifier, err := notify.New("shop", []notify.Target{{Name: "ops", URL: receiver.URL}},
		[]notify.Rule{{Events: []string{notify.MaintenanceStarted, notify.MaintenanceEnded}, Targets: []string{"ops"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer notifier.Close(t.Context())
	received := func() []notify.Payload {
		guard.Lock()
		defer guard.Unlock()
		return slices.Clone(notices)
	}

	// Sunday 4 January 2026, a minute before the window opens at 02:00.
	var clock atomic.Pointer[time.Time]
	setClock := func(moment time.Time) { clock.Store(&moment) }
	setClock(time.Date(2026, 1, 4, 1, 59, 0, 0, time.UTC))
	cron, err := schedule.ParseCronIn("0 2 * * SUN", "UTC")
	if err != nil {
		t.Fatal(err)
	}
	lake := newLake(t)
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, svc *schedule.Service) {
		mustAdd(t, ctx, svc, lake.ingest(), schedule.Every(5*time.Millisecond), schedule.Compute("large"))
	}, schedule.ComputePool("large", 0), schedule.Clock(func() time.Time { return *clock.Load() }),
		schedule.MaintenanceCheck(5*time.Millisecond), schedule.Notifications(notifier),
		schedule.Maintenance(schedule.MaintenanceWindow{Pool: "large", Cron: cron, Duration: 2 * time.Hour, Reason: "database backup"}))
	svc, rec := harness.svc, harness.rec
	completed := func() int {
		count := 0
		for _, update := range rec.History("ingest") {
			if update.State == observe.UpdateCompleted {
				count++
			}
		}
		return count
	}
	waitFor(t, "the first update", func() bool { return completed() == 1 })
	windows := svc.Maintenance()
	if len(windows) != 1 || windows[0].Open || windows[0].Next == nil || !windows[0].Next.Equal(time.Date(2026, 1, 4, 2, 0, 0, 0, time.UTC)) ||
		windows[0].Pool != "large" || windows[0].Timezone != "UTC" || windows[0].DurationSeconds != 7200 {
		t.Fatalf("before the window: %+v", windows)
	}

	setClock(time.Date(2026, 1, 4, 2, 0, 30, 0, time.UTC))
	until := time.Date(2026, 1, 4, 4, 0, 0, 0, time.UTC)
	waitFor(t, "the window to hold the pipeline", func() bool {
		snapshot, _ := svc.Snapshot("ingest")
		return snapshot.Maintenance != nil && snapshot.Maintenance.Open && snapshot.Maintenance.Until.Equal(until) &&
			snapshot.NextCheck == nil
	})
	for _, pool := range svc.Pools() {
		if pool.Name == "large" && (pool.Maintenance == nil || pool.Maintenance.Reason != "database backup") {
			t.Fatalf("pool large: %+v, want its open window", pool)
		}
	}
	lake.drop(t, 3)
	time.Sleep(150 * time.Millisecond) // dozens of checks: none may start an update
	if got := completed(); got != 1 {
		t.Fatalf("%d updates during the window, want none after the first", got)
	}

	setClock(time.Date(2026, 1, 4, 4, 0, 30, 0, time.UTC))
	waitFor(t, "the update after the window", func() bool { return completed() == 2 })
	snapshot, _ := svc.Snapshot("ingest")
	if snapshot.Maintenance != nil {
		t.Fatalf("after the window: %+v", snapshot.Maintenance)
	}
	waitFor(t, "two notices", func() bool { return len(received()) == 2 })
	opened, closed := received()[0], received()[1]
	if opened.Event != notify.MaintenanceStarted || opened.Pool != "large" ||
		!strings.Contains(opened.Message, "the maintenance of pool large started; it ends at 2026-01-04T04:00:00Z (database backup)") ||
		!slices.Equal(anyStrings(opened.Details["pipelines"]), []string{"ingest"}) {
		t.Fatalf("the first notice: %+v", opened)
	}
	if closed.Event != notify.MaintenanceEnded || closed.Message != "the maintenance of pool large ended (database backup)" {
		t.Fatalf("the second notice: %+v", closed)
	}
	var kinds []string
	for _, event := range rec.Events(observe.EventFilter{Pipeline: "ingest"}) {
		if strings.HasPrefix(event.Type, "maintenance_") {
			kinds = append(kinds, event.Type)
		}
	}
	if !slices.Equal(kinds, []string{"maintenance_started", "maintenance_ended"}) {
		t.Fatalf("events %v", kinds)
	}

	// The next window: a person's run is not held.
	setClock(time.Date(2026, 1, 11, 2, 30, 0, 0, time.UTC))
	waitFor(t, "the next window", func() bool {
		snapshot, _ := svc.Snapshot("ingest")
		return snapshot.Maintenance != nil
	})
	if err := svc.RunNow("ingest"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the person's run", func() bool { return completed() == 3 })
}

func anyStrings(value any) []string {
	items, _ := value.([]any)
	var out []string
	for _, item := range items {
		text, _ := item.(string)
		out = append(out, text)
	}
	return out
}

// TestAWindowOpenAtStartHoldsTheFirstUpdate: a pipeline whose own window
// is open when the service starts runs its first update when the window
// closes, not at the start.
func TestAWindowOpenAtStartHoldsTheFirstUpdate(t *testing.T) {
	var clock atomic.Pointer[time.Time]
	setClock := func(moment time.Time) { clock.Store(&moment) }
	setClock(time.Date(2026, 3, 2, 12, 10, 0, 0, time.UTC))
	lake := newLake(t)
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, svc *schedule.Service) {
		mustAdd(t, ctx, svc, lake.ingest(), schedule.Every(5*time.Millisecond))
	}, schedule.Clock(func() time.Time { return *clock.Load() }), schedule.MaintenanceCheck(5*time.Millisecond),
		schedule.Maintenance(schedule.MaintenanceWindow{Pipeline: "ingest", Cron: schedule.MustCron("@hourly").In(time.UTC), Duration: 30 * time.Minute}))
	snapshot, _ := harness.svc.Snapshot("ingest")
	if snapshot.Maintenance == nil || snapshot.Maintenance.Pipeline != "ingest" ||
		!snapshot.Maintenance.Since.Equal(time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("at the start: %+v", snapshot.Maintenance)
	}
	time.Sleep(100 * time.Millisecond)
	if history := harness.rec.History("ingest"); len(history) != 0 {
		t.Fatalf("%d updates during the window, want none", len(history))
	}
	setClock(time.Date(2026, 3, 2, 12, 30, 0, 0, time.UTC))
	waitFor(t, "the first update", func() bool {
		last, found := harness.rec.Last("ingest")
		return found && last.State == observe.UpdateCompleted
	})
}

// TestMaintenanceWindowsNeedWhatWhenAndHowLong: Run refuses a window that
// does not say what it holds, when it opens or for how long.
func TestMaintenanceWindowsNeedWhatWhenAndHowLong(t *testing.T) {
	cron := schedule.MustCron("@daily")
	for _, test := range []struct {
		window schedule.MaintenanceWindow
		want   string
	}{
		{schedule.MaintenanceWindow{Cron: cron, Duration: time.Hour}, "set one of Pool and Pipeline"},
		{schedule.MaintenanceWindow{Pool: "large", Pipeline: "ingest", Cron: cron, Duration: time.Hour}, "set one of Pool and Pipeline"},
		{schedule.MaintenanceWindow{Pool: "large", Duration: time.Hour}, "no Cron"},
		{schedule.MaintenanceWindow{Pool: "large", Cron: cron}, "more than 0"},
	} {
		svc := schedule.New(nil, nil, schedule.Checkpoints(t.TempDir()), schedule.Logger(quiet()), schedule.Maintenance(test.window))
		if err := svc.Run(t.Context()); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%+v: %v, want %q", test.window, err, test.want)
		}
	}
}

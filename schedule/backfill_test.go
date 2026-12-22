package schedule_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
)

// dayFolder writes one file of rows into a day's folder beside the landing
// folder and returns the folder.
func (lake *lake) dayFolder(test testing.TB, day string, rows int) string {
	test.Helper()
	folder := filepath.Join(filepath.Dir(lake.landing), "days", day)
	if err := os.MkdirAll(folder, 0o755); err != nil {
		test.Fatal(err)
	}
	var text strings.Builder
	for index := range rows {
		fmt.Fprintf(&text, `{"user_id": %d, "page": "p%d"}`+"\n", index, index%3)
	}
	if err := os.WriteFile(filepath.Join(folder, "part-001.json"), []byte(text.String()), 0o644); err != nil {
		test.Fatal(err)
	}
	return folder
}

// shop copies a folder. As a backfill, its source reads under a name of
// its own.
func (lake *lake) shop(folder string, options ...stream.PipelineOption) *stream.Pipeline {
	source := "shop_files"
	if len(options) > 0 {
		source = "shop_files__backfill_" + filepath.Base(folder)
	}
	pipeline := stream.NewPipeline("shop", append([]stream.PipelineOption{stream.Storage(lake.storage)}, options...)...)
	pipeline.StreamingTable("shop_rows", pipeline.ReadFiles(source, folder+"/", stream.JSON))
	return pipeline
}

func (lake *lake) shopBackfill(folder string) *stream.Pipeline {
	return lake.shop(folder, stream.Backfill("backfill "+folder, map[string]string{"shop_files": "shop_files__backfill_" + filepath.Base(folder)}))
}

// reports collects what a backfill reports.
type reports struct {
	lock sync.Mutex
	last observe.Backfill
	all  []observe.Backfill
}

func (got *reports) add(backfill observe.Backfill) {
	got.lock.Lock()
	defer got.lock.Unlock()
	got.last = backfill
	got.all = append(got.all, backfill)
}

func (got *reports) latest() observe.Backfill {
	got.lock.Lock()
	defer got.lock.Unlock()
	return got.last.Clone()
}

// The final report is visible before the scheduler releases the pipeline
// for another backfill. Wait for that release before reading the result.
func (test *harness) waitBackfill(name string, got *reports) observe.Backfill {
	test.t.Helper()
	waitFor(test.t, "the backfill of "+name+" to end", func() bool {
		_, running := test.svc.RunningBackfill(name)
		return !running
	})
	return got.latest()
}

func newBackfill(backfillID int64, values ...string) observe.Backfill {
	backfill := observe.Backfill{Number: backfillID, Pipeline: "shop", Parameter: "day", Created: time.Now().UTC()}
	for _, value := range values {
		backfill.Values = append(backfill.Values, observe.BackfillValue{Value: value, State: observe.ValuePending})
	}
	return backfill
}

// startShop runs the shop pipeline over its own folder once.
func startShop(t *testing.T, lake *lake) *harness {
	lake.drop(t, 2)
	harness := start(t, lake, func(ctx context.Context, service *schedule.Service) {
		mustAdd(t, ctx, service, lake.shop(lake.landing), schedule.Manual())
	})
	waitFor(t, "a run to be taken", func() bool { return harness.svc.RunNow("shop") == nil })
	harness.waitUpdate("shop", func(update *observe.Update) bool { return update.State == observe.UpdateCompleted }, "the first update")
	return harness
}

func ownOffset(t *testing.T, lake *lake) []byte {
	t.Helper()
	checkpoint, err := engine.ReadCheckpoint(t.Context(), lake.checkpoints, "shop")
	if err != nil {
		t.Fatal(err)
	}
	return checkpoint.Ends["shop_files"]
}

// A backfill runs each value as an update of its own, with the value in
// the update's reason, and leaves the pipeline's own offsets alone.
func TestBackfillRunsEachValue(t *testing.T) {
	lake := newLake(t)
	harness := startShop(t, lake)
	own := ownOffset(t, lake)
	days := []string{"2026-12-01", "2026-12-02", "2026-12-03"}
	folders := map[string]string{}
	for index, day := range days {
		folders[day] = lake.dayFolder(t, day, index+1)
	}
	got := &reports{}
	step := func(ctx context.Context, index int, value string) (schedule.RunOptions, func() (engine.Pipeline, error), error) {
		reason := fmt.Sprintf("backfill 1: day=%s (%d of %d)", value, index+1, len(days))
		return schedule.RunOptions{Reason: reason, Settings: "hash-" + value},
			func() (engine.Pipeline, error) { return lake.shopBackfill(folders[value]), nil }, nil
	}
	if err := harness.svc.StartBackfill(newBackfill(1, days...), step, got.add); err != nil {
		t.Fatal(err)
	}
	if err := harness.svc.StartBackfill(newBackfill(2, days...), step, got.add); !errors.Is(err, schedule.ErrBackfillRunning) {
		t.Fatalf("a second backfill started: %v", err)
	}
	backfill := harness.waitBackfill("shop", got)
	if backfill.State != observe.BackfillCompleted || backfill.Ended == nil {
		t.Fatalf("backfill: %+v", backfill)
	}
	for index, value := range backfill.Values {
		if value.State != observe.ValueCompleted || value.Rows != int64(index+1) || value.UpdateID == 0 || value.SettingsHash != "hash-"+value.Value {
			t.Fatalf("value %d: %+v", index, value)
		}
		update, found := harness.rec.Update("shop", value.UpdateID)
		if !found || !strings.Contains(update.Reason, "day="+value.Value) || update.SettingsHash != "hash-"+value.Value {
			t.Fatalf("update of %s: %+v", value.Value, update)
		}
	}
	if !bytes.Equal(ownOffset(t, lake), own) {
		t.Fatal("the backfill moved the pipeline's own offsets")
	}

	// The pipeline's own update after it reads its own new file only.
	lake.drop(t, 4)
	if err := harness.svc.RunNow("shop"); err != nil {
		t.Fatal(err)
	}
	harness.waitUpdate("shop", func(update *observe.Update) bool {
		return update.State == observe.UpdateCompleted && update.ID > backfill.Values[2].UpdateID
	}, "the pipeline's own update")
	last := harness.updates("shop")
	if update := last[len(last)-1]; update.Rows != 4 || len(update.Recomputed) != 0 {
		t.Fatalf("the pipeline's own update: rows %d, recomputed %v", update.Rows, update.Recomputed)
	}
}

// A value that cannot be prepared fails the backfill; the values after it
// do not run.
func TestBackfillStopsAtAFailedValue(t *testing.T) {
	lake := newLake(t)
	harness := startShop(t, lake)
	folder := lake.dayFolder(t, "2026-12-01", 1)
	got := &reports{}
	step := func(ctx context.Context, index int, value string) (schedule.RunOptions, func() (engine.Pipeline, error), error) {
		if value == "bad" {
			return schedule.RunOptions{}, nil, errors.New("no such day")
		}
		return schedule.RunOptions{Reason: "backfill " + value}, func() (engine.Pipeline, error) { return lake.shopBackfill(folder), nil }, nil
	}
	if err := harness.svc.StartBackfill(newBackfill(1, "2026-12-01", "bad", "2026-12-03"), step, got.add); err != nil {
		t.Fatal(err)
	}
	backfill := harness.waitBackfill("shop", got)
	states := []observe.ValueState{backfill.Values[0].State, backfill.Values[1].State, backfill.Values[2].State}
	if backfill.State != observe.BackfillFailed || states[0] != observe.ValueCompleted || states[1] != observe.ValueFailed ||
		states[2] != observe.ValuePending || !strings.Contains(backfill.Error, "no such day") {
		t.Fatalf("backfill %s (%s): %v", backfill.State, backfill.Error, states)
	}

	// Resume runs the values that did not complete: the first is skipped.
	again := &reports{}
	resumed := backfill.Clone()
	resumed.Values[1].Value = "2026-12-01"
	if err := harness.svc.StartBackfill(resumed, step, again.add); err != nil {
		t.Fatal(err)
	}
	if finished := harness.waitBackfill("shop", again); finished.State != observe.BackfillCompleted || finished.Values[0].UpdateID != backfill.Values[0].UpdateID {
		t.Fatalf("resumed: %+v", finished)
	}
}

// Canceling a backfill stops it at the value that runs.
func TestBackfillCancel(t *testing.T) {
	lake := newLake(t)
	harness := startShop(t, lake)
	folder := lake.dayFolder(t, "2026-12-01", 1)
	got := &reports{}
	waiting := make(chan struct{})
	step := func(ctx context.Context, index int, value string) (schedule.RunOptions, func() (engine.Pipeline, error), error) {
		if index == 1 {
			close(waiting)
			<-ctx.Done()
			return schedule.RunOptions{}, nil, ctx.Err()
		}
		return schedule.RunOptions{Reason: "backfill " + value}, func() (engine.Pipeline, error) { return lake.shopBackfill(folder), nil }, nil
	}
	if err := harness.svc.StartBackfill(newBackfill(4, "a", "b", "c"), step, got.add); err != nil {
		t.Fatal(err)
	}
	<-waiting
	if err := harness.svc.CancelBackfill("shop", 5); !errors.Is(err, schedule.ErrNotRunning) {
		t.Fatalf("cancel of another backfill: %v", err)
	}
	if err := harness.svc.CancelBackfill("shop", 4); err != nil {
		t.Fatal(err)
	}
	backfill := got.latest()
	if backfill.State != observe.BackfillCanceled || backfill.Values[0].State != observe.ValueCompleted ||
		backfill.Values[1].State != observe.ValueCanceled || backfill.Values[2].State != observe.ValuePending {
		t.Fatalf("backfill: %+v", backfill)
	}
}

// A backfill that runs when the service stops ends as interrupted.
func TestBackfillInterruptedByStop(t *testing.T) {
	lake := newLake(t)
	harness := startShop(t, lake)
	got := &reports{}
	waiting := make(chan struct{})
	step := func(ctx context.Context, index int, value string) (schedule.RunOptions, func() (engine.Pipeline, error), error) {
		close(waiting)
		<-ctx.Done()
		return schedule.RunOptions{}, nil, ctx.Err()
	}
	if err := harness.svc.StartBackfill(newBackfill(1, "a", "b"), step, got.add); err != nil {
		t.Fatal(err)
	}
	<-waiting
	harness.stop()
	if backfill := harness.waitBackfill("shop", got); backfill.State != observe.BackfillInterrupted || backfill.Values[0].State != observe.ValueInterrupted {
		t.Fatalf("backfill: %+v", backfill)
	}
}

// A backfill cannot read a source of the pipeline from another place
// under the source's own name.
func TestBackfillRefusesAMovedSource(t *testing.T) {
	lake := newLake(t)
	harness := startShop(t, lake)
	folder := lake.dayFolder(t, "2026-12-01", 1)
	moved := stream.NewPipeline("shop", stream.Storage(lake.storage), stream.Backfill("moved", map[string]string{"x": "y"}))
	moved.StreamingTable("shop_rows", moved.ReadFiles("shop_files", folder+"/", stream.JSON))
	var err error
	waitFor(t, "the pipeline to be idle", func() bool {
		_, err = harness.svc.RunWith(t.Context(), "shop", schedule.RunOptions{Backfill: true}, func() (engine.Pipeline, error) { return moved, nil })
		return !errors.Is(err, schedule.ErrBusy)
	})
	if err == nil || !strings.Contains(err.Error(), "from another place under its own name") {
		t.Fatalf("RunWith = %v", err)
	}
	if _, err := harness.svc.RunWith(t.Context(), "shop", schedule.RunOptions{Backfill: true, FullRefresh: true},
		func() (engine.Pipeline, error) { return lake.shopBackfill(folder), nil }); err == nil {
		t.Fatal("a backfill ran as a full refresh")
	}
}

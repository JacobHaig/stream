package observe_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
)

// TestMergedLogBuildsTheSameHistory: the engine merges the files of its
// event log while a service runs. A process that reads the log afterwards
// builds what the live events built, field for field, totals and process
// metrics included. So does one whose stored history ends at a file that is
// gone by then, and one that finds the last update interrupted.
func TestMergedLogBuildsTheSameHistory(t *testing.T) {
	const updates = 50
	lake, info := newShopLake(t), describeShop(t)
	live := observe.NewRecorder(observe.Logger(quietLog()))
	live.Register(info, "manual")
	eng := engine.New(engine.Checkpoints(lake.checkpoints), engine.Logger(quietLog()), engine.OnEvent(live.Handle))
	if err := eng.Add(shopPipeline(lake.landing, lake.storage), engine.Triggered()); err != nil {
		t.Fatal(err)
	}
	stored := observe.NewRecorder(observe.Logger(quietLog()), observe.Persist(lake.checkpoints))
	stored.Register(info, "manual")
	source := observe.NewLogSource(stored, lake.checkpoints)
	if err := source.Add(t.Context(), shop); err != nil {
		t.Fatal(err)
	}
	for number := range updates {
		lake.write(t, fmt.Sprintf(`{"user_id": %d, "page": "home"}`, number), `{"user_id": 0}`)
		if _, err := eng.RunPipeline(t.Context(), shop, engine.RunOptions{Cause: observe.CauseNewData}); err != nil {
			t.Fatal(err)
		}
		if number == 4 {
			if err := source.Sync(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := eng.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	objects, err := os.ReadDir(filepath.Join(lake.checkpoints, shop, "events"))
	if err != nil {
		t.Fatal(err)
	}
	// Each update flushes when it starts, commits and ends.
	if len(objects) > 2*updates {
		t.Fatalf("%d objects after %d updates: nothing was merged", len(objects), updates)
	}

	replayed, dropped := replay(t, lake.checkpoints, info)
	if dropped.Dropped() != 0 {
		t.Errorf("%d unreadable lines", dropped.Dropped())
	}
	sameUpdates(t, "replay of the merged log", live.History(shop), replayed.History(shop), nil)

	resumed := observe.NewRecorder(observe.Logger(quietLog()), observe.Persist(lake.checkpoints))
	resumed.Register(info, "manual")
	if err := resumed.Load(t.Context(), shop); err != nil {
		t.Fatal(err)
	}
	if resume := resumed.Resume(shop); resume.Mode != observe.ResumeFromPosition {
		t.Fatalf("resume = %+v, want a position", resume)
	}
	if _, err := os.Stat(filepath.Join(lake.checkpoints, shop, resumed.Resume(shop).Position.Key)); !os.IsNotExist(err) {
		t.Fatalf("the file the stored history ends at is still there (%v)", err)
	}
	source = observe.NewLogSource(resumed, lake.checkpoints)
	if err := source.Add(t.Context(), shop); err != nil {
		t.Fatal(err)
	}
	if err := source.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := updateIDs(resumed.History(shop)); len(got) != updates {
		t.Fatalf("the history carried on holds %v", got)
	}
	// The first five come from the stored history. A process numbers its
	// messages itself.
	sameUpdates(t, "history carried on over the merged log", live.History(shop)[5:], resumed.History(shop)[5:], func(update *observe.Update) {
		for index := range update.Events {
			update.Events[index].Seq = 0
		}
	})

	// The process dies in the middle of an update.
	now := time.Now().UTC()
	writeEventFile(t, lake.checkpoints, now.Format("20060102T150405.000000000Z"), 1, []string{
		fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"run_started","cause":"manual"}`, now.Format(time.RFC3339Nano)),
		fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"epoch_committed","epoch":51,"tables":[{"name":"bronze","rows":7,"added":7,"committed":true}]}`,
			now.Format(time.RFC3339Nano))})
	interrupted, _ := replay(t, lake.checkpoints, info)
	interrupted.CloseInterrupted("the service stopped")
	history := interrupted.History(shop)
	if last := history[len(history)-1]; len(history) != updates+1 || last.State != observe.UpdateCanceled || last.Rows != 7 {
		t.Errorf("%d updates, the last %s with %d rows; want %d, canceled with 7", len(history), last.State, last.Rows, updates+1)
	}
}

// TestRetentionKeepsTotals: an update that runs for longer than the events
// are kept, through two crashes, has the same totals and measurements when
// it is built again from the log: while it runs, after it has ended, and
// until a later update has ended too. Then it goes as a whole.
func TestRetentionKeepsTotals(t *testing.T) {
	const epochs = 900
	lake, info := newShopLake(t), describeShop(t)
	start := time.Now().UTC().Add(-100 * 24 * time.Hour)
	epoch := uint64(1000)
	file := func(run string, sequence int, lines ...string) {
		writeEventFile(t, lake.checkpoints, run, sequence, lines)
	}
	at := func(offset time.Duration) string { return start.Add(offset).Format(time.RFC3339Nano) }
	runID := func(offset time.Duration) string { return start.Add(offset).Format("20060102T150405.000000000Z") }
	file(runID(-time.Hour), 1,
		fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"run_started","cause":"manual","reason":"before"}`, at(-time.Hour)),
		fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"run_completed"}`, at(-time.Hour)))
	for process := range 3 {
		began := time.Duration(process) * 24 * time.Hour
		file(runID(began), 1, fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"run_started","cause":"schedule","reason":"process %d"}`, at(began), process))
		for number := range epochs / 3 {
			epoch++
			moment := at(began + time.Duration(number)*time.Minute)
			lines := []string{
				fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"epoch_planned","epoch":%d}`, moment, epoch),
				fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"epoch_started","epoch":%d,"attempt":1}`, moment, epoch),
				fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"epoch_committed","epoch":%d,"duration_ms":%d,`+
					`"sources":[{"name":"raw","rows":%d,"bytes":%d,"read_ns":%d}],"nodes":[{"id":1,"label":"raw","rows":%d,"duration_ns":%d,"state_bytes":%d}],`+
					`"stages":[{"name":"compute","duration_us":%d}],"metrics":{"heap_bytes":%d,"cpu_seconds":0.25,"input_rows":%d,"epoch_ns":%d},`+
					`"tables":[{"name":"bronze","rows":%d,"added":%d,"version":%d,"committed":true,"bytes_written":%d,`+
					`"expectations":[{"name":"has_page","policy":"drop","passed":%d,"failed":1,"dropped":1}]}]}`,
					moment, epoch, 5+number%7, number+1, 100+number, 1000+number, number+1, 2000+number, number, 3000+number, 1<<20+number, number+1, 5_000_000+number,
					number, number, epoch, 4000+number, number),
			}
			if number%100 == 50 {
				lines = append(lines, fmt.Sprintf(`{"time":%q,"pipeline":"shop","type":"epoch_retry","epoch":%d,"attempt":2,"error":"try again","error_kind":"table"}`, moment, epoch+1))
			}
			file(runID(began), number+2, lines...)
		}
	}

	// whole gets every event; nothing expires for it.
	whole, _ := replay(t, lake.checkpoints, info)
	if current, running := whole.Current(shop); !running || current.Retries != 9 {
		t.Fatalf("the long update is not there: %+v", current)
	}
	updates := func(recorder *observe.Recorder) []*observe.Update {
		history := recorder.History(shop)
		if current, running := recorder.Current(shop); running {
			history = append(history, &current)
		}
		return history
	}
	// Each process numbers its updates and messages itself.
	anonymous := func(update *observe.Update) {
		update.ID = 0
		if len(update.Spans) > 0 { // the first is named after the update's number
			update.Spans = slices.Clone(update.Spans)
			update.Spans[0].Name = ""
		}
		if update.Ended == nil { // measured up to now
			update.DurationMS, update.ElapsedMS = 0, 0
			if len(update.Spans) > 0 {
				update.Spans[0].DurationMS = 0
			}
		}
		for index := range update.Events {
			update.Events[index].Seq, update.Events[index].UpdateID = 0, 0
		}
	}
	kept := func(what string, from int) {
		t.Helper()
		rebuilt, source := replay(t, lake.checkpoints, info)
		if source.Dropped() != 0 {
			t.Errorf("%s: %d unreadable lines", what, source.Dropped())
		}
		sameUpdates(t, what, updates(whole)[from:], updates(rebuilt), anonymous)
	}
	update := func(first int) {
		t.Helper()
		ending := func(event engine.Event) {
			if event.Type == engine.EventRunCompleted { // not in the log yet
				kept("while the update runs", first)
			}
			whole.Handle(event)
		}
		lake.write(t, fmt.Sprintf(`{"user_id": %d, "page": "home"}`, lake.files), `{"user_id": 0}`)
		// Every event has expired by the time it is written.
		eng := engine.New(engine.Checkpoints(lake.checkpoints), engine.Logger(quietLog()), engine.OnEvent(ending),
			engine.EventRetention(time.Nanosecond))
		if err := eng.Add(shopPipeline(lake.landing, lake.storage), engine.Triggered()); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.RunPipeline(t.Context(), shop, engine.RunOptions{Cause: observe.CauseNewData}); err != nil {
			t.Fatal(err)
		}
		if err := eng.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	update(0) // it goes on in this process, and ends
	long := whole.History(shop)[1]
	if long.State != observe.UpdateCompleted || long.Rows < 100_000 || long.EpochsElided == 0 {
		t.Fatalf("the long update ended %s with %d rows", long.State, long.Rows)
	}
	kept("after it ended", 1)
	objects, err := os.ReadDir(filepath.Join(lake.checkpoints, shop, "events"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(objects[0].Name(), ".segment") && !strings.HasSuffix(objects[1].Name(), ".segment") {
		t.Fatalf("the log was not touched: it begins with %s", objects[0].Name())
	}
	for later := 2; later < 8; later++ {
		update(later - 1)
		kept("after a later one ended", later)
	}
}

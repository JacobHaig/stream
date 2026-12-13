package observe_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/observe"
)

// These tests hold the run model to its one input, the durable event log:
// a recorder that reads the log a real engine wrote must build what a
// recorder fed the same events as they happened built, and a log that a
// crash tore or an older engine wrote must still load.

const shop = "shop"

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// shopLake is a temp folder with a landing folder of JSON files, table
// storage and checkpoints. The event log is under the checkpoints, in
// <checkpoints>/shop/events/.
type shopLake struct {
	landing, storage, checkpoints string
	files                         int
}

func newShopLake(t *testing.T) *shopLake {
	t.Helper()
	dir := t.TempDir()
	lake := &shopLake{landing: filepath.Join(dir, "landing"), storage: filepath.Join(dir, "lake"),
		checkpoints: filepath.Join(dir, "checkpoints")}
	for _, folder := range []string{lake.landing, lake.storage, lake.checkpoints} {
		if err := os.MkdirAll(folder, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return lake
}

// write puts a JSON Lines file into the landing folder, named to sort
// after the files before it, and returns its path.
func (lake *shopLake) write(t *testing.T, lines ...string) string {
	t.Helper()
	lake.files++
	path := filepath.Join(lake.landing, fmt.Sprintf("part-%03d.json", lake.files))
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// shopPipeline reads the JSON files of landing into "bronze", dropping
// the rows with no page, and counts the rows per page into "per_page".
// While no row of its input has a page column it cannot bind the column,
// and an update of it waits.
func shopPipeline(landing, storage string) *stream.Pipeline {
	pipeline := stream.NewPipeline(shop, stream.Storage(storage))
	raw := pipeline.ReadFiles("raw", landing+"/", stream.JSON)
	pipeline.StreamingTable("bronze", raw, stream.Expect("has_page", stream.Col("page").IsNotNull(), stream.Drop))
	pipeline.MaterializedView("per_page", pipeline.ReadTable("bronze").GroupBy("page").Agg(stream.Count().As("views")))
	return pipeline
}

// describeShop describes the shop pipeline compiled against a sample
// file, so that its flows carry their operators. The pipeline the test
// runs starts with no input it can compile, and the description must not
// depend on that.
func describeShop(t *testing.T) *observe.PipelineInfo {
	t.Helper()
	sample := newShopLake(t)
	sample.write(t, `{"user_id": 1, "page": "home"}`)
	info, err := observe.Describe(t.Context(), shopPipeline(sample.landing, sample.storage))
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// shopRun is what real updates of the shop pipeline leave behind: the
// checkpoint folder with the event log the engine wrote, the pipeline's
// description, and two recorders that took the engine's events as they
// happened. live got the events alone, as the engine's OnEvent gave them;
// scheduled also got the scheduler's Begin before each update.
type shopRun struct {
	lake      *shopLake
	info      *observe.PipelineInfo
	live      *observe.Recorder
	scheduled *observe.Recorder
}

// runShop runs five updates of the shop pipeline on one engine: one that
// waits for its input, two that write, one that fails on a file it cannot
// parse, and a full refresh.
func runShop(t *testing.T) *shopRun {
	t.Helper()
	run := &shopRun{lake: newShopLake(t), info: describeShop(t),
		live: observe.NewRecorder(observe.WithLogger(quietLog())), scheduled: observe.NewRecorder(observe.WithLogger(quietLog()))}
	run.live.Register(run.info, "manual")
	run.scheduled.Register(run.info, "manual")
	eng := engine.New(engine.Checkpoints(run.lake.checkpoints), engine.Logger(quietLog()),
		engine.Backoff(time.Millisecond, time.Millisecond),
		engine.OnEvent(func(event engine.Event) {
			run.live.Handle(event)
			run.scheduled.Handle(event)
		}))
	if err := eng.Add(shopPipeline(run.lake.landing, run.lake.storage), engine.Triggered()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := eng.Stop(t.Context()); err != nil {
			t.Errorf("stop the engine: %v", err)
		}
	}()
	update := func(options engine.RunOptions, want engine.State) {
		t.Helper()
		run.scheduled.Begin(shop, options.Cause, options.Reason, options.FullRefresh)
		result, err := eng.RunPipeline(t.Context(), shop, options)
		if result.State != want {
			t.Fatalf("update %+v ended %s (%v), want %s", options, result.State, err, want)
		}
	}

	run.lake.write(t, `{}`, `{}`)
	update(engine.RunOptions{Cause: observe.CauseManual, Reason: "run now"}, engine.StateWaiting)
	run.lake.write(t, `{"user_id": 1, "page": "home"}`, `{"user_id": 2, "page": "cart"}`, `{"user_id": 3}`)
	update(engine.RunOptions{Cause: observe.CauseNewData, Reason: "new files in raw"}, engine.StateCompleted)
	run.lake.write(t, `{"user_id": 4, "page": "home"}`)
	update(engine.RunOptions{Cause: observe.CauseSchedule, Reason: "every 1m"}, engine.StateCompleted)
	bad := run.lake.write(t, `{"user_id": 5, "page": "home"}`, `not json`)
	update(engine.RunOptions{Cause: observe.CauseManual, Reason: "run now"}, engine.StateFailed)
	if err := os.Remove(bad); err != nil {
		t.Fatal(err)
	}
	update(engine.RunOptions{Cause: observe.CauseFullRefresh, Reason: "full refresh requested", FullRefresh: true}, engine.StateCompleted)
	return run
}

// replay builds the run model of the shop pipeline from the event log
// alone, as a process that did not run the pipeline does.
func replay(t *testing.T, checkpoints string, info *observe.PipelineInfo) (*observe.Recorder, *observe.LogSource) {
	t.Helper()
	recorder := observe.NewRecorder(observe.WithLogger(quietLog()))
	recorder.Register(info, "manual")
	source := observe.NewLogSource(recorder, checkpoints)
	if err := source.Add(t.Context(), shop); err != nil {
		t.Fatal(err)
	}
	if err := source.Sync(t.Context()); err != nil {
		t.Fatalf("read the event log: %v", err)
	}
	return recorder, source
}

// sameUpdates fails the test unless both histories hold the same updates,
// field for field. normalize, if set, is applied to a copy of each update
// on both sides first.
func sameUpdates(t *testing.T, what string, want, got []*observe.Update, normalize func(*observe.Update)) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d updates, want %d: %v", what, len(got), len(want), updateIDs(got))
	}
	for index := range want {
		wantUpdate, gotUpdate := *want[index], *got[index]
		wantUpdate.Events, gotUpdate.Events = slices.Clone(wantUpdate.Events), slices.Clone(gotUpdate.Events)
		if normalize != nil {
			normalize(&wantUpdate)
			normalize(&gotUpdate)
		}
		if !reflect.DeepEqual(wantUpdate, gotUpdate) {
			t.Errorf("%s: update %d differs:\n%s", what, wantUpdate.ID, firstDifference(wantUpdate, gotUpdate))
		}
	}
}

func updateIDs(updates []*observe.Update) []string {
	var ids []string
	for _, update := range updates {
		ids = append(ids, fmt.Sprintf("%d %s %s", update.ID, update.Cause, update.State))
	}
	return ids
}

// firstDifference shows where two values first differ, as indented JSON,
// with a few lines of context.
func firstDifference(want, got any) string {
	wantLines, gotLines := indentedLines(want), indentedLines(got)
	for index := 0; index < max(len(wantLines), len(gotLines)); index++ {
		wantLine, gotLine := lineAt(wantLines, index), lineAt(gotLines, index)
		if wantLine != gotLine {
			from := max(index-4, 0)
			return fmt.Sprintf("line %d, after:\n%s\nwant: %s\ngot:  %s", index+1,
				strings.Join(wantLines[from:index], "\n"), wantLine, gotLine)
		}
	}
	return "no difference in JSON: the values differ in something JSON does not show (a nil against an empty slice, a time zone)"
}

func indentedLines(value any) []string {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return []string{err.Error()}
	}
	return strings.Split(string(data), "\n")
}

func lineAt(lines []string, index int) string {
	if index < len(lines) {
		return lines[index]
	}
	return "<end>"
}

// TestReplayBuildsWhatTheLiveEventsBuilt: the recorder builds the run
// model from the event log now, where it used to take the engine's events
// as they happened. Both must build the same updates from the same
// events, or a restart and a workspace that only reads the lake would
// show a history the running service never showed.
func TestReplayBuildsWhatTheLiveEventsBuilt(t *testing.T) {
	run := runShop(t)
	replayed, source := replay(t, run.lake.checkpoints, run.info)

	live := run.live.History(shop)
	// Not vacuous: the updates cover a wait, writes with dropped rows, a
	// failure and a full refresh.
	if got := updateIDs(live); !slices.Equal(got, []string{"1 manual waiting", "2 new_data completed",
		"3 schedule completed", "4 manual failed", "5 full_refresh completed"}) {
		t.Fatalf("live history = %v", got)
	}
	if source.Dropped() != 0 {
		t.Errorf("an intact log dropped %d lines", source.Dropped())
	}

	t.Run("events alone", func(t *testing.T) {
		sameUpdates(t, "replay against live", live, replayed.History(shop), nil)
	})

	t.Run("after the scheduler's Begin", func(t *testing.T) {
		// Begin opens the update when the scheduler queues it, before the
		// engine writes anything, and the log does not record that time:
		// a replay can only say the update was queued when it started.
		// Begin also sends a message of its own, so the recorder's message
		// sequence, which Event.Seq carries, runs ahead of a replay's.
		// Both are facts of one process, and nothing else may differ.
		normalize := func(update *observe.Update) {
			update.Queued = time.Time{}
			for index := range update.Events {
				update.Events[index].Seq = 0
			}
		}
		sameUpdates(t, "replay against live with Begin", run.scheduled.History(shop), replayed.History(shop), normalize)
	})
}

// eventFiles lists the event files of the shop pipeline, oldest first.
func eventFiles(t *testing.T, checkpoints string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(checkpoints, shop, "events", "*.jsonl"))
	if err != nil || len(files) == 0 {
		t.Fatalf("event files = %v, %v", files, err)
	}
	slices.Sort(files)
	return files
}

// TestTornLastLineLoads: a crash can leave the last line of the event log
// half written. The model must still load, keep every event before that
// line, and count the line as dropped.
func TestTornLastLineLoads(t *testing.T) {
	run := runShop(t)
	whole, _ := replay(t, run.lake.checkpoints, run.info)
	wholeHistory := whole.History(shop)
	last := wholeHistory[len(wholeHistory)-1]

	files := eventFiles(t, run.lake.checkpoints)
	newest := files[len(files)-1]
	content, err := os.ReadFile(newest)
	if err != nil {
		t.Fatal(err)
	}
	lineStart := bytes.LastIndexByte(bytes.TrimSuffix(content, []byte("\n")), '\n') + 1
	torn := lineStart + (len(content)-lineStart)/2
	if !strings.Contains(string(content[lineStart:]), `"run_completed"`) {
		t.Fatalf("the last line of the log is %q, want the run_completed of the last update", content[lineStart:])
	}
	if err := os.WriteFile(newest, content[:torn], 0o644); err != nil {
		t.Fatal(err)
	}

	recorder, source := replay(t, run.lake.checkpoints, run.info)
	if source.Dropped() != 1 {
		t.Errorf("Dropped = %d, want the torn line counted once", source.Dropped())
	}
	// Every update the torn line did not end is whole.
	sameUpdates(t, "updates before the torn line", wholeHistory[:len(wholeHistory)-1], recorder.History(shop), nil)
	// The update it ended holds every event before it, and is still open:
	// the log never said that it ended.
	open, isOpen := recorder.Current(shop)
	if !isOpen || open.ID != last.ID {
		t.Fatalf("open update = %d (open %v), want update %d", open.ID, isOpen, last.ID)
	}
	if want := last.Events[:len(last.Events)-1]; !reflect.DeepEqual(open.Events, want) {
		t.Errorf("open update events:\n%s", firstDifference(want, open.Events))
	}
	// A second read neither fails on the torn line nor counts it again.
	if err := source.Sync(t.Context()); err != nil {
		t.Fatalf("read again: %v", err)
	}
	if source.Dropped() != 1 {
		t.Errorf("Dropped after a second read = %d, want 1", source.Dropped())
	}
}

// oldRuns is an event log as engines before run_started carried a reason
// and a full-refresh flag wrote it, by hand. The first and third runs
// come from Engine.Run, which gave run_started no cause either; the
// second and fourth from RunPipeline, which gave it a cause. The fourth
// is a full refresh, which only its full_refresh event says.
var oldRuns = [][]string{{
	`{"time":"2026-12-01T09:00:00Z","pipeline":"shop","type":"run_started","message":"update"}`,
	`{"time":"2026-12-01T09:00:00.010Z","pipeline":"shop","type":"table_decision","table":"bronze","decision":"new","message":"first run"}`,
	`{"time":"2026-12-01T09:00:00.020Z","pipeline":"shop","type":"epoch_planned","epoch":1}`,
	`{"time":"2026-12-01T09:00:00.030Z","pipeline":"shop","type":"epoch_started","epoch":1,"attempt":1}`,
	`{"time":"2026-12-01T09:00:00.050Z","pipeline":"shop","type":"epoch_committed","epoch":1,"duration_ms":20,` +
		`"nodes":[{"id":0,"label":"source raw","rows":3}],` +
		`"tables":[{"name":"bronze","rows":3,"added":3,"removed":0,"version":1,"committed":true,"duration_ms":5,"bytes_written":900}]}`,
	`{"time":"2026-12-01T09:00:00.060Z","pipeline":"shop","type":"run_completed","duration_ms":60}`,
}, {
	`{"time":"2026-12-01T10:00:00Z","pipeline":"shop","type":"run_started","cause":"manual","message":"update"}`,
	`{"time":"2026-12-01T10:00:00.020Z","pipeline":"shop","type":"epoch_planned","epoch":2}`,
	`{"time":"2026-12-01T10:00:00.030Z","pipeline":"shop","type":"epoch_started","epoch":2,"attempt":1}`,
	`{"time":"2026-12-01T10:00:00.050Z","pipeline":"shop","type":"epoch_committed","epoch":2,"duration_ms":20,` +
		`"tables":[{"name":"bronze","rows":2,"added":2,"removed":0,"version":2,"committed":true,"duration_ms":4,"bytes_written":600}]}`,
	`{"time":"2026-12-01T10:00:00.060Z","pipeline":"shop","type":"run_completed","duration_ms":60}`,
}, {
	`{"time":"2026-12-01T11:00:00Z","pipeline":"shop","type":"run_started","message":"update"}`,
	`{"time":"2026-12-01T11:00:00.020Z","pipeline":"shop","type":"epoch_planned","epoch":3}`,
	`{"time":"2026-12-01T11:00:00.030Z","pipeline":"shop","type":"epoch_started","epoch":3,"attempt":1}`,
	`{"time":"2026-12-01T11:00:00.040Z","pipeline":"shop","type":"epoch_failed","epoch":3,"attempt":1,"error":"source raw: bad file"}`,
	`{"time":"2026-12-01T11:00:00.050Z","pipeline":"shop","type":"run_failed","duration_ms":50,"error":"source raw: bad file"}`,
}, {
	`{"time":"2026-12-01T12:00:00Z","pipeline":"shop","type":"run_started","cause":"full_refresh","message":"update with full refresh"}`,
	`{"time":"2026-12-01T12:00:00.010Z","pipeline":"shop","type":"full_refresh","cause":"requested"}`,
	`{"time":"2026-12-01T12:00:00.020Z","pipeline":"shop","type":"epoch_planned","epoch":1}`,
	`{"time":"2026-12-01T12:00:00.030Z","pipeline":"shop","type":"epoch_started","epoch":1,"attempt":1}`,
	`{"time":"2026-12-01T12:00:00.050Z","pipeline":"shop","type":"epoch_committed","epoch":1,"duration_ms":20,` +
		`"tables":[{"name":"bronze","rows":5,"added":5,"removed":0,"version":3,"committed":true,"duration_ms":5,"bytes_written":1500}]}`,
	`{"time":"2026-12-01T12:00:00.060Z","pipeline":"shop","type":"run_completed","duration_ms":60}`,
}}

// writeEventFile writes lines as one event file of the shop pipeline:
// flush number seq of the engine run with id runID.
func writeEventFile(t *testing.T, checkpoints, runID string, seq int, lines []string) {
	t.Helper()
	folder := filepath.Join(checkpoints, shop, "events")
	if err := os.MkdirAll(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("%s-%08d.jsonl", runID, seq)
	if err := os.WriteFile(filepath.Join(folder, name), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// writeOldLog writes oldRuns, one event file per run, all of one engine
// run.
func writeOldLog(t *testing.T, checkpoints string) {
	t.Helper()
	for index, lines := range oldRuns {
		writeEventFile(t, checkpoints, "20261201T085959.000000000Z", index+1, lines)
	}
}

// updateSummary is what the dashboard's list says about an update.
type updateSummary struct {
	UpdateID     int64
	Cause        string
	Reason       string
	State        observe.UpdateState
	FullRefresh  bool
	Rows         int64
	BytesWritten int64
	Error        string
}

func summarize(updates []*observe.Update) []updateSummary {
	var out []updateSummary
	for _, update := range updates {
		out = append(out, updateSummary{UpdateID: update.ID, Cause: update.Cause, Reason: update.Reason, State: update.State,
			FullRefresh: update.FullRefresh, Rows: update.Rows, BytesWritten: update.BytesWritten, Error: update.Error})
	}
	return out
}

// oldHistory is the history oldRuns must build.
var oldHistory = []updateSummary{
	{UpdateID: 1, Cause: observe.CauseRun, State: observe.UpdateCompleted, Rows: 3, BytesWritten: 900},
	{UpdateID: 2, Cause: observe.CauseManual, State: observe.UpdateCompleted, Rows: 2, BytesWritten: 600},
	{UpdateID: 3, Cause: observe.CauseRun, State: observe.UpdateFailed, Error: "source raw: bad file"},
	{UpdateID: 4, Cause: observe.CauseFullRefresh, State: observe.UpdateCompleted, FullRefresh: true, Rows: 5, BytesWritten: 1500},
}

// TestOldEventLogReplays: a log written before run_started carried a
// reason and a full-refresh flag, and in part before it carried a cause,
// must still build its updates. An update whose run_started names no
// cause is one an engine ran with no scheduler: cause "run".
func TestOldEventLogReplays(t *testing.T) {
	checkpoints := t.TempDir()
	writeOldLog(t, checkpoints)
	recorder := observe.NewRecorder(observe.WithLogger(quietLog()))
	source := observe.NewLogSource(recorder, checkpoints)
	if err := source.Add(t.Context(), shop); err != nil {
		t.Fatal(err)
	}
	if err := source.Sync(t.Context()); err != nil {
		t.Fatalf("an old event log no longer reads: %v", err)
	}
	if got := summarize(recorder.History(shop)); !slices.Equal(got, oldHistory) {
		t.Errorf("history of the old log:\n got %+v\nwant %+v", got, oldHistory)
	}
	if _, isOpen := recorder.Current(shop); isOpen {
		t.Error("an update of the old log is still open")
	}
	if source.Dropped() != 0 {
		t.Errorf("Dropped = %d, want 0: every old line is valid JSON", source.Dropped())
	}
}

// openPersisted starts a recorder that keeps its history under
// checkpoints, loads what is stored there and reads the shop event log on
// from where that history ends, as a restarted service does.
func openPersisted(t *testing.T, checkpoints string) (*observe.Recorder, *observe.LogSource) {
	t.Helper()
	recorder := observe.NewRecorder(observe.Persist(checkpoints), observe.WithLogger(quietLog()))
	if err := recorder.Load(t.Context(), shop); err != nil {
		t.Fatal(err)
	}
	source := observe.NewLogSource(recorder, checkpoints)
	if err := source.Add(t.Context(), shop); err != nil {
		t.Fatal(err)
	}
	if err := source.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	return recorder, source
}

// TestOldLakeHistoryIsNotRecordedTwice: a lake from before the event-log
// position was stored has its updates under updates/ and no
// position.json. Reading its log from the start would record each of
// those updates a second time, under a new id. The recorder must keep the
// stored history as it is, follow the log from its end, and from the next
// update on resume exactly.
func TestOldLakeHistoryIsNotRecordedTwice(t *testing.T) {
	checkpoints := t.TempDir()
	writeOldLog(t, checkpoints)
	// The stored history of the old log, as the service before this
	// change kept it: the updates and no position.
	openPersisted(t, checkpoints)
	position := filepath.Join(checkpoints, shop, "updates", "position.json")
	if err := os.Remove(position); err != nil {
		t.Fatalf("the history keeps no position to remove: %v", err)
	}
	stored, err := filepath.Glob(filepath.Join(checkpoints, shop, "updates", "*.json"))
	if err != nil || len(stored) != len(oldHistory) {
		t.Fatalf("stored updates = %v, %v; want %d", stored, err, len(oldHistory))
	}

	recorder, source := openPersisted(t, checkpoints)
	if got := summarize(recorder.History(shop)); !slices.Equal(got, oldHistory) {
		t.Fatalf("history of the old lake after a restart:\n got %+v\nwant %+v", got, oldHistory)
	}

	// The next update the log gets is the next update of the history.
	writeEventFile(t, checkpoints, "20261202T085959.000000000Z", 1, []string{
		`{"time":"2026-12-02T09:00:00Z","pipeline":"shop","type":"run_started","cause":"manual","reason":"run now","message":"update"}`,
		`{"time":"2026-12-02T09:00:00.020Z","pipeline":"shop","type":"epoch_planned","epoch":2}`,
		`{"time":"2026-12-02T09:00:00.030Z","pipeline":"shop","type":"epoch_started","epoch":2,"attempt":1}`,
		`{"time":"2026-12-02T09:00:00.050Z","pipeline":"shop","type":"epoch_committed","epoch":2,"duration_ms":20,` +
			`"tables":[{"name":"bronze","rows":1,"added":1,"removed":0,"version":4,"committed":true,"duration_ms":4,"bytes_written":300}]}`,
		`{"time":"2026-12-02T09:00:00.060Z","pipeline":"shop","type":"run_completed","duration_ms":60}`,
	})
	if err := source.Sync(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := append(slices.Clone(oldHistory),
		updateSummary{UpdateID: 5, Cause: observe.CauseManual, Reason: "run now", State: observe.UpdateCompleted, Rows: 1, BytesWritten: 300})
	if got := summarize(recorder.History(shop)); !slices.Equal(got, want) {
		t.Fatalf("history after the next update:\n got %+v\nwant %+v", got, want)
	}

	// That update stored a position: the next restart reads on from it.
	restarted, _ := openPersisted(t, checkpoints)
	if got := summarize(restarted.History(shop)); !slices.Equal(got, want) {
		t.Errorf("history after a second restart:\n got %+v\nwant %+v", got, want)
	}
}

package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3/s3test"
)

// historyLog is an event log under test: a bucket, a clock and the log that
// writes to one with the time of the other.
type historyLog struct {
	tb        testing.TB
	bucket    storage.Bucket
	clock     time.Time
	retention time.Duration
	files     int // eventHistory.files
	log       *eventLog
	written   []Event
}

func newHistoryLog(tb testing.TB, bucket storage.Bucket, retention time.Duration) *historyLog {
	tb.Helper()
	fixture := &historyLog{tb: tb, retention: retention, files: mergeFiles,
		clock: time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)}
	fixture.bucket = &clockBucket{Bucket: bucket, now: func() time.Time { return fixture.clock }, stored: map[string]time.Time{}}
	fixture.restart()
	return fixture
}

// clockBucket lists what was put with the time of the clock under test.
type clockBucket struct {
	storage.Bucket
	now    func() time.Time
	guard  sync.Mutex
	stored map[string]time.Time
}

func (clocked *clockBucket) Put(ctx context.Context, key string, body io.Reader) error {
	clocked.guard.Lock()
	clocked.stored[key] = clocked.now()
	clocked.guard.Unlock()
	return clocked.Bucket.Put(ctx, key, body)
}

func (clocked *clockBucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		for info, err := range clocked.Bucket.List(ctx, prefix) {
			clocked.guard.Lock()
			if moment, isKnown := clocked.stored[info.Key]; isKnown {
				info.ModTime = moment
			}
			clocked.guard.Unlock()
			if !yield(info, err) {
				return
			}
		}
	}
}

// restart writes on as a new process would.
func (fixture *historyLog) restart() {
	fixture.log = newEventLog(config{log: slog.New(slog.DiscardHandler), eventRetention: fixture.retention}, "shop",
		fixture.bucket, fixture.clock.Format(eventTimeLayout))
	fixture.log.history.files = fixture.files
	fixture.log.history.now = func() time.Time { return fixture.clock }
}

// flush writes events as one file, at the time of the clock.
func (fixture *historyLog) flush(events ...Event) {
	for _, event := range events {
		event.Time, event.Pipeline = fixture.clock, "shop"
		fixture.log.emit(event)
		fixture.written = append(fixture.written, event)
	}
	fixture.log.flush(context.Background())
}

// epoch writes what one committed epoch does.
func (fixture *historyLog) epoch(number uint64) {
	fixture.flush(Event{Type: EventEpochPlanned, Epoch: number}, Event{Type: EventEpochStarted, Epoch: number, Attempt: 1},
		Event{Type: EventEpochCommitted, Epoch: number, DurationMS: 5,
			Tables:  []TableEvent{{Name: "bronze", Rows: 10, Added: 10, Committed: true, Version: int64(number)}},
			Metrics: &EpochMetrics{InputRows: 10, EpochNS: 5_000_000}})
}

func (fixture *historyLog) reader() *EventReader {
	return &EventReader{bucket: fixture.bucket, pipeline: "shop", log: slog.New(slog.DiscardHandler)}
}

// read returns every event of the log, and checks that the positions only
// go forward.
func (fixture *historyLog) read() []Event {
	fixture.tb.Helper()
	return readOn(fixture.tb, fixture.reader())
}

func readOn(tb testing.TB, reader *EventReader) []Event {
	tb.Helper()
	var events []Event
	before := EventPosition{}
	err := reader.Read(context.Background(), func(event Event, at EventPosition) {
		if at.Key < before.Key || at.Key == before.Key && at.Line <= before.Line {
			tb.Fatalf("position %v came after %v", at, before)
		}
		before = at
		events = append(events, event)
	})
	if err != nil {
		tb.Fatal(err)
	}
	return events
}

// keys lists the objects of the log.
func (fixture *historyLog) keys() []string {
	fixture.tb.Helper()
	var keys []string
	for info, err := range fixture.bucket.List(context.Background(), eventsDir) {
		if err != nil {
			fixture.tb.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	return keys
}

// checkNothingLeftBehind checks that every object a segment replaced is gone
// or is due to go at the next step.
func (fixture *historyLog) checkNothingLeftBehind() {
	fixture.tb.Helper()
	due := map[string]bool{}
	for _, key := range fixture.log.history.obsolete {
		due[key] = true
	}
	listing, err := listEventLog(context.Background(), fixture.bucket, eventListing{})
	if err != nil {
		fixture.tb.Fatal(err)
	}
	for _, key := range slices.Concat(listing.index.Replaced, listing.unnamed, listing.older) {
		if !due[key] && slices.Contains(fixture.keys(), key) {
			fixture.tb.Fatalf("%s was left behind", key)
		}
	}
	merged := ""
	for _, object := range fixture.log.history.objects {
		if object.segment {
			merged = max(merged, object.last)
		}
	}
	for _, key := range fixture.keys() {
		if strings.HasSuffix(key, eventFileSuffix) && key <= merged && !due[key] {
			fixture.tb.Fatalf("%s was left behind", key)
		}
	}
}

func sameEvents(tb testing.TB, got, want []Event) {
	tb.Helper()
	if len(got) != len(want) {
		tb.Fatalf("the log holds %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if !reflect.DeepEqual(got[i], want[i]) {
			tb.Fatalf("event %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func memBucket(tb testing.TB) storage.Bucket {
	tb.Helper()
	bucket, err := storage.Open(context.Background(), memURL("history"))
	if err != nil {
		tb.Fatal(err)
	}
	return bucket
}

// TestEventLogOfTenThousandEpochsIsSmall: a run of ten thousand epochs used
// to leave ten thousand files. It leaves a bounded number at every moment,
// loses no event, and a reader that follows it, or stops anywhere and goes
// on from its position, gets every event once.
func TestEventLogOfTenThousandEpochsIsSmall(t *testing.T) {
	const epochs = 10_000
	fixture := newHistoryLog(t, memBucket(t), defaultEventRetention)
	follower := fixture.reader()
	var followed []Event
	most := 0
	fixture.flush(Event{Type: EventRunStarted, Cause: "manual"})
	for number := uint64(1); number <= epochs; number++ {
		fixture.clock = fixture.clock.Add(time.Second)
		fixture.epoch(number)
		if number%97 == 0 {
			most = max(most, len(fixture.keys()))
			followed = append(followed, readOn(t, follower)...)
		}
	}
	fixture.flush(Event{Type: EventRunCompleted})
	followed = append(followed, readOn(t, follower)...)

	// mergeFiles files wait, as many are merged and not deleted yet, and
	// the segments under segmentBytes grow like the digits of a counter.
	if limit := 2*mergeFiles + 16; most > limit {
		t.Errorf("the log held %d objects, want at most %d", most, limit)
	}
	all := fixture.read()
	sameEvents(t, all, fixture.written)
	sameEvents(t, followed, fixture.written)

	for _, stop := range []int{1, 2, 3, 1000, 15_001, len(all) - 1} {
		reader := fixture.reader()
		var position EventPosition
		taken := 0
		if err := fixture.reader().Read(t.Context(), func(_ Event, at EventPosition) {
			if taken++; taken == stop {
				position = at
			}
		}); err != nil {
			t.Fatal(err)
		}
		reader.Seek(position)
		sameEvents(t, readOn(t, reader), fixture.written[stop:])
	}
	end := fixture.reader()
	if err := end.SeekToEnd(t.Context()); err != nil {
		t.Fatal(err)
	}
	if rest := readOn(t, end); len(rest) != 0 {
		t.Errorf("%d events after the end of the log", len(rest))
	}
}

// TestEventLogMergesABacklog: a log that an older version left as one file
// per epoch is merged a step at a time, and keeps what a crash tore.
func TestEventLogMergesABacklog(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), 0)
	for number := range 1000 {
		text := fmt.Sprintf(`{"time":"2026-03-01T00:00:00Z","pipeline":"shop","type":"epoch_committed","epoch":%d}`+"\n", number+1)
		if number == 500 {
			text += `{"time":"2026-03-01T00:0`
		}
		key := fmt.Sprintf("%s20260301T000000.000000000Z-%08d.jsonl", eventsDir, number+1)
		if err := fixture.bucket.Put(t.Context(), key, strings.NewReader(text)); err != nil {
			t.Fatal(err)
		}
	}
	for number := range 40 {
		fixture.epoch(uint64(1001 + number))
	}
	if kept := len(fixture.keys()); kept > 2*mergeFiles+16 {
		t.Errorf("%d objects after the backlog, want at most %d", kept, 2*mergeFiles+16)
	}
	reader := fixture.reader()
	events := readOn(t, reader)
	if len(events) != 1000+3*40 {
		t.Errorf("%d events, want %d", len(events), 1000+3*40)
	}
	if reader.Dropped() != 1 {
		t.Errorf("%d unreadable lines, want the torn one", reader.Dropped())
	}
}

// crashingBucket fails every write and delete from step number left on, as
// a process that died there would leave them undone.
type crashingBucket struct {
	storage.Bucket
	left int
}

func (crashing *crashingBucket) step() error {
	if crashing.left == 0 {
		return errCrash
	}
	crashing.left--
	return nil
}

func (crashing *crashingBucket) Put(ctx context.Context, key string, body io.Reader) error {
	if err := crashing.step(); err != nil {
		return err
	}
	return crashing.Bucket.Put(ctx, key, body)
}

func (crashing *crashingBucket) PutIfAbsent(ctx context.Context, key string, body io.Reader) error {
	if err := crashing.step(); err != nil {
		return err
	}
	return crashing.Bucket.PutIfAbsent(ctx, key, body)
}

func (crashing *crashingBucket) Delete(ctx context.Context, key string) error {
	if err := crashing.step(); err != nil {
		return err
	}
	return crashing.Bucket.Delete(ctx, key)
}

// TestEventLogCrashDuringMerge stops the engine at every write and delete of
// a run that merges, and starts it again. No event is lost or read twice,
// before the restart or after it, and nothing is left behind.
func TestEventLogCrashDuringMerge(t *testing.T) {
	const epochs, files = 30, 4
	for step := 1; ; step++ {
		crashing := &crashingBucket{Bucket: memBucket(t), left: step}
		fixture := newHistoryLog(t, crashing, defaultEventRetention)
		fixture.files = files
		fixture.restart()
		fixture.flush(Event{Type: EventRunStarted})
		number := uint64(1)
		for ; number <= epochs && crashing.left > 0; number++ {
			fixture.epoch(number)
		}
		crashed := crashing.left == 0
		// What was written before the crash is there. The epoch it hit may
		// be too.
		stored := fixture.read()
		if len(stored) < len(fixture.written)-3 {
			t.Fatalf("step %d: %d events after the crash, want %d", step, len(stored), len(fixture.written))
		}
		sameEvents(t, stored, fixture.written[:len(stored)])

		crashing.left = -1
		fixture.written = stored
		fixture.clock = fixture.clock.Add(time.Minute)
		fixture.restart()
		fixture.epoch(number)
		fixture.checkNothingLeftBehind()
		for range 2 * files {
			number++
			fixture.epoch(number)
		}
		sameEvents(t, fixture.read(), fixture.written)
		if kept := len(fixture.keys()); kept > 2*files+8 {
			t.Fatalf("step %d: %d objects", step, kept)
		}
		if !crashed {
			return
		}
	}
}

// TestEventLogExpires: updates past the retention go, and everything inside
// it stays.
func TestEventLogExpires(t *testing.T) {
	const day = 24 * time.Hour
	fixture := newHistoryLog(t, memBucket(t), 10*day)
	number := uint64(0)
	var started []int // where each update begins in written
	for range 40 {
		started = append(started, len(fixture.written))
		fixture.flush(Event{Type: EventRunStarted, Cause: "schedule"})
		for range 5 {
			number++
			fixture.epoch(number)
		}
		fixture.flush(Event{Type: EventRunCompleted})
		fixture.clock = fixture.clock.Add(day)
	}
	events := fixture.read()
	from := len(fixture.written) - len(events)
	first := slices.Index(started, from)
	if first < 0 {
		t.Fatalf("the log begins at event %d, which starts no update", from)
	}
	sameEvents(t, events, fixture.written[from:])
	// The last flush was at the time of the last update, and eleven updates
	// were not older than ten days then. Objects go when their newest event
	// is due, which is up to a part of the retention later.
	if kept := 40 - first; kept < 11 || kept > 13 {
		t.Errorf("%d updates kept, want 11 to 13", kept)
	}

	// With no retention nothing goes.
	forever := newHistoryLog(t, memBucket(t), 0)
	for range 100 {
		forever.flush(Event{Type: EventRunStarted}, Event{Type: EventRunCompleted})
		forever.clock = forever.clock.Add(100 * day)
	}
	sameEvents(t, forever.read(), forever.written)
}

// historyBackends is the storage the log must be kept small on: memory, a
// local disk and an object store.
func historyBackends(t *testing.T) map[string]func(t *testing.T) storage.Bucket {
	return map[string]func(t *testing.T) storage.Bucket{
		"mem": func(t *testing.T) storage.Bucket { return memBucket(t) },
		"local": func(t *testing.T) storage.Bucket {
			bucket, err := storage.Open(t.Context(), t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return bucket
		},
		// Small pages, so that a listing of the log takes several requests.
		"s3": func(t *testing.T) storage.Bucket {
			return s3test.NewServer(t, s3test.WithPageSize(7)).Bucket(t, "lake")
		},
	}
}

// TestNewestUpdateStaysWhole: the newest update that ended stays with all of
// its events, whatever its age, size and end, through restarts and beside an
// update that has not ended. It goes once a later one has ended. With
// retention 0 nothing goes.
func TestNewestUpdateStaysWhole(t *testing.T) {
	for name, open := range historyBackends(t) {
		for _, ending := range []EventType{EventRunCompleted, EventRunFailed, EventRunStopped} {
			for _, retention := range []time.Duration{0, time.Hour} {
				t.Run(fmt.Sprintf("%s/%s/%s", name, ending, retention), func(t *testing.T) {
					fixture := newHistoryLog(t, open(t), retention)
					fixture.files = 8
					fixture.restart()
					fixture.flush(Event{Type: EventRunStarted, Reason: "older"})
					fixture.flush(Event{Type: EventRunCompleted})
					newest := len(fixture.written)
					fixture.flush(Event{Type: EventRunStarted, Reason: "newest"})
					for number := uint64(1); number <= 60; number++ {
						fixture.epoch(number)
						fixture.clock = fixture.clock.Add(time.Minute)
					}
					fixture.flush(Event{Type: ending, Error: "why"})
					kept := func(from int) {
						t.Helper()
						if retention == 0 {
							from = 0
						}
						sameEvents(t, fixture.read(), fixture.written[from:])
					}

					// A year later the next update begins, and then runs.
					fixture.clock = fixture.clock.Add(365 * 24 * time.Hour)
					fixture.restart()
					unfinished := len(fixture.written)
					fixture.flush(Event{Type: EventRunStarted, Reason: "unfinished"})
					kept(newest)
					for number := uint64(61); number <= 100; number++ {
						fixture.epoch(number)
						fixture.clock = fixture.clock.Add(time.Hour)
					}
					kept(newest)

					// It ends, and so it is the newest.
					fixture.flush(Event{Type: EventRunCompleted})
					for number := range uint64(20) { // each flush does one step
						fixture.flush(Event{Type: EventWaiting, Epoch: number})
					}
					kept(unfinished)
				})
			}
		}
	}
}

// TestActiveUpdateStaysWhole: an update that runs for far longer than the
// retention keeps every event, through crashes and restarts, until it has
// ended and a later one has too. Its size is what it wrote, and it stays in
// few objects.
func TestActiveUpdateStaysWhole(t *testing.T) {
	const day = 24 * time.Hour
	fixture := newHistoryLog(t, memBucket(t), time.Hour)
	fixture.flush(Event{Type: EventRunStarted, Reason: "before"})
	fixture.flush(Event{Type: EventRunCompleted})
	active := len(fixture.written)
	fixture.flush(Event{Type: EventRunStarted, Cause: "manual", Reason: "the long one"})
	for number := uint64(1); number <= 3000; number++ {
		fixture.clock = fixture.clock.Add(5 * time.Second)
		fixture.epoch(number)
		if number%1000 == 0 {
			// The process dies, and its update goes on in the next one.
			fixture.clock = fixture.clock.Add(2 * time.Hour)
			fixture.restart()
			fixture.flush(Event{Type: EventRunStarted, Reason: fmt.Sprint("after epoch ", number)})
			sameEvents(t, fixture.read(), fixture.written)
		}
	}
	// Two objects for each part of the retention, and the files that wait.
	if kept := len(fixture.keys()); kept > 2*8*5+2*mergeFiles {
		t.Errorf("%d objects for a run of 3000 epochs", kept)
	}
	// Nothing that happens to an update that goes on writes it again.
	before := fixture.keys()[0]
	fixture.flush(Event{Type: EventWaiting})
	if after := fixture.keys()[0]; after != before {
		t.Errorf("the log was rewritten from %s to %s with nothing to delete", before, after)
	}

	// It ends. The update before it goes, and this one is the newest.
	fixture.flush(Event{Type: EventRunCompleted})
	ended := len(fixture.written)
	sameEvents(t, fixture.read(), fixture.written[active:])
	fixture.clock = fixture.clock.Add(30 * day)
	fixture.restart()
	fixture.flush(Event{Type: EventRunStarted, Reason: "later"})
	fixture.epoch(3001)
	sameEvents(t, fixture.read(), fixture.written[active:])

	// A later one ends. The long one takes several steps to delete, and
	// after each a reader finds all of it or nothing.
	fixture.files = 8
	fixture.log.history.files = 8
	fixture.flush(Event{Type: EventRunFailed, Error: "no"})
	steps, held := 0, len(fixture.keys())
	for ; steps < 100; steps++ {
		sameEvents(t, fixture.read(), fixture.written[ended:])
		fixture.flush(Event{Type: EventWaiting})
		if now := len(fixture.keys()); now >= held && steps > 20 {
			break
		} else {
			held = now
		}
	}
	if kept := len(fixture.keys()); kept > 3*8 {
		t.Errorf("%d objects after the long update went", kept)
	}
	if size := len(fixture.written[active:ended]); size < 9000 {
		t.Fatalf("the long update has %d events: the test shows nothing", size)
	}
}

// TestEventLogCrashDuringExpiry stops the engine at every write and delete
// while updates expire. The updates that must stay are there after each.
func TestEventLogCrashDuringExpiry(t *testing.T) {
	const updates = 30
	for step := 1; ; step++ {
		crashing := &crashingBucket{Bucket: memBucket(t), left: step}
		fixture := newHistoryLog(t, crashing, 10*time.Hour)
		fixture.files = 4
		fixture.restart()
		for range updates {
			if crashing.left == 0 {
				break
			}
			fixture.flush(Event{Type: EventRunStarted}, Event{Type: EventEpochCommitted, Epoch: 1}, Event{Type: EventRunCompleted})
			fixture.clock = fixture.clock.Add(time.Hour)
		}
		crashed := crashing.left == 0
		crashing.left = -1
		for _, restarted := range []bool{false, true} {
			if restarted {
				fixture.restart()
				fixture.flush(Event{Type: EventRunStarted}, Event{Type: EventRunCompleted})
			}
			stored := fixture.read()
			lost := len(fixture.written) - len(stored)
			if !restarted && crashed && len(stored) > 0 && stored[len(stored)-1].Time != fixture.written[len(fixture.written)-1].Time {
				lost -= 3 // the write of the last update is what failed
				fixture.written = fixture.written[:len(fixture.written)-3]
			}
			if len(stored) == 0 && len(fixture.written) == 0 {
				continue
			}
			sameEvents(t, stored, fixture.written[lost:])
			due := fixture.clock.Add(-fixture.retention - 2*time.Hour)
			if lost > 0 && !fixture.written[lost-1].Time.Before(due.Add(2*time.Hour)) {
				t.Fatalf("step %d: an event of %v is gone at %v", step, fixture.written[lost-1].Time, fixture.clock)
			}
		}
		fixture.checkNothingLeftBehind()
		if !crashed {
			return
		}
	}
}

// TestExpiryKeepsWhatABudgetNeeds compares the state of random budgets
// worked out from the whole log with the state worked out from what expiry
// left of it, at the time of the expiry and after more epochs.
func TestExpiryKeepsWhatABudgetNeeds(t *testing.T) {
	random := rand.New(rand.NewPCG(7, 11))
	held, expired := 0, 0
	for round := range 6 {
		limits := []budget.Limit{}
		for _, dimension := range []budget.Dimension{budget.CPU, budget.Memory, budget.Storage, budget.RowsPerEpoch} {
			limit := budget.Limit{Dimension: dimension, Window: budget.Windows[random.IntN(len(budget.Windows))],
				Value: float64(20 + random.IntN(400)), WarnRatio: 0.8,
				Action: []budget.Action{budget.Warn, budget.Throttle, budget.Pause, budget.Fail}[random.IntN(4)]}
			limit.AutoResume = limit.Action == budget.Pause && limit.Window != budget.Epoch && random.IntN(2) == 0
			limits = append(limits, limit)
		}
		declared := budget.Budget{Limits: limits}
		retention := time.Duration(1+random.IntN(48)) * time.Hour
		fixture := newHistoryLog(t, memBucket(t), retention)
		live := budget.NewTracker(declared)
		check := func(number uint64) {
			t.Helper()
			if number%10 != 0 {
				return
			}

			whole := budget.NewTracker(declared)
			for _, event := range fixture.written {
				replayBudget(whole, event)
			}
			left := budget.NewTracker(declared)
			reader := fixture.reader()
			reader.budgets = true
			if err := reader.Read(t.Context(), func(event Event, _ EventPosition) { replayBudget(left, event) }); err != nil {
				t.Fatal(err)
			}
			whole.Reconcile()
			left.Reconcile()
			_, pausedBefore := whole.Paused()
			_, failedBefore := whole.Failed()
			if pausedBefore || failedBefore {
				held++
			}
			got, want := left.Status(fixture.clock), whole.Status(fixture.clock)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("round %d, epoch %d, retention %s: budget state\n got %+v\nwant %+v", round, number, retention, got, want)
			}
			gotBreach, gotHeld := left.Check(fixture.clock)
			wantBreach, wantHeld := whole.Check(fixture.clock)
			if gotHeld != wantHeld || gotBreach != wantBreach {
				t.Fatalf("round %d, epoch %d: hold %v %+v, want %v %+v", round, number, gotHeld, gotBreach, wantHeld, wantBreach)
			}
		}
		running := false
		for number := uint64(1); number <= 300; number++ {
			fixture.clock = fixture.clock.Add(time.Duration(random.IntN(16)) * time.Hour / 2)
			events := []Event{}
			if !running {
				events, running = append(events, Event{Type: EventRunStarted}), true
			}
			if breach, isHeld := live.Check(fixture.clock); isHeld {
				// Most holds last: a paused pipeline runs nothing.
				if random.IntN(40) > 0 {
					fixture.flush(append(events, Event{Type: EventRunCompleted})...)
					running = false
					check(number)
					continue
				}
				live.MarkResumed(fixture.clock)
				events = append(events, Event{Type: EventBudgetResumed, Budget: &BudgetEvent{Limit: breach.Limit}})
			}
			usage := budget.Usage{}
			for _, limit := range limits {
				usage[limit.Dimension] = float64(random.IntN(40))
			}
			events = append(events, Event{Type: EventEpochCommitted, Epoch: number},
				Event{Type: EventBudgetUsage, Epoch: number, Budget: &BudgetEvent{Usage: usage}})
			for _, breach := range live.Record(budget.Record{Epoch: number, Moment: fixture.clock, Usage: usage}) {
				switch breach.Action {
				case budget.Pause:
					live.MarkPaused(breach.Limit, fixture.clock)
				case budget.Fail:
					live.MarkFailed(breach.Limit, fixture.clock)
				}
				events = append(events, Event{Type: budgetEventType(breach.Action), Epoch: number, Budget: breachEvent(breach)})
			}
			if number%10 == 0 {
				events, running = append(events, Event{Type: EventRunCompleted}), false
			}
			fixture.flush(events...)
			check(number)
		}
		// Only a reader of budgets sees what is kept for them alone.
		events := fixture.read()
		if events[0].Type != EventRunStarted {
			t.Fatalf("the log begins with a %s event", events[0].Type)
		}
		expired += len(fixture.written) - len(events)
	}
	if held == 0 || expired == 0 {
		t.Fatalf("%d held states and %d expired events: the test shows nothing", held, expired)
	}
}

// TestExpiryKeepsAHold: a pause that nobody lifted is in force months later,
// because the usage that caused it is kept with it, and the epoch window is
// still the last epoch alone.
func TestExpiryKeepsAHold(t *testing.T) {
	for _, window := range []budget.Window{budget.Month, budget.Epoch} {
		t.Run(string(window), func(t *testing.T) {
			limit := budget.Limit{Dimension: budget.CPU, Window: window, Value: 50, WarnRatio: 0.8, Action: budget.Pause}
			fixture := newHistoryLog(t, memBucket(t), time.Hour)
			usage := func(seconds float64) Event {
				return Event{Type: EventBudgetUsage, Epoch: uint64(seconds), Budget: &BudgetEvent{Usage: budget.Usage{budget.CPU: seconds}}}
			}
			fixture.flush(Event{Type: EventRunStarted}, usage(20), usage(20), usage(60),
				Event{Type: EventBudgetPaused, Budget: &BudgetEvent{Limit: limit}}, Event{Type: EventRunCompleted})
			// Updates that the pause ends at once push it out of the
			// newest update.
			for range 5 {
				fixture.clock = fixture.clock.Add(60 * 24 * time.Hour)
				fixture.restart()
				fixture.flush(Event{Type: EventRunStarted}, Event{Type: EventRunCompleted})
			}
			tracker := budget.NewTracker(budget.Budget{Limits: []budget.Limit{limit}})
			reader := fixture.reader()
			reader.budgets = true
			if err := reader.Read(t.Context(), func(event Event, _ EventPosition) { replayBudget(tracker, event) }); err != nil {
				t.Fatal(err)
			}
			tracker.Reconcile()
			if _, paused := tracker.Paused(); !paused {
				t.Error("the pause is gone")
			}
			want := map[budget.Window]float64{budget.Month: 100, budget.Epoch: 60}[window]
			if got := tracker.Total(budget.CPU); got != want {
				t.Errorf("usage = %v, want %v", got, want)
			}
			if events := fixture.read(); len(events) != 2 {
				t.Errorf("%d events for a reader of updates, want the last update", len(events))
			}
		})
	}
}

// TestBudgetUsageKeptForItsWindowIsSmall: a month of usage outlives a short
// retention as two records an hour, not one an epoch.
func TestBudgetUsageKeptForItsWindowIsSmall(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), time.Hour)
	fixture.clock = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for number := uint64(1); number <= 10_000; number++ {
		fixture.clock = fixture.clock.Add(10 * time.Second)
		events := []Event{{Type: EventBudgetUsage, Epoch: number, Budget: &BudgetEvent{Usage: budget.Usage{budget.CPU: 1}}}}
		if number%100 == 1 {
			events = append([]Event{{Type: EventRunCompleted}, {Type: EventRunStarted}}, events...)
		}
		fixture.flush(events...)
	}
	reader := fixture.reader()
	reader.budgets = true
	total, count := 0.0, 0
	if err := reader.Read(t.Context(), func(event Event, _ EventPosition) {
		if event.Type == EventBudgetUsage {
			total += event.Budget.Usage[budget.CPU]
			count++
		}
	}); err != nil {
		t.Fatal(err)
	}
	if total != 10_000 {
		t.Errorf("the log adds up to %v, want 10000", total)
	}
	// 28 hours, the last of them in full.
	if count > 1000 {
		t.Errorf("%d usage records for 10000 epochs", count)
	}
}

// TestLateEventsAreKept: an engine that lost its checkpoints writes its last
// events after the next one has merged the files around them. They are read
// in their place, a budget counts them, no restart takes them for a
// leftover, and they go when the events around them do.
func TestLateEventsAreKept(t *testing.T) {
	for name, open := range historyBackends(t) {
		for _, retention := range []time.Duration{0, 100 * time.Hour} {
			t.Run(fmt.Sprintf("%s/%s", name, retention), func(t *testing.T) {
				limit := budget.Limit{Dimension: budget.CPU, Window: budget.Month, Value: 50, WarnRatio: 0.8, Action: budget.Pause}
				usage := func(seconds float64) Event {
					return Event{Type: EventBudgetUsage, Budget: &BudgetEvent{Usage: budget.Usage{budget.CPU: seconds}}}
				}
				fixture := newHistoryLog(t, open(t), retention)
				fixture.files = 4
				fixture.restart()
				fixture.flush(Event{Type: EventRunStarted, Reason: "first"}, usage(20))
				fixture.epoch(1)
				lost := fixture.log

				fixture.clock = fixture.clock.Add(time.Minute)
				before := len(fixture.written)
				fixture.restart()
				fixture.flush(Event{Type: EventRunStarted, Reason: "second"})
				for number := uint64(2); number < 12; number++ {
					fixture.epoch(number)
				}
				fixture.flush(Event{Type: EventRunCompleted})
				if slices.Contains(fixture.keys(), fmt.Sprintf("%s%s-%08d.jsonl", eventsDir, lost.run, 2)) {
					t.Fatal("the files of the first engine were not merged")
				}

				late := []Event{usage(40), {Type: EventBudgetPaused, Budget: &BudgetEvent{Limit: limit}}, {Type: EventRunFailed, Error: "lost"}}
				for index := range late {
					late[index].Time, late[index].Pipeline = fixture.clock, "shop"
				}
				for _, batch := range [][]Event{late[:1], late[1:]} {
					for _, event := range batch {
						lost.emit(event)
					}
					lost.history = nil // it knows that it lost them
					lost.flush(t.Context())
				}
				fixture.written = slices.Insert(fixture.written, before, late...)

				check := func(from int) {
					t.Helper()
					sameEvents(t, fixture.read(), fixture.written[from:])
					tracker := budget.NewTracker(budget.Budget{Limits: []budget.Limit{limit}})
					reader := fixture.reader()
					reader.budgets = true
					if err := reader.Read(t.Context(), func(event Event, _ EventPosition) { replayBudget(tracker, event) }); err != nil {
						t.Fatal(err)
					}
					tracker.Reconcile()
					if used := tracker.Total(budget.CPU); used != 60 {
						t.Errorf("the budget counts %v, want 60", used)
					}
					if _, paused := tracker.Paused(); !paused {
						t.Error("the pause is gone")
					}
				}
				check(0)
				for number := range uint64(3) {
					fixture.clock = fixture.clock.Add(time.Minute)
					fixture.restart()
					check(0)
					fixture.flush(Event{Type: EventWaiting, Epoch: number})
					check(0)
				}
				for number := range uint64(40) {
					fixture.epoch(12 + number)
				}
				check(0)
				fixture.flush(Event{Type: EventRunCompleted})

				// All of it expires, but for what the budget needs.
				newest := len(fixture.written)
				fixture.clock = fixture.clock.Add(200 * time.Hour)
				fixture.restart()
				fixture.flush(Event{Type: EventRunStarted}, Event{Type: EventRunCompleted})
				for range 30 {
					fixture.flush(Event{Type: EventWaiting})
				}
				if retention == 0 {
					newest = 0
				}
				check(newest)
				for _, key := range fixture.keys() {
					if strings.HasPrefix(key, eventsDir+lost.run) && strings.HasSuffix(key, eventFileSuffix) {
						t.Errorf("%s is still there", key)
					}
				}
			})
		}
	}
}

// TestHousekeepingListsAgainAfterAFailure: a step that failed may have
// changed the log all the same, and another engine may have deleted what
// this one knew. The log is kept small again soon after, with nothing lost
// and no usage counted twice.
func TestHousekeepingListsAgainAfterAFailure(t *testing.T) {
	for _, failure := range []string{"write reported as failed", "object gone"} {
		t.Run(failure, func(t *testing.T) {
			server := s3test.NewServer(t)
			fixture := newHistoryLog(t, server.Bucket(t, "lake"), 10*time.Hour)
			fixture.files = 4
			fixture.restart()
			usages := 0
			update := func() {
				usages++
				fixture.flush(Event{Type: EventRunStarted},
					Event{Type: EventBudgetUsage, Budget: &BudgetEvent{Usage: budget.Usage{budget.CPU: 1}}}, Event{Type: EventRunCompleted})
				fixture.clock = fixture.clock.Add(time.Hour)
			}
			for range 12 { // the next flush has the first updates to delete
				update()
			}
			objects := fixture.log.history.objects
			if failure == "object gone" {
				if err := scanEventObject(t.Context(), fixture.bucket, objects[0], func(line eventLine) error {
					if bytes.Contains(line.text, []byte(`"budget_usage"`)) {
						usages--
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if err := fixture.bucket.Delete(t.Context(), objects[0].key); err != nil {
					t.Fatal(err)
				}
			} else {
				// The response is lost, and every try after it fails.
				key := eventIndexKey(fixture.log.history.number + 1)
				server.InjectFault(s3test.Fault{Method: "PUT", Key: key, Status: 500, AfterApply: true})
				server.InjectFault(s3test.Fault{Method: "PUT", Key: key, Status: 503, Times: 20})
			}
			for range 20 {
				update()
			}
			if fixture.log.history.wait > 0 || fixture.log.history.unsure {
				t.Error("housekeeping is still failing")
			}
			if kept := len(fixture.keys()); kept > 16 {
				t.Errorf("%d objects", kept)
			}
			events := fixture.read()
			if updates := len(events) / 3; updates < 10 || updates > 14 {
				t.Errorf("%d updates kept, want 10 to 14", updates)
			}
			sameEvents(t, events, fixture.written[len(fixture.written)-len(events):])
			reader, total := fixture.reader(), 0.0
			reader.budgets = true
			if err := reader.Read(t.Context(), func(event Event, _ EventPosition) {
				if event.Type == EventBudgetUsage {
					total += event.Budget.Usage[budget.CPU]
				}
			}); err != nil {
				t.Fatal(err)
			}
			if total != float64(usages) {
				t.Errorf("the log counts %v usages, want %d", total, usages)
			}
		})
	}
}

// TestFileWrittenTwice: the object store carries out a write of an event file
// twice, the second time after the file was merged and deleted. Its events
// are read once, and its usage counts once, whatever happens to them next.
func TestFileWrittenTwice(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), 100*time.Hour)
	fixture.files = 4
	fixture.restart()
	usage := Event{Type: EventBudgetUsage, Budget: &BudgetEvent{Usage: budget.Usage{budget.CPU: 1}}}
	fixture.flush(Event{Type: EventRunStarted}, usage)
	fixture.flush(Event{Type: EventWaiting}, usage)
	second := fixture.keys()[1]
	object, err := fixture.bucket.Open(t.Context(), second)
	if err != nil {
		t.Fatal(err)
	}
	defer object.Close()
	content, err := io.ReadAll(object)
	if err != nil {
		t.Fatal(err)
	}
	for range 6 {
		fixture.flush(Event{Type: EventWaiting}, usage)
	}
	if slices.Contains(fixture.keys(), second) {
		t.Fatal("the file was not merged")
	}
	if err := fixture.bucket.Put(t.Context(), second, bytes.NewReader(content)); err != nil {
		t.Fatal(err)
	}
	check := func(from int) {
		t.Helper()
		sameEvents(t, fixture.read(), fixture.written[from:])
		reader, total := fixture.reader(), 0.0
		reader.budgets = true
		if err := reader.Read(t.Context(), func(event Event, _ EventPosition) {
			if event.Type == EventBudgetUsage {
				total += event.Budget.Usage[budget.CPU]
			}
		}); err != nil {
			t.Fatal(err)
		}
		if total != 8 {
			t.Errorf("the log counts %v usages, want 8", total)
		}
	}
	check(0)
	fixture.clock = fixture.clock.Add(time.Minute)
	fixture.restart()
	for range 10 {
		fixture.flush(Event{Type: EventWaiting})
		check(0)
	}
	fixture.flush(Event{Type: EventRunCompleted})
	newest := len(fixture.written)
	fixture.clock = fixture.clock.Add(200 * time.Hour)
	fixture.restart()
	fixture.flush(Event{Type: EventRunStarted}, Event{Type: EventRunCompleted})
	for range 10 {
		fixture.flush(Event{Type: EventWaiting})
	}
	check(newest)
}

// stallingBucket calls stall before one write of a segment or delete of an
// event object, as if that request took long.
type stallingBucket struct {
	storage.Bucket
	left  int // the requests before it
	stall func(request string)
	// indexesOnly counts no request but the writes of an index.
	indexesOnly bool
}

func (stalling *stallingBucket) count(request string) {
	if stalling.indexesOnly && request != "index" {
		return
	}
	if stalling.left--; stalling.left == -1 {
		stalling.stall(request)
	}
}

func (stalling *stallingBucket) Put(ctx context.Context, key string, body io.Reader) error {
	if strings.HasSuffix(key, eventSegmentSuffix) {
		stalling.count("write")
	}
	return stalling.Bucket.Put(ctx, key, body)
}

func (stalling *stallingBucket) PutIfAbsent(ctx context.Context, key string, body io.Reader) error {
	stalling.count("index")
	return stalling.Bucket.PutIfAbsent(ctx, key, body)
}

func (stalling *stallingBucket) Delete(ctx context.Context, key string) error {
	stalling.count("delete")
	return stalling.Bucket.Delete(ctx, key)
}

// TestHoldLostDuringHousekeeping holds up each write and each delete of an
// engine's housekeeping in turn. Meanwhile the hold is lost, because another
// engine took it or because it was not renewed, and the next engine keeps the
// log small by itself. The engine that lost it finishes the request that was
// under way and makes no other, and writes its last events. Every update
// that must stay is whole then, and every usage counts once.
func TestHoldLostDuringHousekeeping(t *testing.T) {
	// Where the hold is taken, the renewals notice it, which takes a while:
	// that way holds up only some of the requests.
	for way, every := range map[string]int{"taken": 8, "not renewed": 3} {
		t.Run(way, func(t *testing.T) {
			stalls := map[string]int{}
			for step := 0; testHoldLost(t, way, step, stalls); step += every {
			}
			if stalls["write"] < 2 || stalls["index"] < 2 || stalls["delete"] < 5 {
				t.Errorf("held up %v: the test shows too little", stalls)
			}
		})
	}
}

// testHoldLost holds up request number step, and returns false if there are
// not that many.
func testHoldLost(t *testing.T, way string, step int, stalls map[string]int) bool {
	root := memBucket(t)
	ttl := time.Hour
	if way == "taken" {
		ttl = 600 * time.Millisecond // renewed three times as often
	}
	first, err := acquireLease(t.Context(), root, "history", ttl, "first")
	if err != nil {
		t.Fatal(err)
	}
	stalling := &stallingBucket{Bucket: root, left: step}
	fixture := newHistoryLog(t, stalling, 10*time.Hour)
	fixture.files = 4
	fixture.restart()
	lost := fixture.log
	lost.history.held = first.held
	if way == "taken" {
		first.keep(func(error) {})
		defer first.release(context.WithoutCancel(t.Context()))
	}

	usages := 0
	usage := func() Event {
		usages++
		return Event{Type: EventBudgetUsage, Epoch: uint64(usages), Budget: &BudgetEvent{Usage: budget.Usage{budget.CPU: 1}}}
	}
	update := func(log *eventLog) []Event {
		events := []Event{{Type: EventRunStarted}, usage(), {Type: EventRunCompleted}}
		for index := range events {
			events[index].Time, events[index].Pipeline = fixture.clock, "shop"
		}
		for _, event := range events {
			log.emit(event)
		}
		log.flush(t.Context())
		return events
	}
	var after []Event // what the next engine wrote
	var next *eventLog
	stalled := false
	stalling.stall = func(request string) {
		stalled = true
		stalls[request]++
		if way == "taken" {
			takeOverLease(t, root)
			for deadline := time.Now().Add(10 * time.Second); first.lostErr() == nil; time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the loss went unnoticed")
				}
			}
		} else {
			first.lostMu.Lock()
			first.confirmed = first.confirmed.Add(-ttl)
			first.lostMu.Unlock()
			takeOverLease(t, root)
		}
		if first.held() {
			t.Fatal("the hold is still good")
		}
		next = newEventLog(config{log: slog.New(slog.DiscardHandler), eventRetention: fixture.retention}, "shop",
			&clockBucket{Bucket: root, now: func() time.Time { return fixture.clock }, stored: map[string]time.Time{}},
			fixture.clock.Add(time.Second).Format(eventTimeLayout))
		next.history.files, next.history.now = fixture.files, lost.history.now
		for range 6 {
			fixture.clock = fixture.clock.Add(time.Hour)
			after = append(after, update(next)...)
		}
	}
	var before []Event // what the engine that lost the hold wrote
	for range 30 {
		fixture.clock = fixture.clock.Add(time.Hour)
		before = append(before, update(lost)...)
		if stalled {
			break
		}
	}
	if !stalled {
		return false
	}
	requests := stalling.left
	before = append(before, update(lost)...) // its last events
	if stalling.left != requests || requests != -1 {
		t.Fatalf("step %d: the engine that lost the hold made %d more requests", step, -1-stalling.left)
	}

	written := append(before, after...)
	check := func(when string) {
		t.Helper()
		events := fixture.read()
		if len(events)%3 != 0 || len(events) < 3*10 {
			t.Fatalf("step %d, %s: %d events", step, when, len(events))
		}
		sameEvents(t, events, written[len(written)-len(events):])
		reader, total := fixture.reader(), 0.0
		reader.budgets = true
		if err := reader.Read(t.Context(), func(event Event, _ EventPosition) {
			if event.Type == EventBudgetUsage {
				total += event.Budget.Usage[budget.CPU]
			}
		}); err != nil {
			t.Fatal(err)
		}
		if total != float64(usages) {
			t.Fatalf("step %d, %s: the log counts %v usages, want %d", step, when, total, usages)
		}
	}
	check("after the last events")
	for range 12 {
		fixture.clock = fixture.clock.Add(30 * time.Minute)
		written = append(written, update(next)...)
		check("as the next engine goes on")
	}
	fixture.log = next
	fixture.restart()
	for range 12 {
		fixture.clock = fixture.clock.Add(30 * time.Minute)
		written = append(written, update(fixture.log)...)
		check("after a restart")
	}
	// Ten hours hold 21 updates. Two or three share a part of the retention.
	if kept := len(fixture.keys()); kept > 28 {
		t.Errorf("step %d: %d objects", step, kept)
	}
	return true
}

// heldUpEvents counts what an engine does to its event log, and calls stall
// before its event file number left+1.
type heldUpEvents struct {
	storage.Bucket
	guard sync.Mutex
	left  int
	stall func()
	// housekeeping holds the segments written and the objects deleted since
	// the stall.
	housekeeping []string
	stalled      bool
}

func (heldUp *heldUpEvents) Put(ctx context.Context, key string, body io.Reader) error {
	if strings.Contains(key, "/"+eventsDir) {
		heldUp.guard.Lock()
		if strings.HasSuffix(key, eventFileSuffix) {
			if heldUp.left--; heldUp.left == -1 {
				heldUp.stall()
				heldUp.stalled = true
			}
		} else if heldUp.stalled {
			heldUp.housekeeping = append(heldUp.housekeeping, "write "+key)
		}
		heldUp.guard.Unlock()
	}
	return heldUp.Bucket.Put(ctx, key, body)
}

func (heldUp *heldUpEvents) PutIfAbsent(ctx context.Context, key string, body io.Reader) error {
	if strings.Contains(key, "/"+eventsDir) {
		heldUp.guard.Lock()
		if heldUp.stalled {
			heldUp.housekeeping = append(heldUp.housekeeping, "write "+key)
		}
		heldUp.guard.Unlock()
	}
	return heldUp.Bucket.PutIfAbsent(ctx, key, body)
}

func (heldUp *heldUpEvents) Delete(ctx context.Context, key string) error {
	if strings.Contains(key, "/"+eventsDir) {
		heldUp.guard.Lock()
		if heldUp.stalled {
			heldUp.housekeeping = append(heldUp.housekeeping, "delete "+key)
		}
		heldUp.guard.Unlock()
	}
	return heldUp.Bucket.Delete(ctx, key)
}

// TestEngineThatLostItsHoldLeavesTheLogAlone holds an engine up before it
// writes events, for longer than its hold on the checkpoints lasts. Another
// engine goes on with the pipeline and lets the old updates go. The first one
// then writes its last events and touches nothing else. The next start
// recovers from the checkpoints as if nothing had happened, each row is there
// once, and the log counts the usage of every epoch once.
func TestEngineThatLostItsHoldLeavesTheLogAlone(t *testing.T) {
	const ttl = 300 * time.Millisecond
	for name, newBackend := range leaseBackends(t) {
		for _, entry := range []string{"Run", "RunPipeline"} {
			// Without an update of the other engine, everything that the
			// first one would merge or delete is still there.
			for _, scene := range []struct{ stallAt, updates int }{{0, 0}, {0, 4}, {1, 4}} {
				stallAt := scene.stallAt
				t.Run(fmt.Sprintf("%s/%s/file %d, %d updates", name, entry, stallAt+1, scene.updates), func(t *testing.T) {
					testLake := newBackend(t)
					root := openRoot(t, testLake.ckpt)
					old := time.Now().Add(-time.Hour).UTC()
					for number := range 70 {
						text := fmt.Sprintf(`{"time":%[1]q,"pipeline":"ingest","type":"run_started"}`+"\n"+
							`{"time":%[1]q,"pipeline":"ingest","type":"run_completed"}`+"\n", old.Format(time.RFC3339Nano))
						key := fmt.Sprintf("ingest/%s%s-%08d.jsonl", eventsDir, old.Format(eventTimeLayout), number+1)
						if err := root.Put(t.Context(), key, strings.NewReader(text)); err != nil {
							t.Fatal(err)
						}
					}
					var guard sync.Mutex
					used := 0.0 // by every epoch of every engine
					options := func(more ...Option) []Option {
						return testOpts(testLake.ckpt, append(more, EventRetention(time.Nanosecond), OnEvent(func(event Event) {
							if event.Type == EventBudgetUsage {
								guard.Lock()
								used += event.Budget.Usage[budget.CPU]
								guard.Unlock()
							}
						}))...)
					}
					limit := budget.Limit{Dimension: budget.CPU, Window: budget.Month, Value: 1e9, WarnRatio: 0.8, Action: budget.Warn}
					run := func(entry string, more ...Option) error {
						engine := New(options(more...)...)
						if err := engine.Add(bronze(testLake, limit), Triggered()); err != nil {
							t.Error(err)
						}
						if entry == "Run" {
							return engine.Run(t.Context())
						}
						_, err := engine.RunPipeline(t.Context(), "ingest", RunOptions{})
						return errors.Join(err, engine.Stop(t.Context()))
					}
					files := 0
					drop := func() {
						testLake.drop(rowsFile(1+3*files, 3)...)
						files++
					}

					heldUp := &heldUpEvents{left: stallAt}
					heldUp.stall = func() {
						takeOverLease(t, root)
						latest, record, _, err := readLatestLease(t.Context(), root)
						if err != nil {
							t.Error(err)
						}
						record.Expires = time.Time{} // and lets go of it
						if err := writeLease(t.Context(), root.Put, latest, record); err != nil {
							t.Error(err)
						}
						time.Sleep(ttl)
						for range scene.updates {
							drop()
							if err := run("RunPipeline"); err != nil {
								t.Error(err)
							}
						}
					}
					drop()
					err := run(entry, withLeaseTTL(ttl), Opener(func(ctx context.Context, url string) (storage.Bucket, error) {
						bucket, err := storage.Open(ctx, url)
						if err != nil || url != testLake.ckpt {
							return bucket, err
						}
						heldUp.Bucket = bucket
						return heldUp, nil
					}))
					if !heldUp.stalled {
						t.Fatalf("the engine wrote %d event files: it was not held up", stallAt-heldUp.left)
					}
					if !errors.Is(err, ErrCheckpointsInUse) {
						t.Errorf("the engine that lost its hold: %v, want ErrCheckpointsInUse", err)
					}
					if len(heldUp.housekeeping) > 0 {
						t.Errorf("the engine that lost its hold still did this: %v", heldUp.housekeeping)
					}

					check := func() {
						t.Helper()
						counted := 0.0
						reader := &EventReader{log: slog.New(slog.DiscardHandler), budgets: true}
						if reader.bucket, err = storage.Sub(root, "ingest"); err != nil {
							t.Fatal(err)
						}
						if err := reader.Read(t.Context(), func(event Event, _ EventPosition) {
							if event.Type == EventBudgetUsage {
								counted += event.Budget.Usage[budget.CPU]
							}
						}); err != nil {
							t.Fatal(err)
						}
						if math.Abs(counted-used) > 1e-9 {
							t.Errorf("the log counts %v seconds, want %v", counted, used)
						}
						if files == 1 {
							return // the first engine may not have come to its epoch
						}
						rows, _ := testLake.rows("bronze")
						if len(rows) != 3*files {
							t.Errorf("%d rows, want %d", len(rows), 3*files)
						}
						for row, count := range rows {
							if count != 1 {
								t.Errorf("%s is there %d times", row, count)
							}
						}
					}
					check()
					for range 3 {
						drop()
						if err := run(entry); err != nil {
							t.Fatal(err)
						}
						check()
					}
				})
			}
		}
	}
}

// delayingBucket takes one housekeeping write away: the engine is told that it
// failed, and land stores it later, as a server does that gets to a request
// long after the client gave it up.
type delayingBucket struct {
	storage.Bucket
	left int // the housekeeping writes before it
	land func() error
}

// delay keeps the write back if it is the one, and reports whether it did.
func (delaying *delayingBucket) delay(key string, body io.Reader, put func(context.Context, string, io.Reader) error) (bool, error) {
	if strings.HasSuffix(key, eventFileSuffix) {
		return false, nil
	}
	if delaying.left--; delaying.left != -1 {
		return false, nil
	}
	content, err := io.ReadAll(body)
	if err != nil {
		return true, err
	}
	delaying.land = func() error { return put(context.Background(), key, bytes.NewReader(content)) }
	return true, context.DeadlineExceeded
}

func (delaying *delayingBucket) Put(ctx context.Context, key string, body io.Reader) error {
	if delayed, err := delaying.delay(key, body, delaying.Bucket.Put); delayed {
		return err
	}
	return delaying.Bucket.Put(ctx, key, body)
}

func (delaying *delayingBucket) PutIfAbsent(ctx context.Context, key string, body io.Reader) error {
	if delayed, err := delaying.delay(key, body, delaying.Bucket.PutIfAbsent); delayed {
		return err
	}
	return delaying.Bucket.PutIfAbsent(ctx, key, body)
}

// TestDelayedHousekeepingWriteLosesNothing delays each housekeeping write of
// an engine that loses its hold, and lands it after each step of the next
// one. By then that engine has merged the events that two engines before it
// wrote late, and deleted their files. Whatever lands, and whenever: every
// update is whole, the late usage counts once and the late pause stays in
// force, through more merges, expiry and restarts.
func TestDelayedHousekeepingWriteLosesNothing(t *testing.T) {
	for name, open := range historyBackends(t) {
		// The first writes merge what is around the late events. Those after
		// them are the same on every kind of storage.
		lands, every, least := []int{0, 1, 2, 4, 8, 20}, 2, 30
		if name != "mem" {
			lands, every, least = []int{2, 8}, 1000, 4
		}
		for write := 0; ; write++ {
			if write >= 4 {
				write += every
				lands = []int{2, 20}
			}
			reached := true
			for _, landAt := range lands {
				t.Run(fmt.Sprintf("%s/write %d lands at %d", name, write, landAt), func(t *testing.T) {
					reached = testDelayedWrite(t, open(t), write, landAt)
				})
				if !reached || t.Failed() {
					break
				}
			}
			if t.Failed() {
				return
			}
			if !reached {
				if write < least {
					t.Errorf("only %d writes were delayed: the test shows too little", write)
				}
				break
			}
		}
	}
}

// testDelayedWrite returns false if the engine made no such write.
func testDelayedWrite(t *testing.T, bucket storage.Bucket, write, landAt int) bool {
	limit := budget.Limit{Dimension: budget.CPU, Window: budget.Month, Value: 1, WarnRatio: 0.8, Action: budget.Pause}
	fixture := newHistoryLog(t, bucket, 8*time.Hour)
	fixture.files = 4
	fixture.restart()
	used := 0.0
	update := func(log *eventLog, seconds float64, more ...Event) []Event {
		events := append([]Event{{Type: EventRunStarted}, {Type: EventBudgetUsage, Budget: &BudgetEvent{Usage: budget.Usage{budget.CPU: seconds}}}}, more...)
		events = append(events, Event{Type: EventRunCompleted})
		for index := range events {
			events[index].Time, events[index].Pipeline = fixture.clock, "shop"
			log.emit(events[index])
		}
		log.flush(t.Context())
		used += seconds
		return events
	}
	lost := func() bool { return false }

	// The first engine loses its hold with events still to write.
	first := fixture.log
	var ofFirst, ofSecond, ofThird []Event
	for range 3 {
		ofFirst = append(ofFirst, update(first, 1)...)
		fixture.clock = fixture.clock.Add(12 * time.Minute)
	}
	first.history.held = lost

	// So does the second, in the middle of a housekeeping write.
	delaying := &delayingBucket{Bucket: fixture.bucket, left: write}
	fixture.bucket = delaying
	fixture.restart()
	second := fixture.log
	for range 60 {
		if delaying.land != nil {
			break
		}
		ofSecond = append(ofSecond, update(second, 1)...)
		fixture.clock = fixture.clock.Add(12 * time.Minute)
	}
	if delaying.land == nil {
		return false
	}
	second.history.held = lost
	ofFirst = append(ofFirst, update(first, 100, Event{Type: EventBudgetPaused, Budget: &BudgetEvent{Limit: limit}})...)
	ofSecond = append(ofSecond, update(second, 1000)...)

	fixture.bucket = delaying.Bucket
	fixture.restart()
	for step := range 90 {
		if step == landAt {
			if err := delaying.land(); err != nil && !errors.Is(err, storage.ErrExists) {
				t.Fatal(err)
			}
		}
		if step%23 == 22 {
			fixture.restart()
		}
		if step > 0 { // the first look is at the log as it was left
			ofThird = append(ofThird, update(fixture.log, 1)...)
			fixture.clock = fixture.clock.Add(12 * time.Minute)
		}
		if step > landAt+4 && step%6 > 0 {
			continue // the log is looked at less often once the write has landed
		}
		written := slices.Concat(ofFirst, ofSecond, ofThird)
		events := fixture.read()
		sameEvents(t, events, written[len(written)-len(events):])
		// The late events are as old as those around them were new when
		// the third engine began.
		if step < 8 && len(events) < len(ofThird)+len(ofSecond[len(ofSecond)-3:]) {
			t.Fatalf("step %d: %d events are left", step, len(events))
		}
		tracker := budget.NewTracker(budget.Budget{Limits: []budget.Limit{limit}})
		reader := fixture.reader()
		reader.budgets = true
		if err := reader.Read(t.Context(), func(event Event, _ EventPosition) { replayBudget(tracker, event) }); err != nil {
			t.Fatal(err)
		}
		tracker.Reconcile()
		if got := tracker.Total(budget.CPU); got != used {
			t.Fatalf("step %d: the log counts %v seconds, want %v", step, got, used)
		}
		if _, paused := tracker.Paused(); !paused {
			t.Fatalf("step %d: the late pause is gone", step)
		}
	}
	if kept := len(fixture.keys()); kept > 30 {
		t.Errorf("%d objects", kept)
	}
	return true
}

// TestTwoEnginesKeepOneLog has two engines that both believe they hold the
// checkpoints, as they can when their clocks are far apart. While one writes
// an index, the other takes several steps, so that the first one even succeeds
// with a number that was used and deleted before. The log stays whole.
func TestTwoEnginesKeepOneLog(t *testing.T) {
	for _, retention := range []time.Duration{0, 5 * time.Hour} {
		reused := 0
		for at := range 12 {
			fixture := newHistoryLog(t, memBucket(t), retention)
			fixture.files = 4
			shared := fixture.bucket
			stalling := &stallingBucket{Bucket: shared, left: at, indexesOnly: true}
			fixture.bucket = stalling
			fixture.restart()
			one := fixture.log
			fixture.bucket = shared
			fixture.clock = fixture.clock.Add(time.Second)
			fixture.restart()
			two := fixture.log
			var ofOne, ofTwo []Event
			update := func(log *eventLog, written *[]Event) {
				fixture.clock = fixture.clock.Add(10 * time.Minute)
				for _, event := range []Event{{Type: EventRunStarted},
					{Type: EventBudgetUsage, Budget: &BudgetEvent{Usage: budget.Usage{budget.CPU: 1}}}, {Type: EventRunCompleted}} {
					event.Time, event.Pipeline = fixture.clock, "shop"
					log.emit(event)
					*written = append(*written, event)
				}
				log.flush(t.Context())
			}
			stalling.stall = func(string) {
				for range 25 {
					update(two, &ofTwo)
				}
				if !slices.Contains(fixture.keys(), eventIndexKey(one.history.number+1)) {
					reused++
				}
			}
			for range 40 {
				update(one, &ofOne)
			}
			for range 20 {
				update(two, &ofTwo)
				update(one, &ofOne)
			}
			if retention == 0 {
				sameEvents(t, fixture.read(), slices.Concat(ofOne, ofTwo))
			}
			fixture.restart()
			for range 10 {
				update(fixture.log, &ofTwo)
			}
			reader, total := fixture.reader(), 0.0
			reader.budgets = true
			if err := reader.Read(t.Context(), func(event Event, _ EventPosition) {
				if event.Type == EventBudgetUsage {
					total += event.Budget.Usage[budget.CPU]
				}
			}); err != nil {
				t.Fatal(err)
			}
			if want := float64(len(ofOne)+len(ofTwo)) / 3; total != want {
				t.Fatalf("retention %s, index write %d: the log counts %v usages, want %v", retention, at, total, want)
			}
		}
		if reused == 0 {
			t.Errorf("retention %s: no number was used again: the test shows too little", retention)
		}
	}
}

// TestLateFirstEventsGoBeforeTheNextRun: an engine that lost the checkpoints
// before it wrote any event does not put its run behind that of the next.
func TestLateFirstEventsGoBeforeTheNextRun(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), defaultEventRetention)
	lost := fixture.log
	lost.history.held = func() bool { return false }
	fixture.clock = fixture.clock.Add(time.Minute)
	fixture.restart()
	fixture.epoch(1)
	late := Event{Type: EventRunFailed, Time: fixture.clock, Pipeline: "shop"}
	lost.emit(late)
	lost.flush(t.Context())
	fixture.epoch(2)
	sameEvents(t, fixture.read(), append([]Event{late}, fixture.written...))
}

// TestReadWhileMerging follows a log that is being merged, so that files go
// between the listing and the read.
func TestReadWhileMerging(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), defaultEventRetention)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for number := uint64(1); number <= 2000; number++ {
			fixture.epoch(number)
		}
	}()
	var got []uint64
	reader := fixture.reader()
	take := func() {
		if err := reader.Read(t.Context(), func(event Event, _ EventPosition) {
			if event.Type == EventEpochCommitted {
				got = append(got, event.Epoch)
			}
		}); err != nil {
			t.Error(err)
		}
	}
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		take()
	}
	if len(got) != 2000 {
		t.Fatalf("followed %d epochs, want 2000", len(got))
	}
	for i, number := range got {
		if number != uint64(i+1) {
			t.Fatalf("epoch %d came in place %d", number, i)
		}
	}
}

// mergingBucket merges the log between the listing of a read and its first
// open, which is the moment TestReadWhileMerging only hits by chance.
type mergingBucket struct {
	storage.Bucket
	merge func()
}

func (merging *mergingBucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if merge := merging.merge; merge != nil {
		merging.merge = nil
		merge()
	}
	return merging.Bucket.Open(ctx, key)
}

func TestReadFindsWhatAMergeMoved(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), defaultEventRetention)
	for number := uint64(1); number < mergeFiles; number++ {
		fixture.epoch(number)
	}
	merging := &mergingBucket{Bucket: fixture.bucket}
	merging.merge = func() {
		fixture.epoch(mergeFiles)
		if err := fixture.log.history.clear(t.Context()); err != nil {
			t.Error(err)
		}
	}
	reader := fixture.reader()
	reader.bucket = merging
	sameEvents(t, readOn(t, reader), fixture.written)
	if len(fixture.keys()) != 2 {
		t.Fatalf("the log was not merged: %v", fixture.keys())
	}
}

// staleBucket shows an event file in its first listing that is gone, as a
// listing in pages does when the file goes after its page was made.
type staleBucket struct {
	storage.Bucket
	gone string
}

func (stale *staleBucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	gone := stale.gone
	stale.gone = ""
	return func(yield func(storage.ObjectInfo, error) bool) {
		if gone != "" && !yield(storage.ObjectInfo{Key: gone}, nil) {
			return
		}
		for info, err := range stale.Bucket.List(ctx, prefix) {
			if !yield(info, err) {
				return
			}
		}
	}
}

// TestReadWithAStaleListing: a file that was merged and deleted long ago, and
// still shows in the listing, does not hide the segment that took its place.
func TestReadWithAStaleListing(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), defaultEventRetention)
	first := ""
	for number := uint64(1); number <= 2*mergeFiles; number++ {
		fixture.epoch(number)
		if number == 1 {
			first = fixture.keys()[0]
		}
	}
	if slices.Contains(fixture.keys(), first) {
		t.Fatal("the first file is still there")
	}
	reader := fixture.reader()
	reader.bucket = &staleBucket{Bucket: fixture.bucket, gone: first}
	sameEvents(t, readOn(t, reader), fixture.written)
}

// TestMergedFilesStayForOneStep: a listing that began before a merge and ends
// after it must still show the files or the segment.
func TestMergedFilesStayForOneStep(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), defaultEventRetention)
	for number := uint64(1); number <= mergeFiles; number++ {
		fixture.epoch(number)
	}
	if kept := len(fixture.keys()); kept != mergeFiles+2 {
		t.Errorf("%d objects right after a merge, want the %d files, their segment and the index", kept, mergeFiles)
	}
	for number := uint64(1); number <= mergeFiles; number++ {
		fixture.epoch(mergeFiles + number)
	}
	if files := len(fixture.keys()); files > mergeFiles+4 {
		t.Errorf("%d objects after the next merge: the first files are still there", files)
	}
}

// TestRunIDFollowsTheLog: after the clock was set back, a new run still
// writes behind what the log holds.
func TestRunIDFollowsTheLog(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), defaultEventRetention)
	for number := uint64(1); number <= mergeFiles; number++ {
		fixture.epoch(number)
	}
	fixture.clock = fixture.clock.Add(-time.Hour)
	fixture.restart()
	fixture.epoch(mergeFiles + 1)
	sameEvents(t, fixture.read(), fixture.written)
}

// TestSegmentOfAnotherVersion: a segment this version cannot read is an
// error, not an empty log, and housekeeping leaves it alone.
func TestSegmentOfAnotherVersion(t *testing.T) {
	fixture := newHistoryLog(t, memBucket(t), time.Hour)
	key := newSegmentKey("events/a-00000001.jsonl", "events/a-00000064.jsonl")
	if err := fixture.bucket.Put(t.Context(), key, strings.NewReader(`{"segment_version":2}`+"\n")); err != nil {
		t.Fatal(err)
	}
	index, err := json.Marshal(newEventIndex([]eventObject{{key: key, first: "events/a-00000001.jsonl", last: "events/a-00000064.jsonl",
		segment: true, newest: fixture.clock}}, nil, EventPosition{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := fixture.bucket.Put(t.Context(), eventIndexKey(1), bytes.NewReader(index)); err != nil {
		t.Fatal(err)
	}
	fixture.clock = fixture.clock.Add(100 * time.Hour)
	fixture.restart()
	fixture.epoch(1)
	refused := func() {
		t.Helper()
		err := fixture.reader().Read(t.Context(), func(Event, EventPosition) {})
		if err == nil || !strings.Contains(err.Error(), "format version 2") {
			t.Errorf("read = %v, want an error about the version", err)
		}
		if !slices.Contains(fixture.keys(), key) {
			t.Error("the segment is gone")
		}
	}
	refused()
	if err := fixture.bucket.Put(t.Context(), eventIndexKey(2), strings.NewReader(`{"index_version":2}`)); err != nil {
		t.Fatal(err)
	}
	fixture.restart()
	fixture.epoch(2)
	refused()
}

// TestEngineExpiresEvents runs both ways of running a pipeline over a log
// with old updates, with the retention each entry point gives the engine.
// The checkpoints stay as KeepCheckpoints has them.
func TestEngineExpiresEvents(t *testing.T) {
	for _, entry := range []string{"Run", "RunPipeline"} {
		for _, retention := range []time.Duration{-1, 0, 24 * time.Hour} {
			t.Run(fmt.Sprintf("%s/%s", entry, retention), func(t *testing.T) {
				testLake := newLake(t)
				testLake.drop(rowsFile(1, 3)...)
				root, err := storage.Open(t.Context(), testLake.ckpt)
				if err != nil {
					t.Fatal(err)
				}
				old := time.Now().Add(-40 * 24 * time.Hour).UTC()
				var segments []eventObject
				for number := range 3 {
					// The index says how old a segment is, where a file has
					// only the time it was stored.
					first := fmt.Sprintf("%s%s-%08d.jsonl", eventsDir, old.Format(eventTimeLayout), number+1)
					var writer segmentWriter
					for index, kind := range []EventType{EventRunStarted, EventRunCompleted} {
						text, err := json.Marshal(Event{Time: old, Pipeline: "ingest", Type: kind, Reason: fmt.Sprint("old ", number)})
						if err != nil {
							t.Fatal(err)
						}
						if err := writer.add(eventLine{at: EventPosition{Key: first, Line: index + 1}, text: text}); err != nil {
							t.Fatal(err)
						}
					}
					content, err := writer.finish()
					if err != nil {
						t.Fatal(err)
					}
					segment := eventObject{key: newSegmentKey(first, first), first: first, last: first, segment: true, newest: old, ends: writer.ends}
					if err := root.Put(t.Context(), "ingest/"+segment.key, bytes.NewReader(content)); err != nil {
						t.Fatal(err)
					}
					segments = append(segments, segment)
				}
				index, err := json.Marshal(newEventIndex(segments, nil, EventPosition{}))
				if err != nil {
					t.Fatal(err)
				}
				if err := root.Put(t.Context(), "ingest/"+eventIndexKey(1), bytes.NewReader(index)); err != nil {
					t.Fatal(err)
				}
				options := testOpts(testLake.ckpt)
				if retention >= 0 {
					options = append(options, EventRetention(retention))
				}
				engine := New(options...)
				if err := engine.Add(bronze(testLake), Triggered()); err != nil {
					t.Fatal(err)
				}
				if entry == "Run" {
					err = engine.Run(t.Context())
				} else {
					_, err = engine.RunPipeline(t.Context(), "ingest", RunOptions{})
					err = errors.Join(err, engine.Stop(t.Context()))
				}
				if err != nil {
					t.Fatal(err)
				}
				events, err := ReadEvents(t.Context(), testLake.ckpt, "ingest")
				if err != nil {
					t.Fatal(err)
				}
				var reasons []string
				for _, event := range events {
					if event.Type == EventRunStarted && event.Reason != "" {
						reasons = append(reasons, event.Reason)
					}
				}
				// The run that just ended is the newest update now.
				var want []string
				if retention == 0 {
					want = []string{"old 0", "old 1", "old 2"}
				}
				if !slices.Equal(reasons, want) {
					t.Errorf("old updates kept = %v, want %v", reasons, want)
				}
				if last := events[len(events)-1]; last.Type != EventRunCompleted {
					t.Errorf("the log ends with %s", last.Type)
				}
				if checkpoint, err := ReadCheckpoint(t.Context(), testLake.ckpt, "ingest"); err != nil || checkpoint.Epoch != 1 {
					t.Errorf("checkpoint = %+v, %v, want epoch 1", checkpoint, err)
				}
			})
		}
	}
}

// BenchmarkEventLog writes the events of ten thousand epochs to local disk,
// the way the engine does, with its housekeeping and without it, and reads
// the log back. The events are the size a small pipeline writes.
func BenchmarkEventLog(b *testing.B) {
	const epochs = 10_000
	for _, merged := range []bool{false, true} {
		b.Run(fmt.Sprintf("merged=%t", merged), func(b *testing.B) {
			for range b.N {
				bucket, err := storage.Open(b.Context(), b.TempDir())
				if err != nil {
					b.Fatal(err)
				}
				fixture := newHistoryLog(b, bucket, defaultEventRetention)
				if !merged {
					fixture.log.history = nil
				}
				group := storage.NewSyncGroup()
				ctx := group.Ordered(b.Context())
				slowest := time.Duration(0)
				start := time.Now()
				for number := uint64(1); number <= epochs; number++ {
					fixture.clock = fixture.clock.Add(time.Second)
					fixture.log.emit(benchmarkEpoch(number, fixture.clock))
					before := time.Now()
					fixture.log.flush(ctx)
					slowest = max(slowest, time.Since(before))
				}
				b.ReportMetric(float64(time.Since(start).Microseconds())/epochs, "write-us/epoch")
				b.ReportMetric(float64(slowest.Microseconds())/1000, "slowest-ms")
				b.ReportMetric(float64(len(fixture.keys())), "objects")
				start = time.Now()
				read := 0
				if err := fixture.reader().Read(b.Context(), func(Event, EventPosition) { read++ }); err != nil || read != epochs {
					b.Fatalf("read %d events, %v", read, err)
				}
				b.ReportMetric(float64(time.Since(start).Milliseconds()), "read-ms")
			}
		})
	}
}

func benchmarkEpoch(number uint64, moment time.Time) Event {
	event := Event{Type: EventEpochCommitted, Time: moment, Epoch: number, DurationMS: 300, Metrics: &EpochMetrics{HeapBytes: 50 << 20}}
	for id := range 6 {
		event.Nodes = append(event.Nodes, NodeEvent{ID: id, Label: fmt.Sprint("node ", id), Rows: 100, RowsIn: 100, DurationNS: 120_000,
			StateBytes: 4096, StateRows: 500})
		event.Stages = append(event.Stages, StageEvent{Name: fmt.Sprint("stage ", id), DurationMS: 2, DurationUS: 2000})
	}
	for _, name := range []string{"bronze", "gold"} {
		event.Tables = append(event.Tables, TableEvent{Name: name, Rows: 100, Added: 100, Version: int64(number), Committed: true,
			BytesWritten: 9000, Expectations: []ExpectationEvent{{Name: "has_id", Policy: "drop", Passed: 99, Failed: 1, Dropped: 1}}})
	}
	return event
}

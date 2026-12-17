package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/storage"
)

// Event history
//
// The event log is the record of what a pipeline did, for a person or a
// dashboard to read. Nothing in it is needed to recover: the offset log,
// the commit records and the operator state are separate files with a rule
// of their own (KeepCheckpoints). The one exception is a budget, whose
// window totals and pauses are worked out from the log.
//
// Two rules keep it small. Both run after a flush, on the goroutine that
// flushed, and do a bounded amount of work each time.
//
//   - Merge. Event files are copied into segments, with nothing left out
//     (see eventsegment.go), so the number of objects stays small however
//     many epochs a run commits. Segments are merged in turn until they
//     reach segmentBytes.
//   - Expire. An update is deleted once all of its events are past the
//     retention and a later update has ended. The newest update that ended
//     and one that has not ended stay whole, however old they are (see
//     expireTo). What a budget still needs is first copied into a segment
//     (see expiry).
//
// A crash at any point loses nothing. The segment is durable before the index
// that names it, and the index before the first object it replaces is
// deleted.
//
// What a segment replaced is not deleted at once but at the next step, or at
// the next start. A listing is not a snapshot: one that showed the index from
// before the step, and came to the place of the files after they were deleted,
// would show neither them nor the segment.
//
// Only the engine that holds the checkpoint location does this. It checks its
// hold before it writes and before each delete, and leaves the log alone when
// the hold is gone. The hold can lapse while a request is under way, so what
// keeps two engines apart is the index (see eventIndex): a step of an engine
// that another one got ahead of has no effect, and nothing is deleted before
// the index that replaces it is known to be in force.
//
// A failure costs a warning and is tried again later: like the log itself,
// its housekeeping never stops a pipeline.

const (
	// defaultEventRetention is config.DefaultRetention, the default of
	// history.retention in stream.yaml.
	defaultEventRetention = 30 * 24 * time.Hour
	// mergeFiles is how many event files wait before they are merged, and
	// the most objects that one step reads.
	mergeFiles = 64
	// segmentBytes is the size segments are merged up to. A merge holds
	// one in memory.
	segmentBytes = 8 << 20
	// expiryBytes bounds what one step of expiry reads, past its first
	// object.
	expiryBytes = 16 << 20
	// retentionSteps is how many parts the retention is divided into.
	// Objects are merged only within a part, so a segment expires at most
	// one part later than its oldest event.
	retentionSteps = 8
)

// eventHistory keeps the event log of one pipeline small. It knows the
// objects of the log from one listing, made before the first write, and
// from its own writes, and lists it again when a step fails.
type eventHistory struct {
	bucket    storage.Bucket
	pipeline  string
	log       *slog.Logger
	retention time.Duration // 0 keeps events for ever
	// held reports whether this engine still holds the checkpoints. Nil
	// means that it always does.
	held func() bool
	// files is mergeFiles and now the clock; tests change both.
	files int
	now   func() time.Time

	guard   sync.Mutex
	opened  bool
	number  uint64        // of the index in force, 0 for none
	expired EventPosition // eventIndex.Expired
	objects []eventObject // oldest first
	// obsolete holds the keys of what the index in force replaced, still to
	// be deleted.
	obsolete []string
	// wait is how many flushes to let pass after a failure, and unsure is
	// set until the log has been listed again after it.
	wait   int
	unsure bool
}

// errNotHeld ends a step of an engine that has lost the checkpoints.
var errNotHeld = errors.New("the checkpoints are no longer held")

// checkHeld returns errNotHeld once the engine has lost the checkpoints.
func (history *eventHistory) checkHeld() error {
	if history.held != nil && !history.held() {
		return errNotHeld
	}
	return nil
}

func newEventHistory(bucket storage.Bucket, pipeline string, log *slog.Logger, retention time.Duration) *eventHistory {
	return &eventHistory{bucket: bucket, pipeline: pipeline, log: log, retention: max(retention, 0), files: mergeFiles, now: time.Now}
}

// open lists the log, once, and returns the run id to write under: run, or
// a later one if the log already holds a run that sorts after it. That
// happens when the clock was set back. The order of the names is the order
// of the events.
func (history *eventHistory) open(ctx context.Context, run string) string {
	history.guard.Lock()
	defer history.guard.Unlock()
	if history.opened {
		return run
	}
	if err := history.list(ctx); err != nil {
		history.warn(ctx, "list the event log", err)
		return run
	}
	if history.checkHeld() != nil {
		// The last events of an engine that lost the checkpoints belong
		// before those of the next one, whose files sort by its own run.
		history.opened = false
		return run
	}
	if err := history.clear(ctx); err != nil {
		history.warn(ctx, "delete merged event files", err)
	}
	if len(history.objects) == 0 {
		return run
	}
	newest, _, _ := strings.Cut(strings.TrimPrefix(history.objects[len(history.objects)-1].last, eventsDir), "-")
	if newest <= run {
		return run
	}
	moment, err := time.Parse(eventTimeLayout, newest)
	if err != nil {
		return run
	}
	return moment.Add(time.Nanosecond).Format(eventTimeLayout)
}

// list reads from storage what the log holds.
func (history *eventHistory) list(ctx context.Context) error {
	listing, err := listEventLog(ctx, history.bucket, eventListing{})
	if err != nil {
		return err
	}
	history.number, history.expired, history.objects = listing.number, listing.index.Expired, listing.objects
	history.obsolete = append(listing.index.Replaced, listing.older...)
	// No engine deletes a segment that the index in force names. If somebody
	// else did, its events are gone, and the rest of the log goes on.
	for _, key := range listing.unseen {
		_, err := history.bucket.Stat(ctx, key)
		if err != nil && !errors.Is(err, storage.ErrNotExist) {
			return err
		}
		if err != nil {
			history.warn(ctx, "read the event log", fmt.Errorf("%s: %w", key, err))
			history.objects = slices.DeleteFunc(history.objects, func(object eventObject) bool { return object.key == key })
		}
	}
	if len(listing.unnamed) > 0 {
		// A step left segments behind that did not get to its index. The
		// index of that step can still be on its way. Take its number, and
		// then the segments can go.
		if err := history.commit(ctx, history.objects, append(history.obsolete, listing.unnamed...), history.expired); err != nil {
			return err
		}
	}
	history.opened, history.unsure = true, false
	return nil
}

// added tells the history about an event file that was just written, and
// takes the next step of keeping the log small.
func (history *eventHistory) added(ctx context.Context, object eventObject) {
	history.guard.Lock()
	defer history.guard.Unlock()
	if !history.opened {
		return
	}
	history.objects = append(history.objects, object)
	if history.checkHeld() != nil {
		return
	}
	if history.wait > 0 {
		history.wait--
		return
	}
	for _, step := range []struct {
		what string
		take func(context.Context) error
	}{{"list the event log again", func(ctx context.Context) error { return history.listAgain(ctx, object.key) }}, {"delete expired events", history.expire}, {"merge event files", history.merge}} {
		if err := step.take(ctx); err != nil {
			history.wait, history.unsure = history.files, true
			history.warn(ctx, step.what, err)
			return
		}
	}
}

// listAgain lists the log after a step that failed. A write that was
// reported as failed may have landed, and another engine may have changed the
// log. If that engine has written events behind written, the file this one
// just wrote, then it has the checkpoints now, and this one leaves the log to
// it.
func (history *eventHistory) listAgain(ctx context.Context, written string) error {
	if !history.unsure {
		return nil
	}
	if err := history.list(ctx); err != nil {
		return err
	}
	if len(history.objects) == 0 || history.objects[len(history.objects)-1].last != written {
		return errLogChanged
	}
	return nil
}

func (history *eventHistory) warn(ctx context.Context, what string, err error) {
	if ctx.Err() == nil && !errors.Is(err, errNotHeld) { // the engine reports the lost hold itself
		history.log.Warn("engine: "+what, "pipeline", history.pipeline, "error", err)
	}
}

// merge copies the oldest event files into a segment, with the segments
// before them that are not much larger: each event is so copied a number of
// times that grows with the logarithm of the segment size, not with the
// length of the log.
func (history *eventHistory) merge(ctx context.Context) error {
	start := len(history.objects)
	for start > 0 && !history.objects[start-1].segment {
		start--
	}
	if len(history.objects)-start < history.files {
		return nil
	}
	end, total := start, int64(0)
	part := history.part(history.objects[start])
	for ; end < len(history.objects) && end-start < history.files; end++ {
		object := history.objects[end]
		if end > start && (total+object.size > segmentBytes || history.part(object) != part) {
			break
		}
		total += object.size
	}
	for start > 0 {
		before := history.objects[start-1]
		if before.size > 2*total || before.size+total > segmentBytes || history.part(before) != part {
			break
		}
		start--
		total += before.size
	}
	var writer segmentWriter
	for _, object := range history.objects[start:end] {
		if err := scanEventObject(ctx, history.bucket, object, writer.add); err != nil {
			return fmt.Errorf("%s: %w", object.key, err)
		}
	}
	return history.replace(ctx, start, end, &writer, history.expired)
}

// part is the part of the retention the newest event of an object falls in.
func (history *eventHistory) part(object eventObject) int64 {
	length := int64(history.retention / retentionSteps)
	if length <= 0 {
		return 0
	}
	return object.newest.UnixNano() / length
}

// replace puts a segment in the place of the objects from start to end, or
// nothing if the writer is empty. The next step deletes them.
func (history *eventHistory) replace(ctx context.Context, start, end int, writer *segmentWriter, expired EventPosition) error {
	if err := history.clear(ctx); err != nil {
		return err
	}
	var replaced []string
	segment := eventObject{first: history.objects[start].first, last: history.objects[end-1].last, segment: true,
		ends: writer.ends, endsKnown: true}
	for _, object := range history.objects[start:end] {
		if object.newest.After(segment.newest) {
			segment.newest = object.newest
		}
		replaced = append(replaced, object.key)
		for _, late := range object.late {
			replaced = append(replaced, late.key)
		}
	}
	objects := slices.Clone(history.objects[:start])
	if !writer.empty() {
		segment.key = newSegmentKey(segment.first, segment.last)
		content, err := writer.finish()
		if err != nil {
			return err
		}
		segment.size = int64(len(content))
		// Reading the sources can have taken long.
		if err := history.checkHeld(); err != nil {
			return err
		}
		if err := durable(ctx, history.bucket.Put, segment.key, content); err != nil {
			return fmt.Errorf("write %s: %w", segment.key, err)
		}
		objects = append(objects, segment)
	}
	return history.commit(ctx, append(objects, history.objects[end:]...), replaced, expired)
}

// commit writes the next index. It returns errLogChanged if another engine
// wrote it first.
func (history *eventHistory) commit(ctx context.Context, objects []eventObject, replaced []string, expired EventPosition) error {
	if err := history.checkHeld(); err != nil {
		return err
	}
	content, err := json.Marshal(newEventIndex(objects, replaced, expired))
	if err != nil {
		return err
	}
	key := eventIndexKey(history.number + 1)
	if err := durable(ctx, history.bucket.PutIfAbsent, key, content); errors.Is(err, storage.ErrExists) {
		return errLogChanged
	} else if err != nil {
		return fmt.Errorf("write %s: %w", key, err)
	}
	if history.number > 0 {
		replaced = append(replaced, eventIndexKey(history.number))
	}
	history.number, history.expired, history.objects, history.obsolete = history.number+1, expired, objects, replaced
	return nil
}

// clear deletes the obsolete objects. It tries them all before it reports a
// failure, and keeps the list then: deleting one twice does no harm.
func (history *eventHistory) clear(ctx context.Context) error {
	if len(history.obsolete) == 0 {
		return nil
	}
	// A number is free again once its index was replaced and deleted, so an
	// engine that fell far behind can succeed in writing one. A higher one
	// is there then.
	newest := uint64(0)
	for info, err := range history.bucket.List(ctx, eventIndexPrefix) {
		if err != nil {
			return err
		}
		if number, isIndex := parseEventIndexKey(info.Key); isIndex {
			newest = max(newest, number)
		}
	}
	if newest != history.number {
		return errLogChanged
	}
	var errs []error
	for _, key := range history.obsolete {
		if err := history.checkHeld(); err != nil {
			return err
		}
		if err := history.bucket.Delete(ctx, key); err != nil && !errors.Is(err, storage.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	history.obsolete = nil
	return nil
}

// expire deletes the oldest updates of the log that retention lets go, and
// keeps what a budget still needs of them.
func (history *eventHistory) expire(ctx context.Context) error {
	if history.retention == 0 {
		return nil
	}
	now := history.now()
	target, through, err := history.expireTo(ctx, now.Add(-history.retention))
	if err != nil || through < 0 {
		return err
	}
	if history.expired.covers(target) { // late events of an update that went before
		target = history.expired
	}
	// Take what one step may read, from the front of the log. The steps
	// after it go on from there.
	end, total := 0, int64(0)
	for ; end <= through && end < history.files; end++ {
		object := history.objects[end]
		if end > 1 && total+object.size > expiryBytes {
			break
		}
		total += object.size
	}
	expired := expiry{target: target, budgetFrom: budget.Month.Start(now)}
	for _, pass := range []func(eventLine) error{expired.survey, expired.keep} {
		for _, object := range history.objects[:end] {
			if err := scanEventObject(ctx, history.bucket, object, pass); err != nil {
				return fmt.Errorf("%s: %w", object.key, err)
			}
		}
	}
	if err := expired.writeUsage(); err != nil {
		return err
	}
	return history.replace(ctx, 0, end, &expired.kept, target)
}

// expireTo returns the event that ended the last update to delete, and
// which object holds it, or -1 if there is nothing to delete.
//
// An update ends with run_completed, run_failed or run_stopped, and the next
// one begins with the event after it: that is how a reader tells updates
// apart (observe.Recorder). A run that crashed ended nothing, and the next
// run continues its update.
//
// The update to delete is the last one that ended in an expired object, if
// any update has ended after it. So these stay, with every event they have:
//
//   - the newest update that ended;
//   - an update that has not ended, or has events inside the retention.
func (history *eventHistory) expireTo(ctx context.Context, cutoff time.Time) (EventPosition, int, error) {
	expired := 0
	for expired < len(history.objects) && history.objects[expired].newest.Before(cutoff) {
		expired++
	}
	later := false // whether an update ended after the place looked at
	for index := len(history.objects) - 1; index >= 0 && expired > 0; index-- {
		if later && index >= expired {
			index = expired - 1
		}
		ends, err := history.ends(ctx, index)
		if err != nil {
			return EventPosition{}, -1, err
		}
		for place := len(ends) - 1; place >= 0; place-- {
			if later && index < expired {
				return ends[place], index, nil
			}
			later = true
		}
	}
	return EventPosition{}, -1, nil
}

// ends returns where the last updates that ended in an object did so: two
// of them at most. It reads an object for it once.
func (history *eventHistory) ends(ctx context.Context, index int) ([]EventPosition, error) {
	object := &history.objects[index]
	if !object.endsKnown {
		var ends updateEnds
		if err := scanEventObject(ctx, history.bucket, *object, func(line eventLine) error {
			ends.see(line)
			return nil
		}); err != nil {
			return nil, fmt.Errorf("%s: %w", object.key, err)
		}
		object.ends, object.endsKnown = ends, true
	}
	return object.ends, nil
}

// durable writes an object with put, so that it is on stable storage when
// durable returns, whatever sync group ctx belongs to.
func durable(ctx context.Context, put func(context.Context, string, io.Reader) error, key string, content []byte) error {
	group := storage.NewSyncGroup()
	if err := put(group.Ordered(ctx), key, bytes.NewReader(content)); err != nil {
		return err
	}
	return group.Flush(ctx)
}

// expiry copies what one step of expire keeps. It reads the objects twice:
// survey finds the hold in force, keep copies.
//
// Every event after target stays as it is. Of the events up to it, only
// those stay that the state of a budget is worked out from: the usage since
// the start of the calendar month, which is the longest budget window, and a
// pause or failure in force with the usage that caused it. Usage is added up
// by the hour, the shortest window that lasts. These events are marked,
// because their update is gone and a reader of updates must not take them
// for the start of one.
type expiry struct {
	target     EventPosition // the last event of the last update to delete
	budgetFrom time.Time     // budgets need what is not older than this
	heldSince  time.Time     // when the pause or failure in force began, zero for none
	kept       segmentWriter
	total      usageRecord // the usage records of one hour, but for the latest
	latest     usageRecord
}

// usageRecord is a budget_usage event, or several added up.
type usageRecord struct {
	event Event
	at    EventPosition // where the last of them was written; zero for no record
}

// storedEvent is the part of an event that expiry looks at.
type storedEvent struct {
	Time   time.Time    `json:"time"`
	Type   EventType    `json:"type"`
	Budget *BudgetEvent `json:"budget"`
}

// countsForBudget reports whether the state of a budget is worked out from
// the event (see replayBudget).
func (event storedEvent) countsForBudget() bool {
	switch event.Type {
	case EventBudgetUsage, EventBudgetPaused, EventBudgetFailed, EventBudgetResumed:
		return event.Budget != nil
	}
	return false
}

// survey is the first pass.
func (expired *expiry) survey(line eventLine) error {
	var event storedEvent
	if json.Unmarshal(line.text, &event) != nil {
		return nil // a line that a crash tore has nothing to keep
	}
	switch event.Type {
	case EventBudgetPaused, EventBudgetFailed:
		if expired.heldSince.IsZero() {
			expired.heldSince = event.Time
		}
	case EventBudgetResumed:
		expired.heldSince = time.Time{}
	}
	return nil
}

// keep is the second pass.
func (expired *expiry) keep(line eventLine) error {
	if !expired.target.covers(line.at) {
		if err := expired.writeUsage(); err != nil {
			return err
		}
		return expired.kept.add(line)
	}
	from := expired.budgetFrom
	if held := expired.heldSince; !held.IsZero() && held.Before(from) {
		from = budget.Month.Start(held)
	}
	var event storedEvent
	if json.Unmarshal(line.text, &event) != nil || !event.countsForBudget() || event.Time.Before(from) {
		return nil
	}
	line.budgetOnly = true
	if event.Type == EventBudgetUsage {
		return expired.addUsage(line)
	}
	if err := expired.writeUsage(); err != nil {
		return err
	}
	return expired.kept.add(line)
}

// addUsage takes a budget_usage record. Records of one hour are added up,
// which gives every window that lasts an hour or more the same total. The
// latest one stays apart, because it alone is the epoch window.
func (expired *expiry) addUsage(line eventLine) error {
	var event Event
	if err := json.Unmarshal(line.text, &event); err != nil {
		return err
	}
	event.Budget = &BudgetEvent{Usage: event.Budget.Usage}
	if expired.latest.at.Key != "" && !budget.Hour.Start(expired.latest.event.Time).Equal(budget.Hour.Start(event.Time)) {
		if err := expired.writeUsage(); err != nil {
			return err
		}
	}
	if expired.latest.at.Key != "" {
		expired.total = addUsageRecords(expired.total, expired.latest)
	}
	expired.latest = usageRecord{event: event, at: line.at}
	return nil
}

// addUsageRecords adds a later record to an earlier one, the way a
// budget.Tracker folds the two into a window.
func addUsageRecords(earlier, later usageRecord) usageRecord {
	if earlier.at.Key == "" {
		return later
	}
	usage := budget.Usage{}
	for dimension, value := range earlier.event.Budget.Usage {
		usage[dimension] = value
	}
	for dimension, value := range later.event.Budget.Usage {
		before, measured := usage[dimension]
		switch {
		case !measured || dimension.Measure() == budget.Level:
			usage[dimension] = value
		case dimension.Measure() == budget.Peak:
			usage[dimension] = max(before, value)
		default:
			usage[dimension] = before + value
		}
	}
	later.event.Budget = &BudgetEvent{Usage: usage}
	return later
}

// writeUsage writes the usage records that were held back.
func (expired *expiry) writeUsage() error {
	for _, record := range []usageRecord{expired.total, expired.latest} {
		if record.at.Key == "" {
			continue
		}
		text, err := json.Marshal(record.event)
		if err != nil {
			return err
		}
		if err := expired.kept.add(eventLine{at: record.at, budgetOnly: true, text: text}); err != nil {
			return err
		}
	}
	expired.total, expired.latest = usageRecord{}, usageRecord{}
	return nil
}

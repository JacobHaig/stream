package observe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/masking"
	"github.com/uhstray-io/stream/storage"
)

// Recorder builds the run model from engine events. The events come from
// the durable event log, read by a LogSource: the recorder is the one
// builder of the model, and a process that runs the pipelines and a
// workspace that only watches them build the same model from the same
// bytes.
//
// A scheduler may call Begin before it starts an engine run, so that the
// dashboard shows the update while it waits for a slot. Nothing in the
// model depends on it: a run_started event carries the update's cause,
// reason and full-refresh flag, so a replay of the log alone opens the
// same update.
//
// The recorder keeps the last HistoryLimit updates of each pipeline in
// memory, and with Persist, writes each finished update to
// <checkpoints>/<pipeline>/updates/<id>.json so that a restart keeps the
// history (Load reads it back). Next to it, it writes how far that
// history has read the event log (position.json), so a restart reads only
// the events the history does not already hold.
//
// All methods are safe for concurrent use.
type Recorder struct {
	limit   int
	ringCap int
	log     *slog.Logger
	metrics *Metrics
	persist string // checkpoints URL, or ""
	keepFor time.Duration
	now     func() time.Time
	// instance tells this recorder's message sequence from another
	// process's (SSE ids carry it): sequences restart at 1.
	instance string

	mu sync.Mutex
	// at is the time of the event being handled, so that an update built
	// by replaying the log is stamped with the times it really had and
	// not with the time of the replay. It is zero outside HandleAt.
	eventTime time.Time
	pipes     map[string]*pipeRec
	seq       int64
	ring      []Message // the last ringCap messages, oldest first
	subs      map[*Subscription]struct{}
	root      storage.Bucket      // opened lazily from persist
	opener    storage.Opener      // opens the persist location; nil: storage.Open's default
	mask      func(string) string // applied to every string of a saved update; nil: none
	// sync orders the writes of the history; it is never flushed (see
	// save).
	sync *storage.SyncGroup
}

// RecorderOption configures a Recorder.
type RecorderOption func(*Recorder)

// defaultMaxUpdates is the default HistoryLimit (config.defaultMaxUpdates).
const defaultMaxUpdates = 1000

// HistoryLimit sets how many finished updates per pipeline are kept (in
// memory and on disk). The default is DefaultMaxUpdates.
func HistoryLimit(n int) RecorderOption { return func(r *Recorder) { r.limit = max(n, 1) } }

// Retention drops finished updates that ended longer than d ago, in memory
// and on disk; 0 (the default) keeps them until HistoryLimit.
func Retention(d time.Duration) RecorderOption { return func(r *Recorder) { r.keepFor = max(d, 0) } }

// EventBuffer sets how many messages (events, update and pipeline
// changes) are kept for the event log and SSE catch-up. The default is
// 5000.
func EventBuffer(n int) RecorderOption { return func(r *Recorder) { r.ringCap = max(n, 10) } }

// Persist writes finished updates under the checkpoint location (a
// storage URL), in <url>/<pipeline>/updates/.
func Persist(checkpointsURL string) RecorderOption {
	return func(r *Recorder) { r.persist = checkpointsURL }
}

// Mask rewrites every string of an update before Persist writes it, such
// as to put <secret:name> in place of a secret's value, so that no saved
// update holds a secret in clear (ADR-0039). mask must be safe to call
// from several goroutines.
func Mask(mask func(string) string) RecorderOption {
	return func(r *Recorder) { r.mask = mask }
}

// WithMetrics makes the recorder update the metric families of m.
func WithMetrics(m *Metrics) RecorderOption { return func(r *Recorder) { r.metrics = m } }

// Opener makes the recorder open the Persist location with open (such as
// an s3.Opener built from explicit settings) instead of storage.Open's
// default.
func Opener(open storage.Opener) RecorderOption { return func(r *Recorder) { r.opener = open } }

// Logger sets the logger for persistence errors.
func Logger(l *slog.Logger) RecorderOption { return func(r *Recorder) { r.log = l } }

// NewRecorder returns an empty recorder.
func NewRecorder(opts ...RecorderOption) *Recorder {
	r := &Recorder{limit: defaultMaxUpdates, ringCap: 5000, log: slog.Default(), now: time.Now,
		pipes: map[string]*pipeRec{}, subs: map[*Subscription]struct{}{}, instance: newInstance(), sync: storage.NewSyncGroup()}
	for _, o := range opts {
		o(r)
	}
	return r
}

// pipeRec is the recorder's state of one pipeline.
type pipeRec struct {
	name    string
	trigger string
	info    *PipelineInfo
	nextID  int64
	cur     *updateRec
	history []*Update // finished, oldest first
	// tableRows totals the changes written per table since the recorder
	// started.
	tableRows map[string]int64
	// at is where the last event handled for this pipeline stood in its
	// event log, seen is the time that event carried, and resume says
	// where a reader must start to carry the model on from the stored
	// history.
	logAt  engine.EventPosition
	seen   time.Time
	resume ResumePoint
	// reruns are the pipeline's checks-only runs, oldest first, at most
	// keepReruns. The checks of updates are read from history.
	reruns []CheckRun
}

// ResumeMode says where a pipeline's event log must be read from for a
// recorder to carry on the history it holds.
type ResumeMode string

const (
	// ResumeFromStart: the recorder holds no history of the pipeline, so
	// the whole log builds it.
	ResumeFromStart ResumeMode = "start"
	// ResumeFromPosition: the stored history reaches exactly the
	// position, and the log is read on from there.
	ResumeFromPosition ResumeMode = "position"
	// ResumeFromEnd: there is stored history but no position that goes
	// with it, as in a lake written before positions were recorded.
	// Reading from the start would record the stored updates a second
	// time, so the reader skips what the log holds now and follows what
	// comes after it. The first update that finishes writes a position,
	// and from then on a restart resumes exactly.
	ResumeFromEnd ResumeMode = "end"
)

// ResumePoint is where a pipeline's event log must be read from.
type ResumePoint struct {
	Mode     ResumeMode
	Position engine.EventPosition
}

// updateRec is an open update.
type updateRec struct {
	u     Update
	flows map[string]int // table -> index in u.Flows
	// epochs are the first keepEpochs epochs of the update and the last
	// keepEpochs; the ones between are folded into elided, so that an
	// update that drains a long backlog costs the same per epoch.
	epochs []*epochRec
	elided elidedEpochs
	mark   time.Time // end of the previous step, start of the next plan
	nodes  map[int]*nodeTotals
	drop   bool // a no-op update: not kept in the history
	// sources totals what the update read from each source, and order
	// keeps them in the order they first appeared.
	sources map[string]*SourceRead
	order   []string
	// proc adds up the process metrics of the update's epochs; seen is set
	// once an epoch reported any (an older event log reports none).
	proc ProcessStats
	seen bool
}

type epochRec struct {
	epoch                       uint64
	planned, started, committed time.Time
	planStart                   time.Time
	cause                       string
	tables                      []string // tables that wrote changes
	failed                      bool
	stages                      []engine.StageEvent
	tableUS                     map[string]int64 // commit time of each table
	nodes                       []engine.NodeEvent
}

// keepEpochs is how many epochs an update keeps in detail at each end
// (for its spans, stages and epoch list); keepEvents the same for events.
const (
	keepEpochs = 50
	keepEvents = 500
)

// elidedEpochs sums up the epochs an update did not keep in detail.
type elidedEpochs struct {
	n          int
	failed     bool
	from, to   uint64
	start, end time.Time
	flowMS     map[string]int64 // each flow's time in them
}

// add folds e into the summary.
func (x *elidedEpochs) add(e *epochRec, flows []Flow) {
	if x.n == 0 {
		x.from, x.start, x.flowMS = e.epoch, e.planStart, map[string]int64{}
	}
	x.n++
	x.to, x.end = e.epoch, laterTime(x.end, e.committed)
	x.failed = x.failed || e.failed
	for _, f := range flows {
		x.flowMS[f.Table] += e.flowMS(f.Table)
	}
}

func laterTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// addEpoch adds an epoch record, folding the oldest of the last ones into
// the elided summary when there are more than 2*keepEpochs.
func (ur *updateRec) addEpoch(e *epochRec) {
	ur.epochs = append(ur.epochs, e)
	if len(ur.epochs) <= 2*keepEpochs {
		return
	}
	if old := ur.epochs[keepEpochs]; old.failed || !old.committed.IsZero() {
		ur.elided.add(old, ur.u.Flows)
		ur.epochs = slices.Delete(ur.epochs, keepEpochs, keepEpochs+1)
	}
}

// keepFirstLast appends v to list, keeping the first and the last keep
// values: it returns the list and whether a value was dropped.
func keepFirstLast[T any](list []T, v T, keep int) ([]T, bool) {
	list = append(list, v)
	if len(list) <= 2*keep {
		return list, false
	}
	return slices.Delete(list, keep, keep+1), true
}

// flowMS is the time of the table's flow in the epoch, as the timeline
// counts it.
func (e *epochRec) flowMS(table string) int64 {
	if e.started.IsZero() || e.committed.IsZero() {
		return 0
	}
	if len(e.stages) == 0 {
		return e.committed.Sub(e.started).Milliseconds()
	}
	var ms int64
	for _, st := range e.stages {
		us := st.DurationUS
		if w, ok := e.tableUS[table]; ok && st.Name == "write" && w > 0 && w < us {
			us = w
		}
		ms += us / 1000
	}
	return ms
}

// nodeTotals adds up a dataflow node's NodeEvents over an update.
type nodeTotals struct {
	rowsIn, rowsOut, ns, stateBytes int64
	// stateRows is the state after the last epoch; stateUpdated and
	// stateRemoved add up over the update's epochs.
	stateRows, stateUpdated, stateRemoved int64
	// stateExpired and late add up the entries a watermark dropped and
	// the rows it dropped as late.
	stateExpired, late int64
	stateCommitNS      int64
	origin             string
}

// stageLayout places the epoch's stages back to back, ending when the
// epoch committed; it returns each stage's start, or nil when the engine
// reported no stages.
func (e *epochRec) stageLayout() []time.Time {
	if len(e.stages) == 0 || e.committed.IsZero() {
		return nil
	}
	var total int64
	for _, st := range e.stages {
		total += st.DurationUS
	}
	at := e.committed.Add(-time.Duration(total) * time.Microsecond)
	out := make([]time.Time, len(e.stages))
	for i, st := range e.stages {
		out[i] = at
		at = at.Add(time.Duration(st.DurationUS) * time.Microsecond)
	}
	return out
}

// stage returns the index of the named stage, or -1.
func (e *epochRec) stage(name string) int {
	return slices.IndexFunc(e.stages, func(s engine.StageEvent) bool { return s.Name == name })
}

func (r *Recorder) pipe(name string) *pipeRec {
	p, ok := r.pipes[name]
	if !ok {
		p = &pipeRec{name: name, nextID: 1, tableRows: map[string]int64{}}
		r.pipes[name] = p
	}
	return p
}

// Register tells the recorder about a pipeline: its description (for flows,
// operators and plans) and its trigger text. It may be called again with a
// newer description.
func (r *Recorder) Register(info *PipelineInfo, trigger string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.pipe(info.Name)
	p.info, p.trigger = info, trigger
	replan(p)
}

// replan gives the open update's flows the plan they were opened without.
//
// A pipeline whose input was missing when it was added has no compiled
// plan, so an update that opens before the first successful compile
// records its flows with no operators and no plan text. The update is
// running that plan all the same, and nothing else ever fills those in,
// so without this it stays in the history for ever as a completed update
// the dashboard cannot explain.
//
// Only a flow that has none is filled. An operator list that is already
// there carries this run's row counters, and replacing it would throw
// them away.
func replan(rec *pipeRec) {
	if rec.cur == nil || rec.info == nil {
		return
	}
	for i := range rec.cur.u.Flows {
		flow := &rec.cur.u.Flows[i]
		if len(flow.Operators) > 0 || flow.Plan != "" {
			continue
		}
		table := rec.info.Table(flow.Table)
		if table == nil || table.Explain == nil {
			continue
		}
		flow.Operators, flow.Plan, flow.SQL = Operators(table.Explain), PlanText(table.Explain), table.Definition
	}
}

// Info returns the registered description of a pipeline, or nil.
func (r *Recorder) Info(pipeline string) *PipelineInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.pipes[pipeline]; ok {
		return p.info
	}
	return nil
}

// Begin opens a queued update for a pipeline and returns its id. reason
// says why it runs (Update.Reason). The next run_started event of the
// pipeline starts it. If an update is already open, Begin returns its id
// and changes nothing.
func (r *Recorder) Begin(pipeline, cause, reason string, fullRefresh bool) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.pipe(pipeline)
	if p.cur != nil {
		return p.cur.u.ID
	}
	ur := r.open(p, cause)
	ur.u.FullRefresh, ur.u.Reason = fullRefresh, reason
	r.publishUpdate(ur)
	return ur.u.ID
}

// stamp is the time to record: the time of the event being handled, or
// the clock when the recorder acts on its own (Begin, Cancel). Replaying
// a log must give the updates the times they really had.
func (recorder *Recorder) stamp() time.Time {
	if !recorder.eventTime.IsZero() {
		return recorder.eventTime
	}
	return recorder.now().UTC()
}

func (r *Recorder) open(p *pipeRec, cause string) *updateRec {
	now := r.stamp()
	ur := &updateRec{flows: map[string]int{}, nodes: map[int]*nodeTotals{}, mark: now,
		sources: map[string]*SourceRead{},
		u: Update{Pipeline: p.name, ID: p.nextID, Cause: cause, Trigger: p.trigger, State: UpdateQueued,
			Queued: now, Recomputed: []string{}, SchemaChanges: []string{}, Sources: []SourceRead{}}}
	p.nextID++
	if p.info != nil {
		for _, t := range p.info.Tables {
			ur.flow(t.Name, p.info)
		}
	}
	ur.u.FlowsTotal = len(ur.u.Flows)
	p.cur = ur
	return ur
}

// flow returns the flow of a table, creating it.
func (ur *updateRec) flow(table string, info *PipelineInfo) *Flow {
	if i, ok := ur.flows[table]; ok {
		return &ur.u.Flows[i]
	}
	f := Flow{Table: table, Kind: KindStreamingTable, Layer: "bronze", State: FlowQueued, Stages: []Stage{},
		Expectations: []Expectation{}, SchemaChanges: []SchemaChange{}, Operators: []Operator{}}
	if t := info.Table(table); t != nil {
		f.Kind, f.Layer, f.Inputs = t.Kind, t.Layer, t.Inputs
		f.Expectations = append(f.Expectations, t.Expectations...)
		f.Operators = Operators(t.Explain)
		f.Plan, f.SQL = PlanText(t.Explain), t.Definition
	}
	ur.flows[table] = len(ur.u.Flows)
	ur.u.Flows = append(ur.u.Flows, f)
	return &ur.u.Flows[len(ur.u.Flows)-1]
}

// Cancel ends a queued update that never started (the run was canceled
// before the engine started it). A running update ends with the engine's
// run_stopped event instead.
func (r *Recorder) Cancel(pipeline string, state UpdateState, msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pipes[pipeline]
	if !ok || p.cur == nil {
		return
	}
	if state == "" {
		state = UpdateCanceled
	}
	p.cur.u.Message = msg
	if state == UpdateFailed {
		p.cur.u.Error = msg
	}
	r.finish(p, state)
}

// Handle records one engine event that came from no known place in the
// event log. Prefer HandleAt, which a restart can resume from.
func (recorder *Recorder) Handle(event engine.Event) {
	recorder.HandleAt(event, engine.EventPosition{})
}

// HandleAt records one engine event read at a position of the pipeline's
// event log. The position goes into the stored history, so that a later
// run of the recorder reads the log on from there instead of from its
// start. A LogSource calls this for every event it reads.
func (r *Recorder) HandleAt(ev engine.Event, position engine.EventPosition) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.pipe(ev.Pipeline)
	if position.Key != "" {
		p.logAt = position
	}
	now := ev.Time.UTC()
	if now.IsZero() {
		now = r.now().UTC()
	}
	p.seen = now
	r.eventTime = now
	defer func() { r.eventTime = time.Time{} }()
	if ev.Type == engine.EventChecksRun {
		// A checks-only run is not an update: it computes nothing.
		run := rerunOf(ev, now)
		run.Pipeline = p.name
		p.reruns = append(p.reruns, run)
		if len(p.reruns) > keepReruns {
			p.reruns = slices.Delete(p.reruns, 0, len(p.reruns)-keepReruns)
		}
		r.publish("checks", func(int64) any { return run })
		return
	}
	ur := p.cur
	if ur == nil {
		ur = r.openFrom(p, ev)
	}
	u := &ur.u
	if u.State == UpdateQueued && ev.Type != engine.EventRunCompleted && ev.Type != engine.EventRunFailed && ev.Type != engine.EventRunStopped {
		u.State = UpdateRunning
		u.Started = &now
		ur.mark = now
	}
	r.event(p, ur, ev)
	m := r.metrics

	switch ev.Type {
	case engine.EventRunStarted:
		// An update the scheduler opened with Begin learns its settings
		// here; one opened from the event (openFrom) already has them.
		if ev.Settings != "" {
			u.SettingsHash = ev.Settings
		}
		if ev.Actor != "" {
			u.Actor = ev.Actor
		}
		if ev.RunAs != "" {
			u.RunAs = ev.RunAs
		}
	case engine.EventFullRefresh:
		u.FullRefresh = true
		ur.mark = now
	case engine.EventTableDecision:
		// The latest decision of a table wins: one made at start can
		// change while an epoch runs (unchanged -> schema_grew).
		f := ur.flow(ev.Table, p.info)
		d := &Decision{Kind: string(ev.Decision), Reason: ev.Message}
		if d.Kind == "new" && f.Decision != nil && f.Decision.Kind == string(engine.DecisionFullRefresh) {
			d = f.Decision // the refresh recreates the table: it stays a full refresh
		}
		f.Decision = d
		if m != nil {
			m.TableDecisions.With(p.name, ev.Table, d.Kind).Inc()
		}
	case engine.EventWaiting:
		if ev.Message != "input is ready: compiled" {
			u.Message = ev.Message
		}
	case engine.EventSchemaChanged:
		sc := SchemaChange{Epoch: ev.Epoch, Changes: ev.Changes, Schema: ev.Schema, Initial: ev.Message == "initial schema"}
		if ev.Table != "" {
			f := ur.flow(ev.Table, p.info)
			f.SchemaChanges = append(f.SchemaChanges, sc)
			if !sc.Initial && len(sc.Changes) > 0 {
				u.SchemaChanges = appendNew(u.SchemaChanges, ev.Table)
				if m != nil {
					m.SchemaChanges.With(p.name, ev.Table).Inc()
				}
			}
		}
	case engine.EventEpochPlanned:
		er := &epochRec{epoch: ev.Epoch, planned: now, planStart: ur.mark, cause: ev.Cause}
		ur.addEpoch(er)
		ur.mark = now
		if ev.Cause == engine.CauseRecompute && ev.Message != "" {
			u.Message = ev.Message
		}
	case engine.EventEpochStarted:
		er := ur.epochRec(ev.Epoch, now)
		if er.started.IsZero() || ev.Attempt > 1 {
			er.started = now
		}
		for i := range u.Flows {
			if u.Flows[i].State != FlowFailed {
				u.Flows[i].State, u.Flows[i].Stage = FlowRunning, "run"
			}
		}
		u.FlowsDone = 0
	case engine.EventEpochRetry:
		ur.readSources(p, ev, m)
		u.Retries++
		if m != nil {
			m.EpochRetries.With(p.name).Inc()
			m.Failures.With(p.name, failureKind(ev.ErrorKind)).Inc()
		}
	case engine.EventEpochCommitted:
		r.committed(p, ur, ev, now)
	case engine.EventEpochFailed:
		ur.readSources(p, ev, m)
		er := ur.epochRec(ev.Epoch, now)
		er.failed, er.committed = true, now
		if len(ev.Stages) > 0 {
			er.stages = ev.Stages
		}
		u.Error, u.ErrorKind = ev.Error, ev.ErrorKind
		u.Failure = failureOf(ev, p.info)
		for _, measured := range ev.Tables {
			if len(measured.Gates) > 0 {
				ur.flow(measured.Name, p.info).Gates = gatesOf(measured.Gates)
			}
		}
		u.Checks = summarize(u.Flows)
		u.Failures++
		if m != nil {
			m.Failures.With(p.name, failureKind(ev.ErrorKind)).Inc()
		}
		for i := range u.Flows {
			if u.Flows[i].State == FlowRunning {
				u.Flows[i].State, u.Flows[i].Stage, u.Flows[i].Error = FlowFailed, "", ev.Error
			}
		}
	case engine.EventRunCompleted:
		if ev.Message != "" {
			u.Message = ev.Message
			r.finish(p, UpdateWaiting)
		} else {
			r.finish(p, UpdateCompleted)
		}
		return
	case engine.EventRunStopped:
		r.finish(p, UpdateCanceled)
		return
	case engine.EventRunFailed:
		u.Error = ev.Error
		if ev.ErrorKind != "" {
			u.ErrorKind = ev.ErrorKind
		}
		if u.Failure == nil || u.Failure.Error != ev.Error {
			u.Failure = failureOf(ev, p.info)
		}
		r.finish(p, UpdateFailed)
		return
	}
	r.publishUpdate(ur)
}

// openFrom opens an update for an event that arrived without a Begin: a
// replay of the event log, or an engine that runs with no scheduler. A
// run_started event carries why the update ran, so the update the log
// alone builds says what the scheduler's would have said.
func (recorder *Recorder) openFrom(pipe *pipeRec, event engine.Event) *updateRec {
	if event.Type != engine.EventRunStarted {
		return recorder.open(pipe, CauseRun)
	}
	cause := event.Cause
	if cause == "" {
		cause = CauseRun
	}
	update := recorder.open(pipe, cause)
	update.u.Reason, update.u.FullRefresh, update.u.SettingsHash = event.Reason, event.FullRefresh, event.Settings
	update.u.Actor, update.u.RunAs = event.Actor, event.RunAs
	return update
}

func (ur *updateRec) epochRec(epoch uint64, now time.Time) *epochRec {
	for _, e := range ur.epochs {
		if e.epoch == epoch {
			return e
		}
	}
	e := &epochRec{epoch: epoch, planned: now, planStart: now}
	ur.addEpoch(e)
	return e
}

// committed records an epoch_committed event.
func (r *Recorder) committed(p *pipeRec, ur *updateRec, ev engine.Event, now time.Time) {
	u, m := &ur.u, r.metrics
	er := ur.epochRec(ev.Epoch, now)
	er.committed = now
	if er.started.IsZero() {
		er.started = now.Add(-time.Duration(ev.DurationMS) * time.Millisecond)
	}
	ur.mark = now
	if u.FirstEpoch == 0 {
		u.FirstEpoch = ev.Epoch
	}
	u.LastEpoch = ev.Epoch
	var dropped bool
	if u.Epochs, dropped = keepFirstLast(u.Epochs, ev.Epoch, keepEpochs); dropped {
		u.EpochsElided++
	}
	if m != nil {
		m.Epochs.With(p.name).Inc()
	}
	er.stages, er.nodes, er.tableUS = ev.Stages, ev.Nodes, map[string]int64{}
	for _, st := range ev.Stages {
		if m != nil {
			m.StageDuration.With(p.name, st.Name).Observe(float64(st.DurationUS) / 1e6)
		}
	}
	ur.readSources(p, ev, m)
	ur.addProcess(p, ev, m)
	for _, n := range ev.Nodes {
		t := ur.nodes[n.ID]
		if t == nil {
			t = &nodeTotals{}
			ur.nodes[n.ID] = t
		}
		t.rowsIn += int64(n.RowsIn)
		t.rowsOut += int64(n.Rows)
		t.ns += nodeNS(n)
		t.stateBytes = n.StateBytes
		t.stateRows = n.StateRows
		t.stateUpdated += n.StateRowsUpdated
		t.stateRemoved += n.StateRowsRemoved
		t.stateExpired += n.StateRowsExpired
		t.late += n.LateRows
		t.stateCommitNS += n.StateCommitNS
		t.origin = string(n.Origin)
		if strings.HasPrefix(n.Label, "source ") {
			u.RowsRead += int64(n.Rows)
		}
		// Report whenever the node holds state or just changed some, not
		// only when it holds rows now: the epoch that empties an operator
		// is the one worth seeing, and it must take the gauge down to 0
		// rather than leave it at the last value it ever held.
		if m != nil && (n.StateRows > 0 || n.StateBytes > 0 || n.StateRowsUpdated > 0 || n.StateRowsRemoved > 0) {
			node := fmt.Sprintf("%d %s", n.ID, n.Label)
			m.StateRows.With(p.name, node).Set(float64(n.StateRows))
			m.StateRowsUpdated.With(p.name, node).Add(float64(n.StateRowsUpdated))
			m.StateRowsRemoved.With(p.name, node).Add(float64(n.StateRowsRemoved))
		}
		if m != nil && n.StateRowsExpired > 0 {
			m.StateRowsExpired.With(p.name, fmt.Sprintf("%d %s", n.ID, n.Label)).Add(float64(n.StateRowsExpired))
		}
		if m != nil && n.LateRows > 0 {
			m.LateRows.With(p.name, fmt.Sprintf("%d %s", n.ID, n.Label)).Add(float64(n.LateRows))
		}
		if m != nil && n.StateCommitNS > 0 {
			m.StateCommit.With(p.name, fmt.Sprintf("%d %s", n.ID, n.Label)).Observe(float64(n.StateCommitNS) / 1e9)
		}
	}
	for _, te := range ev.Tables {
		f := ur.flow(te.Name, p.info)
		f.Rows += int64(te.Rows)
		f.RowsAdded += te.Added
		f.RowsRemoved += te.Removed
		f.Bytes += te.BytesWritten
		u.BytesWritten += te.BytesWritten
		f.BytesData += te.BytesData
		f.BytesLog += te.BytesLog
		f.FilesAdded += te.FilesAdded
		f.FilesRemoved += te.FilesRemoved
		if te.RowsTotal > 0 {
			f.RowsTotal = te.RowsTotal
		}
		er.tableUS[te.Name] = te.DurationMS * 1000
		if m != nil && te.BytesWritten > 0 {
			m.BytesWritten.With(p.name, te.Name).Add(float64(te.BytesWritten))
		}
		if m != nil && (te.FilesAdded > 0 || te.FilesRemoved > 0) {
			m.TableFilesAdded.With(p.name, te.Name).Add(float64(te.FilesAdded))
			m.TableFilesRemoved.With(p.name, te.Name).Add(float64(te.FilesRemoved))
		}
		if te.Committed && te.Version > 0 {
			f.Versions = append(f.Versions, te.Version)
		}
		if te.Recomputed {
			f.Recomputed = true
			f.RowsComputed += int64(te.RowsComputed)
			u.Recomputed = appendNew(u.Recomputed, te.Name)
		}
		for _, x := range te.Expectations {
			j := slices.IndexFunc(f.Expectations, func(e Expectation) bool { return e.Name == x.Name })
			if j < 0 {
				f.Expectations = append(f.Expectations, Expectation{Name: x.Name, Policy: x.Policy, Rule: p.info.Table(te.Name).rule(x.Name)})
				j = len(f.Expectations) - 1
			}
			f.Expectations[j].Passed += x.Passed
			f.Expectations[j].Failed += x.Failed
			f.Expectations[j].Dropped += x.Dropped
			u.Expectations.Passed += x.Passed
			u.Expectations.Failed += x.Failed
			if m != nil {
				m.ExpectationPassed.With(p.name, te.Name, x.Name).Add(float64(x.Passed))
				m.ExpectationFailed.With(p.name, te.Name, x.Name).Add(float64(x.Failed))
				m.ExpectationDropped.With(p.name, te.Name, x.Name).Add(float64(x.Dropped))
			}
		}
		// The table counts the rows it kept out once each; the rules each
		// count every row they rejected, so adding those up would make a
		// row that broke two rules look like two rows kept out.
		f.Dropped += te.Dropped
		u.Expectations.Dropped += te.Dropped
		if len(te.Gates) > 0 {
			f.Gates = gatesOf(te.Gates)
		}
		u.Rows += int64(te.Rows)
		u.RowsAdded += te.Added
		u.RowsRemoved += te.Removed
		p.tableRows[te.Name] += int64(te.Rows)
		if te.Rows > 0 {
			er.tables = append(er.tables, te.Name)
		}
		if m != nil {
			m.RowsWritten.With(p.name, te.Name, "added").Add(float64(te.Added))
			m.RowsWritten.With(p.name, te.Name, "removed").Add(float64(te.Removed))
		}
	}
	u.Checks = summarize(u.Flows)
	// Operators and per-flow timings.
	for i := range u.Flows {
		f := &u.Flows[i]
		if f.State != FlowFailed {
			f.State, f.Stage = FlowCompleted, ""
		}
		var read int64
		for j := range f.Operators {
			op := &f.Operators[j]
			if op.Node == nil {
				continue
			}
			if t := ur.nodes[*op.Node]; t != nil {
				op.RowsIn, op.RowsOut, op.StateBytes = t.rowsIn, t.rowsOut, t.stateBytes
				op.StateRows, op.StateRowsUpdated, op.StateRowsRemoved = t.stateRows, t.stateUpdated, t.stateRemoved
				op.StateRowsExpired, op.LateRows = t.stateExpired, t.late
				op.StateCommitNS = t.stateCommitNS
				op.TimeNS, op.TimeUS, op.TimeMS, op.Origin = t.ns, t.ns/1000, t.ns/1_000_000, t.origin
				if op.Kind == "scan" {
					read += op.RowsOut
				}
			}
		}
		if m != nil && read > f.RowsRead {
			m.RowsRead.With(p.name, f.Table).Add(float64(read - f.RowsRead))
		}
		f.RowsRead = read
	}
	u.FlowsDone = len(u.Flows)
}

// Include retries from failed attempts. A skip only takes effect when
// the epoch commits, so a replay cannot count the same loss twice.
func (update *updateRec) readSources(pipe *pipeRec, event engine.Event, metrics *Metrics) {
	for _, source := range event.Sources {
		if event.Type != engine.EventEpochCommitted && source.Retries == 0 {
			continue
		}
		total := update.sources[source.Name]
		if total == nil {
			total = &SourceRead{Name: source.Name}
			update.sources[source.Name] = total
			update.order = append(update.order, source.Name)
		}
		total.Retries += source.Retries
		if metrics != nil && source.Retries > 0 {
			metrics.SourceRetries.With(pipe.name, source.Name).Add(float64(source.Retries))
		}
		if event.Type != engine.EventEpochCommitted {
			continue
		}
		total.SkippedRecords += source.SkippedRecords
		total.SkippedSegments += source.SkippedSegments
		total.SkippedFiles += source.SkippedFiles
		if metrics != nil {
			add := func(unit string, count int64) {
				if count > 0 {
					metrics.SourceSkipped.With(pipe.name, source.Name, unit).Add(float64(count))
				}
			}
			add("record", source.SkippedRecords)
			add("segment", source.SkippedSegments)
			add("file", source.SkippedFiles)
		}
		total.Rows += source.Rows
		total.Bytes += source.Bytes
		total.ReadNS += source.ReadNS
		if off := DescribeOffset(source.To); off != "" {
			total.Offset = off
		}
		update.u.BytesRead += source.Bytes
		if metrics != nil {
			if source.Rows > 0 {
				metrics.SourceRowsRead.With(pipe.name, source.Name).Add(float64(source.Rows))
			}
			if source.Bytes > 0 {
				metrics.SourceBytesRead.With(pipe.name, source.Name).Add(float64(source.Bytes))
			}
			if source.ReadNS > 0 {
				metrics.SourceRead.With(pipe.name, source.Name).Observe(float64(source.ReadNS) / 1e9)
			}
		}
	}
}

// addProcess folds the process metrics of a committed epoch into the
// update's totals. An event log written before process metrics existed
// carries none, and then Update.Process stays null.
func (update *updateRec) addProcess(pipe *pipeRec, epochEvent engine.Event, metrics *Metrics) {
	epochMetrics := epochEvent.Metrics
	if epochMetrics == nil {
		return
	}
	update.seen = true
	stats := &update.proc
	stats.HeapBytes, stats.MappedBytes, stats.Goroutines = epochMetrics.HeapBytes, epochMetrics.MappedBytes, epochMetrics.Goroutines
	stats.PeakHeapBytes = max(stats.PeakHeapBytes, epochMetrics.HeapBytes)
	stats.AllocBytes += epochMetrics.AllocBytes
	stats.AllocObjects += epochMetrics.AllocObjects
	stats.GCCycles += epochMetrics.GCCycles
	stats.GCPauseNS += epochMetrics.GCPauseNS
	stats.CPUSeconds += epochMetrics.CPUSeconds
	stats.InputRows += epochMetrics.InputRows
	stats.EpochNS += epochMetrics.EpochNS
	if epochMetrics.TriggerNS > 0 {
		stats.TriggerNS += epochMetrics.TriggerNS
		stats.triggeredRows += epochMetrics.InputRows
	}
	stats.InputRowsPerSec = perSecond(stats.triggeredRows, stats.TriggerNS)
	stats.ProcessedRowsPerSec = perSecond(stats.InputRows, stats.EpochNS)
	if metrics != nil {
		metrics.EpochInputRate.With(pipe.name).Set(epochMetrics.InputRowsPerSec)
		metrics.EpochProcessedRate.With(pipe.name).Set(epochMetrics.ProcessedRowsPerSec)
		metrics.EpochAllocBytes.With(pipe.name).Add(float64(epochMetrics.AllocBytes))
		metrics.EpochGCPause.With(pipe.name).Add(float64(epochMetrics.GCPauseNS) / 1e9)
		metrics.EpochCPU.With(pipe.name).Add(epochMetrics.CPUSeconds)
		metrics.EpochHeapBytes.With(pipe.name).Set(float64(epochMetrics.HeapBytes))
	}
}

// perSecond is rows over nanos nanoseconds, in rows a second; 0 when no
// time passed.
func perSecond(rows, nanos int64) float64 {
	if nanos <= 0 {
		return 0
	}
	return float64(rows) / (float64(nanos) / 1e9)
}

// sourceReads returns the update's per-source totals, in the order the
// sources first reported a read.
func (update *updateRec) sourceReads() []SourceRead {
	out := make([]SourceRead, 0, len(update.order))
	for _, name := range update.order {
		sourceRead := *update.sources[name]
		if sourceRead.ReadNS > 0 {
			sourceRead.RowsPerSec = float64(sourceRead.Rows) / (float64(sourceRead.ReadNS) / 1e9)
		}
		out = append(out, sourceRead)
	}
	return out
}

// finish ends the open update of p.
func (r *Recorder) finish(p *pipeRec, state UpdateState) {
	ur := p.cur
	p.cur = nil
	u := &ur.u
	ended := r.stamp()
	now := r.now().UTC()
	u.State = state
	u.Ended = &ended
	start := u.Queued
	if u.Started != nil {
		start = *u.Started
	}
	u.DurationMS = ended.Sub(start).Milliseconds()
	u.ElapsedMS = 0
	for i := range u.Flows {
		f := &u.Flows[i]
		f.Stage = ""
		switch {
		case f.State == FlowRunning && state == UpdateFailed:
			f.State = FlowFailed
		case f.State == FlowRunning || f.State == FlowQueued:
			f.State = FlowSkipped
		}
	}
	u.FlowsDone = 0
	for _, f := range u.Flows {
		if f.State == FlowCompleted || f.State == FlowFailed {
			u.FlowsDone++
		}
	}
	u.Progress = 1
	u.Sources = ur.sourceReads()
	if ur.seen {
		proc := ur.proc
		u.Process = &proc
	}
	ur.decide()
	ur.timeline()
	u.Spans = ur.spans()

	// A run that did nothing (a poll with no new data) is not an update
	// worth keeping, unless someone asked for it, the service started, or
	// it ended badly. Its id is not given out again: its events carry it.
	noop := state == UpdateCompleted && len(u.Epochs) == 0 && !u.FullRefresh &&
		u.Cause != CauseManual && u.Cause != CauseFullRefresh && u.Cause != CauseOnce && u.Cause != CauseStartup &&
		len(u.SchemaChanges) == 0
	if state == UpdateWaiting && len(p.history) > 0 {
		last := p.history[len(p.history)-1]
		noop = last.State == UpdateWaiting && last.Message == u.Message && u.Cause != CauseManual
	}
	if noop {
		sum := u.Summary()
		r.publish("update", func(int64) any { return sum })
		return
	}
	done := *u
	p.history = append(p.history, &done)
	// Drop what is over the limit, then what is past the retention (the
	// update just finished always stays).
	cut := max(len(p.history)-r.limit, 0)
	for cut < len(p.history)-1 && r.expired(p.history[cut], now) {
		cut++
	}
	var expired []int64
	for _, old := range p.history[:cut] {
		expired = append(expired, old.ID)
	}
	p.history = slices.Delete(p.history, 0, cut)
	if m := r.metrics; m != nil {
		m.Updates.With(p.name, u.Cause, string(state)).Inc()
		m.UpdateDuration.With(p.name, u.Cause).Observe(float64(u.DurationMS) / 1000)
	}
	r.publishUpdate(ur)
	if r.persist != "" {
		r.save(&done, expired, p.logAt)
	}
}

// expired reports whether u is older than the retention.
func (r *Recorder) expired(u *Update, now time.Time) bool {
	return r.keepFor > 0 && u.Ended != nil && now.Sub(*u.Ended) > r.keepFor
}

// decide marks the tables a full refresh rebuilt as recomputed (the
// engine decides every table of every update; a full refresh is not a
// recompute by difference, but the table was computed again from the
// start).
func (ur *updateRec) decide() {
	u := &ur.u
	for i := range u.Flows {
		f := &u.Flows[i]
		if f.Decision != nil && f.Decision.Kind == string(engine.DecisionFullRefresh) {
			f.Recomputed = true
			u.Recomputed = appendNew(u.Recomputed, f.Table)
		}
	}
}

// timeline sets each flow's start, duration and stages from the epochs.
func (ur *updateRec) timeline() {
	u := &ur.u
	if u.Started == nil {
		return
	}
	t0 := *u.Started
	ms := func(t time.Time) int64 { return max(t.Sub(t0).Milliseconds(), 0) }
	for i := range u.Flows {
		f := &u.Flows[i]
		f.Stages = []Stage{}
		var first time.Time
		dur := ur.elided.flowMS[f.Table] // the epochs not kept: no stages
		for _, e := range ur.epochs {
			if e.started.IsZero() || e.committed.IsZero() {
				continue
			}
			if starts := e.stageLayout(); starts != nil {
				// The engine's stages; the write stage is the table's
				// own commit when it wrote.
				for i, st := range e.stages {
					us := st.DurationUS
					if w, ok := e.tableUS[f.Table]; ok && st.Name == "write" && w > 0 && w < us {
						us = w
					}
					if first.IsZero() {
						first = starts[i]
					}
					f.Stages = append(f.Stages, Stage{Name: st.Name, StartMS: ms(starts[i]), DurationMS: us / 1000, DurationUS: us})
					dur += us / 1000
				}
				continue
			}
			if first.IsZero() {
				first = e.started
				f.Stages = append(f.Stages, Stage{Name: "plan", StartMS: ms(e.planStart), DurationMS: e.planned.Sub(e.planStart).Milliseconds()})
			}
			dur += e.committed.Sub(e.started).Milliseconds()
			f.Stages = append(f.Stages, Stage{Name: "run", StartMS: ms(e.started), DurationMS: e.committed.Sub(e.started).Milliseconds()})
		}
		if !first.IsZero() {
			f.StartMS = ms(first)
			f.DurationMS = dur
		}
		if f.State == FlowCompleted || f.State == FlowFailed {
			f.Progress = 1
		}
	}
}

// spans builds the timeline tree of the update.
func (ur *updateRec) spans() []Span {
	u := &ur.u
	if u.Started == nil {
		return nil
	}
	t0 := *u.Started
	ms := func(t time.Time) int64 { return max(t.Sub(t0).Milliseconds(), 0) }
	end := t0.Add(time.Duration(u.DurationMS) * time.Millisecond)
	if u.Ended != nil {
		end = *u.Ended
	}
	spans := []Span{{ID: 0, Parent: -1, Kind: "update", Name: fmt.Sprintf("update %d", u.ID), DurationMS: end.Sub(t0).Milliseconds(), State: string(u.State)}}
	add := func(s Span) int {
		s.ID = len(spans)
		spans = append(spans, s)
		return s.ID
	}
	for i, e := range ur.epochs {
		if i == keepEpochs && ur.elided.n > 0 {
			x := ur.elided
			state := "completed"
			if x.failed {
				state = "failed"
			}
			add(Span{Parent: 0, Kind: "epoch", Name: fmt.Sprintf("%d epochs not shown (%d to %d)", x.n, x.from, x.to),
				StartMS: ms(x.start), DurationMS: x.end.Sub(x.start).Milliseconds(), State: state,
				Attrs: map[string]string{"elided": fmt.Sprint(x.n), "from_epoch": fmt.Sprint(x.from), "to_epoch": fmt.Sprint(x.to)}})
		}
		stop := e.committed
		if stop.IsZero() {
			stop = end
		}
		state := "completed"
		switch {
		case e.failed:
			state = "failed"
		case e.committed.IsZero():
			state = string(u.State)
		}
		name := fmt.Sprintf("epoch %d", e.epoch)
		if e.cause != "" {
			name += " (" + e.cause + ")"
		}
		ep := add(Span{Parent: 0, Kind: "epoch", Name: name, Epoch: e.epoch, StartMS: ms(e.planStart), DurationMS: stop.Sub(e.planStart).Milliseconds(), State: state})
		if starts := e.stageLayout(); starts != nil {
			ur.stageSpans(e, starts, ep, state, ms, add)
			continue
		}
		add(Span{Parent: ep, Kind: "stage", Name: "plan", Epoch: e.epoch, StartMS: ms(e.planStart), DurationMS: e.planned.Sub(e.planStart).Milliseconds()})
		if e.started.IsZero() {
			continue
		}
		run := add(Span{Parent: ep, Kind: "stage", Name: "run", Epoch: e.epoch, StartMS: ms(e.started), DurationMS: stop.Sub(e.started).Milliseconds(), State: state})
		for _, f := range u.Flows {
			wrote := slices.Contains(e.tables, f.Table)
			add(Span{Parent: run, Kind: "flow", Name: f.Table, Table: f.Table, Epoch: e.epoch, StartMS: ms(e.started),
				DurationMS: stop.Sub(e.started).Milliseconds(), State: state, Attrs: map[string]string{"wrote": fmt.Sprint(wrote)}})
		}
	}
	return spans
}

// stageSpans adds the spans of an epoch the engine reported stages for:
// one span per stage, and one per flow (from the read stage to the end of
// the table's commit) with a span per operator under it.
func (ur *updateRec) stageSpans(e *epochRec, starts []time.Time, ep int, state string, ms func(time.Time) int64, add func(Span) int) {
	end := func(i int) time.Time {
		return starts[i].Add(time.Duration(e.stages[i].DurationUS) * time.Microsecond)
	}
	for i, st := range e.stages {
		add(Span{Parent: ep, Kind: "stage", Name: st.Name, Epoch: e.epoch, StartMS: ms(starts[i]),
			DurationMS: st.DurationUS / 1000, DurationUS: st.DurationUS})
	}
	at := func(name string, fallback time.Time) time.Time {
		if i := e.stage(name); i >= 0 {
			return starts[i]
		}
		return fallback
	}
	read := at("read", starts[0])
	compute := at("compute", read)
	nodes := map[int]engine.NodeEvent{}
	for _, n := range e.nodes {
		nodes[n.ID] = n
	}
	for _, f := range ur.u.Flows {
		stop := at("write", compute)
		if i := e.stage("write"); i >= 0 {
			if w, ok := e.tableUS[f.Table]; ok && w > 0 {
				stop = starts[i].Add(time.Duration(w) * time.Microsecond)
			} else if i > 0 {
				stop = end(i - 1)
			}
		}
		us := stop.Sub(read).Microseconds()
		wrote := slices.Contains(e.tables, f.Table)
		fs := add(Span{Parent: ep, Kind: "flow", Name: f.Table, Table: f.Table, Epoch: e.epoch, StartMS: ms(read),
			DurationMS: us / 1000, DurationUS: us, State: state, Attrs: map[string]string{"wrote": fmt.Sprint(wrote)}})
		for _, op := range f.Operators {
			if op.Node == nil {
				continue
			}
			n, ok := nodes[*op.Node]
			if !ok {
				continue
			}
			start := compute
			if op.Kind == "scan" {
				start = read
			}
			node := *op.Node
			nns := nodeNS(n)
			attrs := map[string]string{"rows_in": fmt.Sprint(n.RowsIn), "rows_out": fmt.Sprint(n.Rows)}
			if n.StateBytes > 0 {
				attrs["state_bytes"] = fmt.Sprint(n.StateBytes)
			}
			if n.StateRows > 0 {
				attrs["state_rows"] = fmt.Sprint(n.StateRows)
				attrs["state_rows_updated"] = fmt.Sprint(n.StateRowsUpdated)
				attrs["state_rows_removed"] = fmt.Sprint(n.StateRowsRemoved)
			}
			if n.StateRowsExpired > 0 {
				attrs["state_rows_expired"] = fmt.Sprint(n.StateRowsExpired)
			}
			if n.LateRows > 0 {
				attrs["late_rows"] = fmt.Sprint(n.LateRows)
			}
			if n.Origin != "" {
				attrs["origin"] = string(n.Origin)
			}
			add(Span{Parent: fs, Kind: "operator", Name: op.Label, Table: f.Table, Node: &node, Epoch: e.epoch,
				StartMS: ms(start), DurationMS: nns / 1_000_000, DurationUS: nns / 1000, DurationNS: nns, Attrs: attrs})
		}
	}
}

// nodeNS is a node's time in nanoseconds, from the most precise field the
// engine filled in.
func nodeNS(n engine.NodeEvent) int64 {
	switch {
	case n.DurationNS > 0:
		return n.DurationNS
	case n.DurationUS > 0:
		return n.DurationUS * 1000
	}
	return n.DurationMS * 1_000_000
}

// event converts and publishes an engine event and keeps it with the update.
func (r *Recorder) event(p *pipeRec, ur *updateRec, ev engine.Event) {
	oe := Event{Time: ev.Time.UTC(), Pipeline: ev.Pipeline, UpdateID: ur.u.ID, Type: string(ev.Type), Level: levelOf(ev.Type),
		Epoch: ev.Epoch, Attempt: ev.Attempt, DurationMS: ev.DurationMS, Table: ev.Table, Source: ev.Source,
		Decision: string(ev.Decision), Cause: ev.Cause, Changes: ev.Changes, Message: ev.Message,
		Error: ev.Error, ErrorKind: ev.ErrorKind, Actor: ev.Actor}
	for _, t := range ev.Tables {
		oe.Rows += int64(t.Rows)
	}
	r.publish("event", func(seq int64) any { oe.Seq = seq; return oe })
	var dropped bool
	if ur.u.Events, dropped = keepFirstLast(ur.u.Events, oe, keepEvents); dropped {
		ur.u.EventsElided++
	}
}

// ServiceEvent records an event of the service itself (update_queued,
// paused, resumed, update_canceled ...).
func (r *Recorder) ServiceEvent(pipeline, typ, level, msg string) {
	r.ActionEvent(pipeline, "", typ, level, msg)
}

// ActionEvent records an event of the service that someone asked for:
// actor names who, such as the name of the API token used to pause the
// pipeline. An empty actor is the service acting on its own, as
// ServiceEvent records.
func (recorder *Recorder) ActionEvent(pipeline, actor, kind, level, message string) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	event := Event{Time: recorder.now().UTC(), Pipeline: pipeline, Type: kind, Level: level, Message: message, Actor: actor}
	if pipe, ok := recorder.pipes[pipeline]; ok && pipe.cur != nil {
		event.UpdateID = pipe.cur.u.ID
	}
	recorder.publish("event", func(seq int64) any { event.Seq = seq; return event })
}

// failureKind is the label for a failure counter: the kind the engine
// gave, or "other" when an older engine gave none.
func failureKind(kind string) string {
	if kind == "" {
		return engine.ErrorKindOther
	}
	return kind
}

func levelOf(t engine.EventType) string {
	switch t {
	case engine.EventEpochFailed, engine.EventRunFailed:
		return "error"
	case engine.EventBudgetFailed:
		return "error"
	case engine.EventEpochRetry, engine.EventBudgetWarned, engine.EventBudgetThrottled, engine.EventBudgetPaused, engine.EventGatePaused:
		return "warn"
	case engine.EventEpochSkipped, engine.EventEpochStarted, engine.EventEpochPlanned, engine.EventBudgetUsage:
		return "debug"
	}
	return "info"
}

// view returns a copy of an open update with the running values set.
func (r *Recorder) view(ur *updateRec) Update {
	u := ur.u
	u.Flows = slices.Clone(u.Flows)
	for i := range u.Flows {
		f := &u.Flows[i]
		// The slices the recorder changes in place.
		f.Operators = slices.Clone(f.Operators)
		f.Expectations = slices.Clone(f.Expectations)
		f.SchemaChanges = slices.Clone(f.SchemaChanges)
		f.Versions = slices.Clone(f.Versions)
	}
	u.Events = slices.Clone(u.Events)
	u.Sources = ur.sourceReads()
	if ur.seen {
		proc := ur.proc
		u.Process = &proc
	}
	if !u.State.Done() {
		start := u.Queued
		if u.Started != nil {
			start = *u.Started
		}
		u.ElapsedMS = r.now().Sub(start).Milliseconds()
		u.DurationMS = u.ElapsedMS
		if u.FlowsTotal > 0 {
			u.Progress = float64(u.FlowsDone) / float64(u.FlowsTotal)
		}
		ur2 := *ur
		ur2.u = u
		ur2.timeline()
		u.Spans = ur2.spans()
		u.Flows = ur2.u.Flows
		if u.State == UpdateRunning {
			for i := range u.Flows {
				if u.Flows[i].State == FlowRunning && u.Flows[i].Stage == "" {
					u.Flows[i].Stage = "run"
				}
			}
		}
	}
	return u
}

func (r *Recorder) publishUpdate(ur *updateRec) {
	sum := r.summary(ur)
	r.publish("update", func(int64) any { return sum })
}

// summary returns the summary of an update (open or finished) with the
// running values set, without building its flows' timeline or spans.
func (r *Recorder) summary(ur *updateRec) Update {
	u := ur.u.Summary()
	u.Epochs = slices.Clone(u.Epochs)
	u.Recomputed = slices.Clone(u.Recomputed)
	u.SchemaChanges = slices.Clone(u.SchemaChanges)
	u.Sources = ur.sourceReads()
	if ur.seen {
		proc := ur.proc
		u.Process = &proc
	}
	if !u.State.Done() {
		start := u.Queued
		if u.Started != nil {
			start = *u.Started
		}
		u.ElapsedMS = r.now().Sub(start).Milliseconds()
		u.DurationMS = u.ElapsedMS
		if u.FlowsTotal > 0 {
			u.Progress = float64(u.FlowsDone) / float64(u.FlowsTotal)
		}
	}
	return u
}

// CurrentSummary returns the summary of the open update of a pipeline:
// Current without flows, spans and events, and much cheaper.
func (r *Recorder) CurrentSummary(pipeline string) (Update, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pipes[pipeline]
	if !ok || p.cur == nil {
		return Update{}, false
	}
	return r.summary(p.cur), true
}

// Current returns the open (queued or running) update of a pipeline.
func (r *Recorder) Current(pipeline string) (Update, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pipes[pipeline]
	if !ok || p.cur == nil {
		return Update{}, false
	}
	return r.view(p.cur), true
}

// Last returns the last finished update of a pipeline.
func (r *Recorder) Last(pipeline string) (Update, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pipes[pipeline]
	if !ok || len(p.history) == 0 {
		return Update{}, false
	}
	return *p.history[len(p.history)-1], true
}

// Update returns one update, open or finished, with its detail.
func (r *Recorder) Update(pipeline string, id int64) (Update, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pipes[pipeline]
	if !ok {
		return Update{}, false
	}
	if p.cur != nil && p.cur.u.ID == id {
		return r.view(p.cur), true
	}
	for _, u := range p.history {
		if u.ID == id {
			return *u, true
		}
	}
	return Update{}, false
}

// Updates returns update summaries, newest first: the open one, then the
// finished ones, those with an id below before (0: no bound), at most
// limit.
func (r *Recorder) Updates(pipeline string, before int64, limit int) []Update {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := []Update{}
	p, ok := r.pipes[pipeline]
	if !ok {
		return out
	}
	if p.cur != nil && (before == 0 || p.cur.u.ID < before) {
		out = append(out, r.summary(p.cur))
	}
	for i := len(p.history) - 1; i >= 0 && len(out) < limit; i-- {
		if u := p.history[i]; before == 0 || u.ID < before {
			out = append(out, u.Summary())
		}
	}
	return out
}

// History returns the finished updates of a pipeline, oldest first, with
// detail. Callers must not modify them.
func (r *Recorder) History(pipeline string) []*Update {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.pipes[pipeline]; ok {
		return slices.Clone(p.history)
	}
	return nil
}

// TableRows returns the changes written per table since the recorder
// started.
func (r *Recorder) TableRows(pipeline string) map[string]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int64{}
	if p, ok := r.pipes[pipeline]; ok {
		for k, v := range p.tableRows {
			out[k] = v
		}
	}
	return out
}

// Finished returns the finished updates of all pipelines that ended inside
// the window, newest first, at most window.Limit of them. more is true when
// more updates matched than the limit let through.
func (r *Recorder) Finished(window FinishedWindow) (updates []Update, more bool) {
	r.mu.Lock()
	all := []Update{}
	for _, pipe := range r.pipes {
		for _, update := range pipe.history {
			if update.Ended == nil {
				continue
			}
			if !window.Since.IsZero() && update.Ended.Before(window.Since) {
				continue
			}
			if !window.Before.IsZero() && !update.Ended.Before(window.Before) {
				continue
			}
			all = append(all, update.Summary())
		}
	}
	r.mu.Unlock()
	slices.SortFunc(all, func(first, second Update) int { return second.Ended.Compare(*first.Ended) })
	if len(all) > window.Limit {
		return all[:max(window.Limit, 0)], true
	}
	return all, false
}

// ---- persistence ----

func (r *Recorder) bucket(ctx context.Context, pipeline string) (storage.Bucket, error) {
	if r.root == nil {
		if r.opener != nil {
			ctx = storage.WithOpener(ctx, r.opener)
		}
		root, err := storage.Open(ctx, r.persist)
		if err != nil {
			return nil, err
		}
		r.root = root
	}
	return storage.Sub(r.root, pipeline+"/updates")
}

// save writes a finished update and deletes the expired ones (called with
// r.mu held).
//
// Exactly-once does not depend on the history, so a record is not made
// durable on its own, which costs two full flushes of the drive (about 8 ms
// on macOS). It is an ordered write of a sync group that is never flushed:
// a plain fsync and a write barrier. The record is whole before its name
// appears, and it becomes durable with the next full flush of the drive,
// such as the commit of the engine's next epoch. A power loss before then
// can lose the records written since the last full flush (they are absent,
// not torn); a crash of the process loses nothing. Where fsync is durable
// (not macOS), the record is durable when save returns, as before.
func (r *Recorder) save(u *Update, expired []int64, position engine.EventPosition) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b, err := r.bucket(ctx, u.Pipeline)
	if err != nil {
		r.log.Warn("observe: save update", "pipeline", u.Pipeline, "update_id", u.ID, "error", err)
		return
	}
	if err := b.Put(r.sync.Ordered(ctx), fmt.Sprintf("%020d.json", u.ID), bytes.NewReader(mustJSON(masking.Strings(*u, r.mask)))); err != nil {
		r.log.Warn("observe: save update", "pipeline", u.Pipeline, "update_id", u.ID, "error", err)
	}
	// The position goes in after the update, so a crash between the two
	// leaves a position that names an older update. Load sees that it
	// does not match and falls back to following the log from its end,
	// which repeats nothing.
	if position.Key != "" {
		stored := logPosition{Version: 1, UpdateID: u.ID, Key: position.Key, Line: position.Line}
		if err := b.Put(r.sync.Ordered(ctx), positionKey, bytes.NewReader(mustJSON(stored))); err != nil {
			r.log.Warn("observe: save event-log position", "pipeline", u.Pipeline, "error", err)
		}
	}
	// The expired updates are already out of the history, so nothing
	// comes back to them: a delete skipped here leaves its file behind
	// for good, and the stored history grows without end. Neither a
	// failed write nor one failed delete takes the others with it.
	for _, id := range expired {
		if err := b.Delete(ctx, fmt.Sprintf("%020d.json", id)); err != nil {
			r.log.Warn("observe: delete expired update", "pipeline", u.Pipeline, "update_id", id, "error", err)
		}
	}
}

// Load reads the persisted history of the named pipelines (with Persist).
// Update ids continue after the largest one found.
func (r *Recorder) Load(ctx context.Context, pipelines ...string) error {
	if r.persist == "" {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, name := range pipelines {
		b, err := r.bucket(ctx, name)
		if err != nil {
			return fmt.Errorf("observe: load history of %s: %w", name, err)
		}
		var keys []string
		for info, err := range b.List(ctx, "") {
			if err != nil {
				return fmt.Errorf("observe: load history of %s: %w", name, err)
			}
			if isUpdateKey(info.Key) {
				keys = append(keys, info.Key)
			}
		}
		if len(keys) > r.limit {
			keys = keys[len(keys)-r.limit:]
		}
		p := r.pipe(name)
		var loaded []*Update
		for _, k := range keys {
			data, err := readAll(ctx, b, k)
			if err != nil {
				return fmt.Errorf("observe: load history of %s: %w", name, err)
			}
			var u Update
			if err := json.Unmarshal(data, &u); err != nil {
				r.log.Warn("observe: skip unreadable update", "pipeline", name, "key", k, "error", err)
				continue
			}
			if u.Sources == nil {
				// Written before updates recorded their sources: an
				// empty list, never null, so readers need no special case.
				u.Sources = []SourceRead{}
			}
			p.nextID = max(p.nextID, u.ID+1)
			if r.expired(&u, r.now()) {
				if err := b.Delete(ctx, k); err != nil {
					r.log.Warn("observe: delete expired update", "pipeline", name, "key", k, "error", err)
				}
				continue
			}
			loaded = append(loaded, &u)
		}
		p.history = append(loaded, p.history...)
		p.resume = r.resumeFrom(ctx, b, p)
	}
	return nil
}

// positionKey holds how far the stored history has read the event log,
// next to the updates it was built from.
const positionKey = "position.json"

// logPosition is the content of positionKey: the update the history ends
// with, and where in the event log the event that ended it stood.
type logPosition struct {
	Version  int    `json:"version"`
	UpdateID int64  `json:"update_id"`
	Key      string `json:"key"`
	Line     int    `json:"line"`
}

// isUpdateKey reports whether a key under updates/ holds an update: the
// id, 20 digits, and .json. It keeps position.json and anything else
// stored beside them out of the history.
func isUpdateKey(key string) bool {
	stem, isJSON := strings.CutSuffix(key, ".json")
	if !isJSON || len(stem) != 20 {
		return false
	}
	for _, digit := range stem {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}

// resumeFrom works out where the pipeline's event log must be read from
// for the loaded history to carry on without a gap and without recording
// an update twice.
func (recorder *Recorder) resumeFrom(ctx context.Context, bucket storage.Bucket, pipe *pipeRec) ResumePoint {
	if len(pipe.history) == 0 {
		return ResumePoint{Mode: ResumeFromStart}
	}
	newest := pipe.history[len(pipe.history)-1].ID
	data, err := readAll(ctx, bucket, positionKey)
	if err != nil {
		if !errors.Is(err, storage.ErrNotExist) {
			recorder.log.Warn("observe: read event-log position", "pipeline", pipe.name, "error", err)
		}
		return ResumePoint{Mode: ResumeFromEnd}
	}
	var pos logPosition
	if err := json.Unmarshal(data, &pos); err != nil || pos.Version != 1 || pos.Key == "" {
		recorder.log.Warn("observe: unreadable event-log position", "pipeline", pipe.name, "error", err)
		return ResumePoint{Mode: ResumeFromEnd}
	}
	if pos.UpdateID != newest {
		// The position is from another update than the one the history
		// ends with: reading from it would build an update the history
		// already holds.
		return ResumePoint{Mode: ResumeFromEnd}
	}
	return ResumePoint{Mode: ResumeFromPosition, Position: engine.EventPosition{Key: pos.Key, Line: pos.Line}}
}

// Resume returns where a pipeline's event log must be read from to carry
// on the history the recorder holds. A pipeline the recorder knows
// nothing about starts at the beginning of its log.
func (recorder *Recorder) Resume(pipeline string) ResumePoint {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if known, isKnown := recorder.pipes[pipeline]; isKnown && known.resume.Mode != "" {
		return known.resume
	}
	return ResumePoint{Mode: ResumeFromStart}
}

// CloseInterrupted ends updates left open in the named pipelines.
// With no names it covers every pipeline during service startup. A process
// that died in the middle of an update wrote no run_completed, so without
// this the dashboard would show an update that runs for ever. Call it
// once, after the log has been read for the first time and before any new
// update starts.
func (recorder *Recorder) CloseInterrupted(message string, names ...string) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	for name, pipe := range recorder.pipes {
		if pipe.cur == nil || (len(names) > 0 && !slices.Contains(names, name)) {
			continue
		}
		pipe.cur.u.Message = message
		// The update ended with the process that was writing it; the
		// last event it wrote is the last thing known about it.
		recorder.eventTime = pipe.seen
		recorder.finish(pipe, UpdateCanceled)
		recorder.eventTime = time.Time{}
	}
}

func mustJSON(v any) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		data, _ = json.Marshal(map[string]string{"error": err.Error()})
	}
	return data
}

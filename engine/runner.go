package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/ingeststats"
	"github.com/uhstray-io/stream/internal/memstat"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// permanentError marks an error that a retry cannot fix.
type permanentError struct{ err error }

func (p *permanentError) Error() string { return p.err.Error() }
func (p *permanentError) Unwrap() error { return p.err }

// permanent marks err as not retryable. It returns nil for nil.
func permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

// retryable reports whether trying again may succeed. Errors from user
// data, a refused gate and plan mismatches are deterministic, so they are
// not retried, and
// neither is a failed device sync: a retry of that would report success
// for data the kernel has already dropped (storage.ErrSyncFailed).
func retryable(err error) bool {
	var pe *permanentError
	var ee *dataflow.ExpectationError
	var ge *dataflow.GateError
	var we *waitingError
	switch {
	case errors.As(err, &pe),
		errors.As(err, &we),
		errors.As(err, &ee),
		errors.As(err, &ge),
		errors.Is(err, dataflow.ErrNotAppendOnly),
		errors.Is(err, dataflow.ErrSnapshotMismatch),
		errors.Is(err, dataflow.ErrOverflow),
		errors.Is(err, storage.ErrSyncFailed),
		errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded):
		return false
	}
	return true
}

// guard runs f and turns a panic into an error that is not retried, with
// the stack in its message (and so in the event log). Graph.Exec recovers
// panics in operators itself; guard covers the other places where user code
// runs: sources, sinks, the row encoding in table commits, and state
// snapshots. A panic fails its pipeline, never the process.
//
// It also marks whatever f returns with the step it failed in (see
// stepKind), so the event log can count failures by cause.
func guard(what string, f func() error) (err error) {
	kind := stepKind(what)
	defer func() {
		if p := recover(); p != nil {
			err = withKind(kind, permanent(fmt.Errorf("%s: panic: %v\n%s", what, p, debug.Stack())))
		}
	}()
	return withKind(kind, f())
}

// hookPoint names a point of the epoch protocol where tests inject crashes.
type hookPoint string

const (
	hookAfterOffsets hookPoint = "after_offsets" // the offset log is written
	hookAfterPiece   hookPoint = "after_piece"   // an epoch read in pieces: one round ran and is staged
	hookAfterExec    hookPoint = "after_exec"    // the graph ran, nothing committed
	hookAfterTables  hookPoint = "after_tables"  // tables and sinks committed
	hookAfterNodes   hookPoint = "after_nodes"   // node state files written, no manifest yet
	hookAfterState   hookPoint = "after_state"   // the state snapshot is written
	hookAfterCommit  hookPoint = "after_commit"  // the commit record is written, not yet flushed

	hookBeforeTurn        hookPoint = "before_turn"         // RunPipeline: checks done, the turn not yet taken
	hookRefreshAfterSinks hookPoint = "refresh_after_sinks" // full refresh: sinks reset
	hookRefreshAfterDrop  hookPoint = "refresh_after_drop"  // full refresh: tables dropped
)

// hookFunc is called at each hook point. A non-nil error fails the attempt
// as if the step had failed. Tests use it to simulate crashes.
type hookFunc func(pipeline string, point hookPoint, epoch uint64) error

// runner runs one pipeline during one Engine.Run.
type runner struct {
	e   *Engine
	def *pipelineDef
	sem chan struct{} // shared slot semaphore; nil means no limit
	// memory is the pipeline's part of the engine's memory limit, nil
	// without one (see memory.go).
	memory *pipelineMemory
	ckpt   checkpoints
	ev     *eventLog
	log    *slog.Logger

	upstreams []*runner
	caughtUp  chan struct{} // closed after the first full pass, or on exit
	caught    sync.Once
	ok        bool // the first pass succeeded; written before caughtUp closes

	// yield is the Yield of the update that runs (RunOptions), nil when
	// it has none. Only the update's own turn reads or writes it.
	yield <-chan struct{}

	// refresh is the full refresh to do before processing, nil if none.
	// refreshDone closes when it is done (at once if there is none), or on
	// exit; refreshOK is written before it closes.
	refresh     *refreshMarker
	refreshDone chan struct{}
	refreshOnce sync.Once
	refreshOK   bool

	// Set when run returns.
	result  error
	stopped bool // result is the context's error

	// Pipeline state, owned by the run goroutine.
	prog         *program               // the compiled definition
	meta         map[string]tableMeta   // dynamic tables, as of epoch
	older        map[string]bool        // the tables the epoch under way leaves with rows of an earlier definition
	recompute    *recomputePlan         // a recompute to plan next, nil if none
	superseded   uint64                 // a planned epoch that the next one replaces
	decisions    []TableChange          // the decisions of the last start
	waiting      string                 // why the pipeline waits for input
	waitLog      waitLog                // how often the same wait is written to the event log
	compileAt    map[string][]byte      // offsets to bind sources at, over the committed ones
	seen         map[string]*row.Schema // schemas read from sources without SchemaAt
	g            *dataflow.Graph
	writers      map[string]tableWriter    // by table name
	quarantine   map[string]tableWriter    // quarantine table writers, by table name
	staged       []*Staged                 // what the audit of the current attempt saw
	epoch        uint64                    // last committed epoch, 0 if none
	offsets      map[string][]byte         // end offsets of epoch
	manifest     *stateManifest            // the saved state of epoch; nil: a fresh graph is the state
	lineage      bool                      // g continues the state of manifest (deltas apply)
	kept         *stateManifest            // state of epoch that a recompute keeps tables from, when g is fresh; nil once an epoch commits
	stateProg    *program                  // the program whose graph saved manifest
	manifests    map[uint64]*stateManifest // known manifests, for pruning
	refreshCause string                    // the cause of the full refresh this start did, until its decisions are out
	refreshedAt  uint64                    // the base epoch of the last full refresh of this process, for lineage
	pending      *offsetRecord             // plan of epoch+1, once written
	// planCost is what planning pending cost, by step: plan, and
	// offset_log when this plan wrote the offset log (a plan left pending
	// by an earlier run did not). The bytes and objects are counted only
	// with MeasureAllocations.
	planCost map[string]stageCost
	// offsetLog is what writing the offset log cost in the current plan,
	// nil when the plan wrote none.
	offsetLog *stageCost
	// lastTrigger is when the last committed epoch started planning (its
	// offset record's time), zero when no epoch has committed. It is
	// how long the input of the next epoch had to arrive.
	lastTrigger time.Time
	// stateCommit is how long the last saveState took to write each node
	// it wrote, by node.
	stateCommit map[dataflow.NodeID]time.Duration
	// deltaBuffers keeps the buffers saveState encodes deltas into from
	// one epoch to the next.
	deltaBuffers bufferList
	clock        *stageClock        // the steps of the current attempt
	keptRes      *dataflow.Result   // a partial recompute: the kept tables' run over the epoch's new data
	updateFirst  uint64             // the first epoch the current update committed
	skipped      bool               // the last plan found no new data
	syncGroup    *storage.SyncGroup // the writes of the epoch being written, settled at its commit; see group
	ingestion    map[string]*ingeststats.Counts
	reads        map[string]*sourceRead // what the current epoch read from each source
	proc         *processReader         // runtime/metrics, read once at each end of an epoch
	procStart    processSample          // the reading at the start of the current epoch
	maint        *maintainer            // table maintenance, off the commit path; nil when no table is managed
	// maintTimes keeps when each table was last maintained, and last
	// dropped its old history, across the maintainers of a run's updates.
	maintTimes maintenanceTimes
	// histories is the history each table of historyDef keeps (see
	// tableHistories), worked out once per definition.
	histories  map[string]table.History
	historyDef *pipelineDef
	// contracts checks the declared data contracts before each epoch
	// commits. It is nil when no table of the pipeline declares one, so a
	// pipeline without contracts runs exactly as it did before.
	contracts *contractAudit
	// budgets folds the pipeline's per-epoch usage into window totals and
	// says what a declared limit asks for. It is nil until the first epoch
	// of the run builds it from the event log; a pipeline with no budget
	// gets an inactive one, which measures nothing.
	budgets *budget.Tracker
	// s3Start is what the pipeline had cost at the object store when the
	// current epoch began, and s3Epoch what the epoch itself cost.
	s3Start s3.Usage
	s3Epoch s3.Usage
	// budgetHeld is the breach that stopped the run from planning another
	// epoch, nil when none did. An update reports it so that the service
	// can pause the pipeline.
	budgetHeld *budget.Breach
	// gatePaused says why a gate paused the pipeline, "" when none did. The
	// runner plans no epoch while it is set (see afterCommitGates and
	// Engine.ResumeGates).
	gatePaused string
	// contractNotes are the contract records the catalog could not take
	// yet. writeContracts tries them again after each epoch.
	contractNotes []contractNote
}

// sourceRead is what one epoch read from one source.
type sourceRead struct {
	rows  int64
	bytes int64
	took  time.Duration
}

// newRunner returns a runner whose checkpoints and event log live in b,
// the pipeline's directory under the checkpoint location.
func newRunner(e *Engine, d *pipelineDef, b storage.Bucket, sem chan struct{}, runID string) *runner {
	log := e.cfg.log
	return &runner{
		e:           e,
		def:         d,
		sem:         sem,
		ckpt:        checkpoints{b},
		ev:          newEventLog(e.cfg, d.name, b, runID),
		log:         log,
		caughtUp:    make(chan struct{}),
		refreshDone: make(chan struct{}),
		proc:        newProcessReader(),
	}
}

// readSizer is implemented by a source that counts the bytes its reads
// cover. The source knows them while it reads, having already decoded its
// offsets; working them out here instead would cost another decode of both
// offsets for every epoch (see internal/readsize). A source that does not
// count them reports 0 bytes.
type readSizer interface {
	ReadBytes(fromOffset, toOffset []byte) (int64, bool)
}

// readStat records what one read of one source cost. Reads of an epoch are
// sequential, so no lock is needed.
func (run *runner) readStat(src dataflow.Source, fromOffset, toOffset []byte, batch any, took time.Duration) {
	if run.reads == nil {
		run.reads = map[string]*sourceRead{}
	}
	stat := run.reads[src.Name()]
	if stat == nil {
		stat = &sourceRead{}
		run.reads[src.Name()] = stat
	}
	if counter, ok := batch.(interface{ Len() int }); ok {
		stat.rows += int64(counter.Len())
	}
	if sizer, ok := src.Origin().(readSizer); ok {
		if byteCount, counted := sizer.ReadBytes(fromOffset, toOffset); counted {
			stat.bytes += byteCount
		}
	}
	stat.took += took
}

// Planning can decode a complete file and cache it for Read. Both stages
// share counters until the attempt commits or fails.
func (run *runner) beginIngestion() {
	run.ingestion = make(map[string]*ingeststats.Counts, len(run.g.Sources()))
	for _, source := range run.g.Sources() {
		run.ingestion[source.Name()] = new(ingeststats.Counts)
	}
}

// sourceEvents returns what the epoch read from each source, by source
// name, so that two runs of the same epoch list them the same way.
func (run *runner) sourceEvents(rec offsetRecord) []SourceEvent {
	if len(rec.Sources) == 0 {
		return nil
	}
	out := make([]SourceEvent, 0, len(rec.Sources))
	for _, name := range slices.Sorted(maps.Keys(rec.Sources)) {
		rng := rec.Sources[name]
		if run.carried(name, rng) {
			continue
		}
		event := SourceEvent{Name: name, From: rng.From, To: rng.To}
		if stat := run.reads[name]; stat != nil {
			event.Rows, event.Bytes = stat.rows, stat.bytes
			event.ReadNS = stat.took.Nanoseconds()
		}
		if counts := run.ingestion[name]; counts != nil {
			event.Retries = counts.Retries.Load()
			event.SkippedRecords = counts.Records.Load()
			event.SkippedSegments = counts.Segments.Load()
			event.SkippedFiles = counts.Files.Load()
		}
		out = append(out, event)
	}
	return out
}

// carried reports whether an epoch only carries a source's offsets: the
// running definition does not have the source (see plan).
func (run *runner) carried(name string, planned sourceRange) bool {
	if !bytes.Equal(planned.From, planned.To) || run.g == nil {
		return false
	}
	return !slices.ContainsFunc(run.g.Sources(), func(source dataflow.Source) bool { return source.Name() == name })
}

// markCaughtUp releases the pipelines that wait for this one.
func (r *runner) markCaughtUp(ok bool) {
	r.caught.Do(func() {
		r.ok = ok
		close(r.caughtUp)
	})
}

// run runs the pipeline until it completes, fails or ctx is canceled, and
// records the outcome.
func (r *runner) run(ctx context.Context) {
	if timeout := r.def.timeout; timeout > 0 && !r.def.trigger.continuous {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, timeout, &TimeoutError{Pipeline: r.def.name, Timeout: timeout})
		defer cancel()
	}
	start := time.Now()
	r.finish(ctx, start, r.loop(ctx))
	r.logSpineStats()
	// The graph may hold operator state open on disk. Nothing reads it
	// after the run, and on Windows an open file cannot be deleted, so the
	// next run of the same pipeline could not clean its scratch.
	r.replaceGraph(nil)
}

// finish records the outcome of a run (or of an update, see
// Engine.RunPipeline) that started at start and ended with err, and
// returns the pipeline's state.
func (r *runner) finish(ctx context.Context, start time.Time, err error) State {
	var we *waitingError
	waiting := errors.As(err, &we)
	if waiting {
		err = nil // a Triggered run whose input is not there yet
	}
	// An error after ctx was canceled is usually a stop, not a failure:
	// the pipeline was interrupted, and resumes from its checkpoints. An
	// error that is the pipeline's own verdict on its data is a failure
	// whenever it arrived, or a run that was already failing would look
	// like a clean shutdown.
	timeout, timedOut := errors.AsType[*TimeoutError](context.Cause(ctx))
	if timedOut && err != nil && (retryable(err) || isContextError(err)) {
		// The update ran out of time: a failure of its own, not a stop,
		// so that it is counted, retried by its policy and alerted on. An
		// error that is the pipeline's verdict on its data keeps its kind.
		err = timeout
	}
	// A drain (Engine.Drain) stops a pipeline between epochs: a stop too.
	interrupted := ctx.Err() != nil || r.draining()
	r.stopped = err != nil && interrupted && !timedOut && (retryable(err) || isContextError(err))
	r.result = err
	r.markRefreshDone(false)
	r.markCaughtUp(err == nil)

	ev := Event{DurationMS: time.Since(start).Milliseconds()}
	var state State
	switch {
	case waiting:
		ev.Type, state, ev.Message = EventRunCompleted, StateWaiting, we.reason
	case err == nil:
		ev.Type, state = EventRunCompleted, StateCompleted
	case r.stopped:
		ev.Type, state = EventRunStopped, StateStopped
	default:
		ev.Type, state = EventRunFailed, StateFailed
		ev.Error, ev.ErrorKind = err.Error(), kindOf(err)
	}
	// Table maintenance runs off the commit path, so the run waits for
	// what it started before it says it is done and writes its events.
	if r.maint != nil {
		r.maint.wait()
		r.maint.close()
	}
	if !waiting {
		r.waitLog.ended()
	}
	if waiting && r.waitLog.repeat(we.reason) {
		// The same wait as the run before: this run writes nothing, not
		// even the start event it held back (see waitLog).
		r.ev.drop()
	} else {
		r.ev.emit(ev)
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		r.ev.flush(r.eventContext(fctx))
		cancel()
	}
	r.e.setStatus(r.def, func(s *Status) {
		s.State = state
		if state == StateFailed {
			s.LastError = err
		}
	})
	return state
}

// loop is the body of run.
func (r *runner) loop(ctx context.Context) error {
	r.setState(StateWaiting)
	r.startMaintainer(ctx)
	if r.refresh != nil {
		if err := r.waitRefreshes(ctx); err != nil {
			return err
		}
	}
	// A Triggered pipeline runs after its upstreams caught up. A
	// Continuous one starts at once; a dynamic one waits (Status.Waiting)
	// until the tables it reads have a schema.
	if !r.def.trigger.continuous {
		if err := r.waitUpstreams(ctx); err != nil {
			return err
		}
	}
	if err := r.acquire(ctx); err != nil {
		return err
	}
	held := true
	defer func() {
		if held {
			r.release()
		}
	}()
	r.setState(StateRunning)
	r.ev.emit(Event{Type: EventRunStarted, Message: r.def.trigger.String()})
	for {
		if r.draining() {
			return ErrStopped
		}
		err := r.retry(ctx, 0, r.start)
		var we *waitingError
		if !errors.As(err, &we) {
			if err != nil {
				return err
			}
			break
		}
		// The input is not there yet. A Triggered run ends here; a
		// Continuous one compiles again at each poll.
		r.setWaiting(we.reason)
		if !r.def.trigger.continuous {
			return err
		}
		if err := r.pause(ctx, &held); err != nil {
			return err
		}
	}
	r.setWaiting("")
	for {
		if err := r.drain(ctx); err != nil {
			return err
		}
		r.markCaughtUp(true)
		if !r.def.trigger.continuous {
			return nil
		}
		r.setState(StateIdle)
		if err := r.pause(ctx, &held); err != nil {
			return err
		}
	}
}

// readSchemas reads the epoch's batch of every source that cannot tell
// its schema at an offset, and keeps the schema of the batch: the next
// compile binds against it.
func (r *runner) readSchemas(ctx context.Context, rec offsetRecord) error {
	if err := r.memory.admit(ctx, r.epochNeed()); err != nil {
		return err
	}
	defer r.memory.release()
	ctx = r.sharing(ctx)
	for _, src := range r.g.Sources() {
		if _, ok := src.Origin().(schemaSource); ok {
			continue
		}
		rng, ok := rec.Sources[src.Name()]
		if !ok || bytes.Equal(rng.From, rng.To) {
			continue
		}
		var b any
		if err := guard("source "+src.Name()+": read", func() (err error) {
			b, err = src.Read(ctx, rng.From, rng.To)
			return err
		}); err != nil {
			return err
		}
		if rb, ok := b.(dataflow.RowBatch); ok && rb.Schema != nil {
			if r.seen == nil {
				r.seen = map[string]*row.Schema{}
			}
			r.seen[src.Name()] = rb.Schema
		}
	}
	return nil
}

// pause gives up the pipeline's slot until the next poll of a Continuous
// pipeline, then takes a slot again.
func (r *runner) pause(ctx context.Context, held *bool) error {
	r.release()
	*held = false
	t := time.NewTimer(r.def.trigger.interval)
	select {
	case <-ctx.Done():
		t.Stop()
		return context.Cause(ctx)
	case <-r.drained():
		t.Stop()
		return ErrStopped
	case <-t.C:
	}
	if r.waiting == "" {
		r.setState(StateWaiting)
	}
	if err := r.acquire(ctx); err != nil {
		return err
	}
	*held = true
	if r.waiting == "" {
		r.setState(StateRunning)
	}
	return nil
}

// waitUpstreams waits until every upstream pipeline has caught up once.
func (r *runner) waitUpstreams(ctx context.Context) error {
	for _, up := range r.upstreams {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-r.drained():
			return ErrStopped
		case <-up.caughtUp:
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if r.draining() {
			return ErrStopped // the upstream stopped for the drain, it did not fail
		}
		if !up.ok {
			return permanent(fmt.Errorf("%w: %s", ErrUpstreamFailed, up.def.name))
		}
	}
	return nil
}

func (r *runner) acquire(ctx context.Context) error {
	if r.sem == nil {
		return nil
	}
	select {
	case r.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-r.drained():
		return ErrStopped
	}
}

func (r *runner) release() {
	if r.sem != nil {
		<-r.sem
	}
}

func (r *runner) setState(st State) {
	r.e.setStatus(r.def, func(s *Status) { s.State = st })
}

// retry calls f until it succeeds, fails with an error that is not
// retryable, or fails more than the configured number of retries. It sleeps
// with exponential backoff between attempts.
func (r *runner) retry(ctx context.Context, epoch uint64, f func(ctx context.Context, attempt int) error) error {
	delay := r.e.cfg.backoffMin
	for attempt := 1; ; attempt++ {
		err := f(ctx, attempt)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			// The run was stopped. A retryable error would have been
			// tried again, and an error that is the context's own is the
			// stop showing up as a failure: both are the stop. An error
			// that is neither is this pipeline's verdict on its data, and
			// it must not disappear because the stop arrived first.
			if retryable(err) || isContextError(err) {
				return context.Cause(ctx)
			}
			return err
		}
		if !retryable(err) || attempt > r.e.cfg.retries {
			return err
		}
		r.ev.emit(Event{Type: EventEpochRetry, Epoch: epoch, Attempt: attempt, Error: err.Error(),
			ErrorKind: kindOf(err), Stages: r.clock.events(), Sources: r.reached(epoch),
			Message: fmt.Sprintf("retrying in %s", delay)})
		r.e.setStatus(r.def, func(s *Status) {
			s.Retries++
			s.LastError = err
		})
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return context.Cause(ctx)
		case <-r.drained():
			// The epoch failed and is not committed: the next run
			// replays it, as it would after a cancel.
			t.Stop()
			return ErrStopped
		case <-t.C:
		}
		delay = min(delay*2, r.e.cfg.backoffMax)
	}
}

// start prepares the pipeline: full refresh if one is due, compile it,
// compare dynamic tables with the stored metadata, recover from the
// checkpoints, and open the table writers.
func (r *runner) start(ctx context.Context, _ int) error {
	// Compiling reads samples of the sources, and restoring reads the
	// saved state beside the state it builds.
	if err := r.memory.admit(ctx, r.memory.need(1, false)); err != nil {
		return err
	}
	defer r.memory.release()
	ctx = r.memory.sharing(ctx, 1)
	if r.refresh != nil && backfillOf(r.def.p) != nil {
		return permanent(fmt.Errorf("pipeline %s: a full refresh cannot run with a backfill's definition; it runs with the pipeline's own", r.def.name))
	}
	if r.refresh != nil {
		sh, err := shapeOf(r.def.p)
		if err != nil {
			return permanent(err)
		}
		if err := r.fullRefresh(ctx, sh); err != nil {
			return err
		}
	}
	r.markRefreshDone(true)

	cs, err := r.readCheckpoint(ctx)
	if err != nil {
		return err
	}
	at := maps.Clone(cs.offsets)
	maps.Copy(at, r.compileAt)
	probe := &inputProbe{}
	prog, err := compile(ctx, r.def.p, r.inputSchemas(at, probe), cs.meta)
	if err != nil {
		prog, err = r.compileWaiting(ctx, at, cs.meta, r.compileError(err, probe))
		if err != nil {
			return err
		}
	}
	r.e.publish(prog.tables)
	r.compileAt = nil
	r.prog, r.stateProg = prog, prog
	r.contracts = newContractAudit(prog)
	if r.contracts != nil {
		r.contracts.read = r.rowsBefore
	}
	if err := r.recordContracts(ctx); err != nil {
		return err
	}
	r.epoch, r.offsets, r.meta, r.lastTrigger = cs.epoch, cs.offsets, cs.meta, cs.trigger
	r.pending, r.recompute, r.superseded = nil, nil, 0

	var decisions []TableChange
	if prog.dynamic {
		ds, rc, err := decide(prog, cs.meta, cs.committed)
		if err == nil && r.refreshCause != "" {
			ds = refreshDecisions(ds, r.refreshCause)
		}
		r.emitDecisions(ds)
		if err != nil {
			return err
		}
		decisions, r.recompute = ds, rc
	} else {
		// A typed pipeline has no stored definition to compare with: its
		// tables are new on the first run and unchanged after.
		ds, err := r.typedDecisions(!cs.committed)
		if err != nil {
			return err
		}
		if r.refreshCause != "" {
			ds = refreshDecisions(ds, r.refreshCause)
		}
		r.emitDecisions(ds)
		decisions = ds
	}
	r.decisions = decisions

	// Pending epochs: replay the last one planned, unless it was planned
	// under another definition. The next epoch number then supersedes it
	// (see supersede.go).
	graph, err := r.buildGraph(prog)
	if err != nil {
		return permanent(err)
	}
	msg := "no unfinished epoch"
	if n := len(cs.pending); n > 0 {
		last := cs.pending[n-1]
		replan := false
		redefined := last.Definition != prog.definition()
		if !redefined && last.Recompute != nil && !samePlan(last.Recompute, r.recompute) {
			// The decisions changed since the recompute was planned (for
			// example a refresh_policy was set because it failed). It can
			// be planned again if no table has committed it yet.
			if replan, err = r.untouched(ctx, graph, last.Epoch); err != nil {
				return err
			}
		}
		switch {
		case redefined:
			r.superseded = last.Epoch
			msg = fmt.Sprintf("epoch %d was planned but not committed, and the definition changed: the next epoch replaces it", last.Epoch)
		case last.Recompute != nil && replan:
			r.superseded = last.Epoch
			msg = fmt.Sprintf("recompute epoch %d was planned but nothing of it was committed, and the decisions changed: it is planned again", last.Epoch)
		case last.Recompute != nil:
			r.pending, r.recompute = &last, nil
			msg = fmt.Sprintf("recompute epoch %d was planned but not committed: replaying it", last.Epoch)
		case r.recompute != nil:
			r.superseded = last.Epoch
			msg = fmt.Sprintf("epoch %d was planned but not committed, and the definition changed: a recompute replaces it", last.Epoch)
		default:
			r.pending = &last
			msg = fmt.Sprintf("epoch %d was planned but not committed: replaying it", last.Epoch)
		}
	}

	r.manifest, r.lineage, r.kept = nil, false, nil // a fresh graph is the state
	recomputing := r.recompute != nil || (r.pending != nil && r.pending.Recompute != nil)
	if cs.committed && recomputing {
		// The graph stays fresh, but a recompute restores the state of the
		// tables it keeps from this manifest.
		m, ok, err := r.ckpt.readManifest(ctx, cs.epoch)
		if err != nil {
			return err
		}
		if ok {
			r.kept = m
			r.remember(m)
		}
	}
	if cs.committed && !recomputing {
		if err := checkKeptState(prog, graph, cs.meta); err != nil {
			return err
		}
		m, err := r.loadState(ctx, prog, graph, cs.epoch)
		var rf *restoreFailed
		if errors.As(err, &rf) {
			return permanent(restoreError(cs.epoch, decisions, rf.err))
		}
		if err != nil {
			return err
		}
		r.manifest, r.lineage = m, true
		r.remember(m)
	}
	r.replaceGraph(graph)
	if err := r.attachSourceAreas(); err != nil {
		return err
	}
	if cs.committed || len(cs.pending) > 0 {
		r.ev.emit(Event{Type: EventRecovered, Epoch: cs.epoch, Message: msg})
	}
	r.e.setStatus(r.def, func(s *Status) { s.LastEpoch = cs.epoch })
	if err := r.checkQuarantines(ctx); err != nil {
		return err
	}
	if err := r.openWriters(ctx); err != nil {
		return err
	}
	if err := r.settleSinks(ctx); err != nil {
		return err
	}
	r.measureCheckOnly(ctx)
	r.refreshCause = "" // the decisions of the refresh are out
	return nil
}

// widened turns the decisions of the tables that were left as they are
// into recomputes, because a source widened a column.
func (r *runner) widened(widen map[string]string) {
	reason := (&recomputePlan{Reasons: widen}).String() + ": stored values are rewritten as the wider type"
	var ds []TableChange
	for i, d := range r.decisions {
		if d.Decision == DecisionUnchanged || d.Decision == DecisionSchemaGrew || d.Decision == DecisionKeep {
			r.decisions[i] = TableChange{Table: d.Table, Decision: DecisionRecompute, Reason: reason + lookupNote(r.prog.table(d.Table)),
				Action: ActionRecompute, Category: CategoryIndirectlyBreaking}
			ds = append(ds, r.decisions[i])
		}
	}
	r.emitDecisions(ds)
}

// newDataOnly returns the tables that have a new definition for new data
// only, and have not committed it yet. Such a change alone needs no
// recompute (see decide), so one planned for another reason has to say that
// their stored rows stay.
func (r *runner) newDataOnly() []string {
	var names []string
	for _, decision := range r.decisions {
		if decision.Decision != DecisionNewDataOnly {
			continue
		}
		table := r.prog.table(decision.Table)
		if table != nil && r.meta[table.Name].Fingerprint != table.Fingerprint {
			names = append(names, table.Name)
		}
	}
	return names
}

// untouched reports whether no table of g has committed epoch (or a later
// one). Sinks commit after their table, so they have not seen it either.
func (r *runner) untouched(ctx context.Context, g *dataflow.Graph, epoch uint64) (bool, error) {
	for _, t := range g.Tables() {
		w, err := r.e.cfg.tables.open(ctx, t.Location(), r.def.name, t.Name())
		if err != nil {
			return false, fmt.Errorf("open table %s: %w", t.Name(), err)
		}
		last, ok, err := w.LastEpoch(ctx)
		if err != nil {
			return false, fmt.Errorf("table %s: %w", t.Name(), err)
		}
		if ok && last >= epoch {
			return false, nil
		}
	}
	return true, nil
}

// samePlan reports whether two recompute plans recompute the same tables
// for the same reasons.
func samePlan(a, b *recomputePlan) bool {
	if a == nil || b == nil {
		return a == b
	}
	return maps.Equal(a.Reasons, b.Reasons) &&
		slices.Equal(slices.Sorted(slices.Values(a.NewDataOnly)), slices.Sorted(slices.Values(b.NewDataOnly))) &&
		slices.Equal(slices.Sorted(slices.Values(a.Keep)), slices.Sorted(slices.Values(b.Keep)))
}

// restoreError explains a state snapshot that does not fit the graph.
func restoreError(epoch uint64, ds []TableChange, err error) error {
	var kept []string
	for _, d := range ds {
		if d.Decision == DecisionNewDataOnly {
			kept = append(kept, d.Table)
		}
	}
	if len(kept) > 0 {
		return fmt.Errorf("full refresh needed: the new definition of %s changes the operator state, so it cannot keep the state of epoch %d (refresh_policy = %s): %w",
			strings.Join(kept, ", "), epoch, plan.RefreshNewDataOnly, err)
	}
	if errors.Is(err, dataflow.ErrStateFormat) {
		return fmt.Errorf("full refresh needed: the state of epoch %d was written by another version of stream (engine.FullRefresh rebuilds it from the sources): %w", epoch, err)
	}
	return fmt.Errorf("restore state of epoch %d (if the pipeline definition changed, use engine.FullRefresh): %w", epoch, err)
}

// openWriters opens a writer for every table and checks that no table is
// ahead of the checkpoints. A table that committed an epoch the checkpoints
// do not know about (for example after the checkpoints were deleted by hand)
// would silently ignore the new epochs with the same numbers.
func (r *runner) openWriters(ctx context.Context) error {
	limit := max(r.epoch, r.superseded)
	if r.pending != nil {
		limit = max(limit, r.pending.Epoch)
	}
	r.writers = map[string]tableWriter{}
	for _, t := range r.g.Tables() {
		w, err := r.e.cfg.tables.open(ctx, t.Location(), r.def.name, t.Name())
		if err != nil {
			return fmt.Errorf("open table %s: %w", t.Name(), err)
		}
		if err := r.checkOwner(ctx, w, t.Name(), t.Location()); err != nil {
			return err
		}
		last, ok, err := w.LastEpoch(ctx)
		if err != nil {
			return fmt.Errorf("table %s: %w", t.Name(), err)
		}
		if ok && last > limit {
			return permanent(fmt.Errorf("table %s at %s has epoch %d committed, but the checkpoints end at epoch %d: use engine.FullRefresh", t.Name(), t.Location(), last, limit))
		}
		// An extra sink is the same kind of writer and needs the same
		// check: its commits are idempotent per epoch, so one that is
		// ahead would drop every epoch it has already seen, and whatever
		// those epochs carry would never reach it.
		for _, sink := range t.Sinks() {
			epochedSink, found := sink.(epochSink)
			if !found {
				continue
			}
			last, found, err := epochedSink.LastEpoch(ctx)
			if err != nil {
				return fmt.Errorf("table %s: sink %s: %w", t.Name(), sink.Name(), err)
			}
			if found && last > limit {
				return permanent(fmt.Errorf("sink %s of table %s has epoch %d committed, but the checkpoints end at epoch %d: use engine.FullRefresh", sink.Name(), t.Name(), last, limit))
			}
		}
		r.writers[t.Name()] = w
	}
	return nil
}

// checkOwner fails if the table's latest commit came from another
// pipeline. A pipeline's checkpoints are keyed by its name, so a renamed
// pipeline starts with no offsets and reads its sources from the
// beginning; writing the old pipeline's table then stores every row a
// second time, and nothing else would notice.
//
// It fails open: a table with no commits, a commit that names no writer
// (compaction), a writer that does not report one, and an empty pipeline
// name (a table written before writers recorded one) are all allowed.
// Only a name that is there and differs is refused.
func (runner *runner) checkOwner(ctx context.Context, writer tableWriter, name, location string) error {
	if runner.def.adoptTables {
		return nil
	}
	owned, ok := writer.(ownedWriter)
	if !ok {
		return nil
	}
	owner, known, err := owned.LastWriter(ctx)
	if err != nil {
		return fmt.Errorf("table %s: %w", name, err)
	}
	if !known || owner.Pipeline == "" || owner.Pipeline == runner.def.name {
		return nil
	}
	return permanent(&ForeignTableError{Pipeline: runner.def.name, Owner: owner.Pipeline, Table: name, Location: location})
}

// reset rebuilds the graph and restores the state of the last committed
// epoch (or keeps it fresh when that is the state). The engine calls it
// after a failed attempt, because a failed Exec leaves some nodes with the
// epoch applied and others without.
func (r *runner) reset(ctx context.Context) error {
	// A failed recompute may have swapped in its new program before the
	// commit; the state to restore belongs to the program that saved it.
	prog := r.prog
	if r.manifest != nil && r.stateProg != nil {
		prog = r.stateProg
	}
	graph, err := r.buildGraph(prog)
	if err != nil {
		return permanent(err)
	}
	if r.manifest != nil {
		_, err := r.loadState(ctx, prog, graph, r.manifest.Epoch)
		var rf *restoreFailed
		if errors.As(err, &rf) {
			return permanent(fmt.Errorf("restore state of epoch %d: %w", r.manifest.Epoch, rf.err))
		}
		if err != nil {
			return err
		}
	}
	r.replaceGraph(graph)
	r.prog, r.lineage = prog, r.manifest != nil
	r.contracts.forget()
	return nil
}

// drain runs epochs until no source has new data.
func (r *runner) drain(ctx context.Context) error {
	var recompiled uint64 // the epoch that was compiled again, once
	r.budgetHeld = nil
	defer r.memory.release()
	for {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		// The engine drains (Engine.Drain): the last epoch is committed,
		// and no other starts.
		if r.draining() {
			return ErrStopped
		}
		// The caller wants the pipeline idle (RunOptions.Yield): end the
		// update here, between epochs. The next update reads on.
		select {
		case <-r.yield:
			return nil
		default:
		}
		// A declared budget decides before anything of the next epoch runs,
		// so a pipeline it holds spends nothing more. The epoch that
		// breached has already committed; this is the one that does not
		// start.
		if breach, held, failure := r.budgetHold(ctx); held {
			r.budgetHeld = &breach
			r.ev.flush(r.eventContext(ctx))
			return failure
		}
		// A gate paused the pipeline after the epoch before: it stays
		// paused until it is resumed, as a person's pause does.
		if r.gatePaused != "" {
			r.ev.flush(r.eventContext(ctx))
			return nil
		}
		// Back of the queue: the pipelines that wait for memory go before
		// another epoch of this one.
		r.memory.release()
		waitCtx, stopWait := r.untilDrained(ctx)
		err := r.memory.admit(waitCtx, r.epochNeed())
		stopWait()
		if err != nil {
			if r.draining() && ctx.Err() == nil {
				return ErrStopped
			}
			return err
		}
		next := r.epoch + 1
		var rec *offsetRecord
		// Nothing of this epoch has run yet. Drop the last epoch's stages
		// and reads, so that a retry while planning reports what this
		// epoch did (nothing so far) and not what the one before did.
		r.clock, r.reads, r.offsetLog = nil, nil, nil
		var planAlloc memstat.Counter
		planAlloc.Start()
		planTimer := dataflow.StartTimer()
		err = r.retry(ctx, next, func(ctx context.Context, _ int) error {
			if err := r.memory.admit(ctx, r.epochNeed()); err != nil {
				return err
			}
			r.beginIngestion()
			var err error
			if rec, err = r.plan(r.sharing(ctx)); err != nil {
				r.memory.release() // not while it waits to try again
				return err
			}
			if rec == nil {
				// A new contract is checked also when no data is.
				if err = r.contracts.checkStored(ctx); err == nil {
					r.writeContracts(ctx)
				}
			}
			return err
		})
		r.planCost = splitPlan(planTimer.Elapsed(), planAlloc, r.offsetLog)
		if err != nil {
			// Planning is all that ran, so it is the only stage the
			// failed event can report.
			r.clock, r.reads = newStageClock(r.planCost, r.e.cfg.measureAlloc), nil
			r.failed(ctx, next, err)
			return err
		}
		if rec == nil {
			if !r.skipped {
				r.skipped = true
				r.ev.emit(Event{Type: EventEpochSkipped, Epoch: next, Message: "no new data"})
				r.ev.flush(r.eventContext(ctx))
			}
			return nil
		}
		r.skipped = false
		err = r.retry(ctx, next, func(ctx context.Context, attempt int) error {
			if attempt > 1 {
				r.beginIngestion()
			}
			if err := r.memory.admit(ctx, r.epochNeed()); err != nil {
				return err
			}
			err := r.execute(r.sharing(ctx), *rec, attempt)
			if err != nil && errors.Is(err, dataflow.ErrSchemaChanged) {
				r.memory.release()
				return permanent(err) // recompiled below, not retried
			}
			if err != nil {
				defer r.memory.release() // not while it waits to try again
				if rerr := r.reset(ctx); rerr != nil {
					return fmt.Errorf("%w (and reset failed: %w)", err, rerr)
				}
			}
			return err
		})
		if err != nil && r.prog.dynamic && rec.Recompute == nil && recompiled != next && errors.Is(err, dataflow.ErrSchemaChanged) {
			// A source changed a compiled column during the epoch (a kind
			// widened). Compile again against the schemas at the end of
			// the epoch and apply the usual decisions: a widening becomes
			// a recompute that replaces the planned epoch.
			recompiled = next
			r.ev.emit(Event{Type: EventSchemaChanged, Epoch: next, Message: "schema changed at run time: compiling again", Error: err.Error()})
			r.compileAt = rec.ends()
			if err = r.readSchemas(ctx, *rec); err == nil {
				err = r.retry(ctx, next, r.start)
			}
			if err == nil {
				continue
			}
		}
		if err != nil {
			r.failed(ctx, next, err)
			return err
		}
	}
}

// failed records the failure of an epoch, with how far the last attempt
// got: the stages it finished and what it had read.
func (r *runner) failed(ctx context.Context, epoch uint64, err error) {
	if ctx.Err() != nil || r.draining() && errors.Is(err, ErrStopped) {
		return // stopped, not failed
	}
	table, operator := r.failureAt(err)
	r.ev.emit(Event{Type: EventEpochFailed, Epoch: epoch, Error: err.Error(), ErrorKind: kindOf(err),
		Stages: r.clock.events(), Sources: r.reached(epoch), Tables: auditEvents(r.staged), Table: table, Operator: operator})
}

// reached returns what the attempt that just failed had read from each
// source, when the epoch's plan is still at hand.
func (run *runner) reached(epoch uint64) []SourceEvent {
	if run.pending == nil || run.pending.Epoch != epoch {
		// Planning can exhaust the file retries before an offset exists.
		var failed offsetRecord
		for name, counts := range run.ingestion {
			if counts.Retries.Load() > 0 || counts.Records.Load() > 0 || counts.Files.Load() > 0 || counts.Segments.Load() > 0 {
				if failed.Sources == nil {
					failed.Sources = make(map[string]sourceRange)
				}
				failed.Sources[name] = sourceRange{}
			}
		}
		return run.sourceEvents(failed)
	}
	return run.sourceEvents(*run.pending)
}

// plan returns the plan of the next epoch: the pending one if there is one,
// else a new plan written to the offset log. It returns nil when no source
// has new data, no recompute is due and no planned epoch is to be replaced.
//
// A recompute by difference is planned when the pipeline started with a
// changed definition or schema (see decide), and when a source's schema
// widened a column in this epoch (old values must be re-encoded).
func (r *runner) plan(ctx context.Context) (*offsetRecord, error) {
	if r.pending == nil {
		next := max(r.epoch, r.superseded) + 1
		rec := offsetRecord{Epoch: next, Time: time.Now().UTC(), Sources: map[string]sourceRange{}, Definition: r.prog.definition()}
		changed := false
		ends, err := r.latest(ctx)
		if err != nil {
			return nil, err
		}
		for i, src := range r.g.Sources() {
			from := r.offsets[src.Name()]
			if !bytes.Equal(from, ends[i]) {
				changed = true
			}
			rec.Sources[src.Name()] = sourceRange{From: from, To: ends[i]}
		}
		if !changed && r.recompute == nil && r.superseded <= r.epoch {
			return nil, nil
		}
		// A source this definition does not have keeps its offsets, so it
		// goes on from them when a definition has it again: the pipeline's
		// own sources while a backfill runs, and a backfill's sources after
		// it (ADR-0031).
		for name, offset := range r.offsets {
			if _, ok := rec.Sources[name]; !ok {
				rec.Sources[name] = sourceRange{From: offset, To: offset}
			}
		}
		widen, breaking, err := r.sourceSchemaEvents(ctx, rec)
		if err != nil {
			return nil, err
		}
		if len(breaking) > 0 {
			rc := recomputePlan{Reasons: breaking}
			return nil, permanent(fmt.Errorf("full refresh needed: %s", rc.String()))
		}
		if len(widen) > 0 && r.prog.backfill != nil {
			rc := recomputePlan{Reasons: widen}
			return nil, permanent(fmt.Errorf("a backfill cannot recompute a table, and its input widens a column: %s; run the pipeline's own update with this input first", rc.String()))
		}
		rec.Recompute = r.recompute
		if len(widen) > 0 {
			if rec.Recompute == nil {
				rec.Recompute = &recomputePlan{Reasons: map[string]string{}, NewDataOnly: r.newDataOnly()}
			}
			maps.Copy(rec.Recompute.Reasons, widen)
			// A widened column changes the rows below it, so no table
			// keeps its rows past this recompute.
			rec.Recompute.Keep = nil
			r.widened(widen)
		}
		var logAlloc memstat.Counter
		logAlloc.Start()
		logTimer := dataflow.StartTimer()
		stored, err := r.ckpt.writeOffsets(r.group().Ordered(ctx), rec)
		if err != nil {
			return nil, orKind(ErrorKindCheckpoint, err)
		}
		written := stageCost{duration: logTimer.Elapsed()}
		written.bytes, written.objects = logAlloc.Since()
		r.offsetLog = &written
		r.pending, r.recompute = &stored, nil
		srcs := make([]SourceEvent, 0, len(stored.Sources))
		for _, name := range slices.Sorted(maps.Keys(stored.Sources)) {
			s := stored.Sources[name]
			if r.carried(name, s) {
				continue
			}
			srcs = append(srcs, SourceEvent{Name: name, From: s.From, To: s.To})
		}
		ev := Event{Type: EventEpochPlanned, Epoch: stored.Epoch, Sources: srcs}
		if stored.Recompute != nil {
			ev.Cause, ev.Message = CauseRecompute, stored.Recompute.String()
		}
		r.ev.emit(ev)
	}
	if err := r.hook(hookAfterOffsets, r.pending.Epoch); err != nil {
		return nil, err
	}
	return r.pending, nil
}

// group returns the sync group of the epoch being written. Its writes to
// local buckets are not durable one by one; the epoch's commit settles
// them together (see storage.SyncGroup and commitEpoch).
func (r *runner) group() *storage.SyncGroup {
	if r.syncGroup == nil {
		r.syncGroup = storage.NewSyncGroup()
	}
	return r.syncGroup
}

// checkpointArea is implemented by a source that keeps state of its own
// beside the pipeline's checkpoints. A file source keeps its read set
// there: the keys it has read below its watermark, which its offset is
// too small to name (see source/files).
type checkpointArea interface {
	UseCheckpointArea(storage.Bucket)
}

// attachSourceAreas gives each such source a directory of its own under
// the pipeline's checkpoints. It runs at every start, before anything asks
// a source for an offset.
func (run *runner) attachSourceAreas() error {
	for _, src := range run.g.Sources() {
		area, ok := src.Origin().(checkpointArea)
		if !ok {
			continue
		}
		bucket, err := storage.Sub(run.ckpt.b, sourceDir(src.Name()))
		if err != nil {
			return permanent(fmt.Errorf("source %s: checkpoint area: %w", src.Name(), err))
		}
		area.UseCheckpointArea(bucket)
	}
	return nil
}

// latest asks every source for its latest offset, in parallel (sources
// are independent), and returns the offsets in source order. The error is
// that of the first source, in source order, that failed.
//
// A source that writes while it plans (a file source appends to its read
// set) writes with the epoch's sync group, as an ordered write: the offset
// log is written after it and is ordered too, so an offset that survives a
// crash never names state that did not.
func (r *runner) latest(ctx context.Context) ([][]byte, error) {
	ctx = r.group().Ordered(ctx)
	srcs := r.g.Sources()
	ends := make([][]byte, len(srcs))
	errs := make([]error, len(srcs))
	throttled := r.budgetThrottled()
	one := func(i int) {
		src := srcs[i]
		ctx := originsOf(src).planning(r.ingestion[src.Name()].Context(ctx))
		if r.prog.holds(src.Name()) {
			ends[i] = r.offsets[src.Name()] // a backfill reads nothing new from it
			return
		}
		errs[i] = guard("source "+src.Name()+": latest", func() (err error) {
			if throttled {
				if bounded, ok := src.Origin().(boundedSource); ok {
					ends[i], err = bounded.LatestWithin(ctx, r.offsets[src.Name()], throttleParts)
					return err
				}
			}
			ends[i], err = src.Latest(ctx, r.offsets[src.Name()])
			return err
		})
	}
	if len(srcs) == 1 {
		one(0)
	} else {
		var wg sync.WaitGroup
		for i := range srcs {
			wg.Go(func() { one(i) })
		}
		wg.Wait()
	}
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return ends, nil
}

func (run *runner) hook(point hookPoint, epoch uint64) error {
	return run.e.hook(run.def.name, point, epoch)
}

func (engine *Engine) hook(pipeline string, point hookPoint, epoch uint64) error {
	if engine.cfg.hook == nil {
		return nil
	}
	return engine.cfg.hook(pipeline, point, epoch)
}

// execute runs one attempt of an epoch with a written plan: read, run the
// graph, commit the tables and sinks, write the state, write the commit
// record. A recompute epoch runs executeRecompute instead of the first
// three steps.
func (r *runner) execute(ctx context.Context, rec offsetRecord, attempt int) error {
	// The epoch's time counts its planning, which ran before execute: the
	// plan is one of its stages (see stageNames).
	var planned time.Duration
	for _, cost := range r.planCost {
		planned += cost.duration
	}
	start := time.Now().Add(-planned)
	epoch := rec.Epoch
	ev := Event{Type: EventEpochStarted, Epoch: epoch, Attempt: attempt}
	if rec.Recompute != nil {
		ev.Cause = CauseRecompute
	}
	r.ev.emit(ev)
	r.clock = newStageClock(r.planCost, r.e.cfg.measureAlloc)
	r.keptRes = nil
	r.reads = nil
	r.staged = nil
	r.procStart = r.proc.read()
	r.s3Start, r.s3Epoch = r.sampleS3(), s3.Usage{}
	// Every write of the epoch goes through its sync group: offsets (in
	// plan), table data and log entries, sinks, state, the commit record.
	ctx = r.group().Ordered(ctx)

	// What this epoch reads, recorded beside each table before anything
	// commits, so a table's log entry always implies it (lineagewrite.go).
	r.recordLineage(ctx, rec)

	var res *dataflow.Result
	var tables []TableEvent
	var err error
	if rec.Recompute != nil {
		res, tables, err = r.executeRecompute(ctx, rec)
		if err != nil {
			return err
		}
	} else {
		r.older = olderRows(r.prog, r.meta, nil)
		if err := r.measureKept(ctx); err != nil {
			return err
		}
		if res, tables, err = r.executeNormal(ctx, rec); err != nil {
			return err
		}
	}
	if err := r.hook(hookAfterTables, epoch); err != nil {
		return err
	}
	r.clock.lap("write")

	// The tables committed: finish the epoch even if ctx is canceled now
	// (see commitContext).
	ctx, cancel := r.commitContext(ctx)
	defer cancel()
	manifest, err := r.saveState(ctx, epoch)
	if err != nil {
		return err
	}
	if err := r.hook(hookAfterState, epoch); err != nil {
		return err
	}

	// The table metadata after this epoch: every dynamic table, with the
	// current definition and its latest schema.
	meta := maps.Clone(r.meta)
	if r.prog.dynamic {
		meta = map[string]tableMeta{}
		for _, t := range r.prog.tables {
			m := tableMeta{Fingerprint: t.Fingerprint, Definition: t.Definition, Schema: r.meta[t.Name].Schema, OlderRows: r.older[t.Name], Shape: t.Shape}
			if m.Schema == nil {
				m.Schema = t.Schema
			}
			meta[t.Name] = m
		}
		for _, te := range tables {
			if te.schema != nil {
				m := meta[te.Name]
				m.Schema = te.schema
				meta[te.Name] = m
			}
		}
	}
	commit := commitRecord{Epoch: epoch, Time: time.Now().UTC(), DurationMS: time.Since(start).Milliseconds(),
		Tables: map[string]tableCommit{}, State: manifest}
	if rec.Recompute != nil {
		commit.Cause = CauseRecompute
	}
	var rows int64
	for _, t := range tables {
		commit.Tables[t.Name] = tableCommit{Rows: t.Rows, Version: t.Version, Committed: t.Committed, tableMeta: meta[t.Name]}
		rows += int64(t.Rows)
	}
	if err := r.commitEpoch(ctx, commit); err != nil {
		return err
	}
	r.clock.lap("checkpoint")

	// The epoch is done.
	grew := map[string][]row.Change{}
	for _, t := range tables {
		if changes := r.tableSchemaEvent(epoch, t.Name, r.meta[t.Name].Schema, t.schema); len(changes) > 0 {
			grew[t.Name] = changes
		}
	}
	r.grewAtRunTime(epoch, grew)
	r.epoch, r.offsets, r.manifest, r.pending, r.meta = epoch, rec.ends(), manifest, nil, meta
	if r.updateFirst == 0 {
		r.updateFirst = epoch
	}
	// The graph that saved manifest is the state now: a recompute's kept
	// manifest no longer applies, and reset rebuilds this program.
	r.kept, r.stateProg = nil, r.prog
	r.remember(manifest)
	nodes := make([]NodeEvent, 0, r.g.Len())
	state := manifest.stateBytes()
	for _, n := range r.g.Nodes() {
		nodes = append(nodes, r.nodeEvent(res, n, state[int(n.ID())]))
	}
	took := time.Since(start)
	sources := r.sourceEvents(rec)
	process := r.epochMetrics(sources, rec.Time, took, attempt)
	r.lastTrigger = rec.Time
	r.s3Epoch = r.sampleS3().Sub(r.s3Start)
	r.afterCommitGates(ctx, epoch, tables)
	done := Event{Type: EventEpochCommitted, Epoch: epoch, Attempt: attempt,
		DurationMS: took.Milliseconds(), Nodes: nodes, Tables: tables, Stages: r.clock.events(),
		Sources: sources, Metrics: process}
	if rec.Recompute != nil {
		done.Cause, done.Message = CauseRecompute, rec.Recompute.String()
	}
	r.ev.emit(done)
	// Taps run after the epoch is committed and read only the batches it
	// already made, so a watcher can neither slow a write down nor change a
	// result.
	if r.e.cfg.taps.Watching(r.def.name) {
		r.e.cfg.taps.publish(r.def.name, epoch, r.g, res)
	}
	r.measureState(nil)
	// The epoch is durable, so what it cost can be measured and judged
	// without any risk to it. A budget never cuts an epoch short.
	r.applyBudget(ctx, epoch, r.sourceRows(), took, process)
	r.writeContracts(ctx)
	r.e.setStatus(r.def, func(s *Status) {
		s.LastEpoch = epoch
		s.LastCommit = time.Now()
		s.LastError = nil
		s.Epochs++
		s.Rows += rows
		s.addEpoch(tables)
	})
	if epoch >= uint64(r.e.cfg.keep) {
		keepFrom := epoch - uint64(r.e.cfg.keep) + 1
		err := r.ckpt.prune(ctx, keepFrom)
		if err == nil {
			err = r.pruneState(ctx, keepFrom, epoch)
		}
		if err != nil {
			r.log.Warn("engine: delete old checkpoints", "pipeline", r.def.name, "error", err)
		}
	}
	if r.maint != nil {
		r.maint.after(r.g.Tables())
	}
	r.ev.flush(r.eventContext(ctx))
	return nil
}

// epochMetrics returns what the process did while the epoch ran: the
// change in the runtime's counters since execute sampled them, plus the
// epoch's input rows and the two rates Spark reports for them. trigger is
// when the epoch started planning and took how long it ran.
func (run *runner) epochMetrics(sources []SourceEvent, trigger time.Time, took time.Duration, attempt int) *EpochMetrics {
	measured := run.proc.read().since(run.procStart)
	for _, source := range sources {
		measured.InputRows += source.Rows
	}
	measured.EpochNS = took.Nanoseconds()
	if !run.lastTrigger.IsZero() && trigger.After(run.lastTrigger) {
		measured.TriggerNS = trigger.Sub(run.lastTrigger).Nanoseconds()
	}
	measured.InputRowsPerSec = perSecond(measured.InputRows, measured.TriggerNS)
	measured.ProcessedRowsPerSec = perSecond(measured.InputRows, measured.EpochNS)
	measured.Retries = attempt - 1
	return measured
}

// perSecond is rows over nanos nanoseconds, in rows a second; 0 when no
// time passed.
func perSecond(rows, nanos int64) float64 {
	if nanos <= 0 {
		return 0
	}
	return float64(rows) / (float64(nanos) / 1e9)
}

// splitPlan splits the planning of an epoch, which took took and
// allocated what alloc counted since it started, into its two steps: the
// plan, and the offset log write within it (nil when it wrote none).
func splitPlan(took time.Duration, alloc memstat.Counter, offsetLog *stageCost) map[string]stageCost {
	plan := stageCost{duration: took}
	plan.bytes, plan.objects = alloc.Since()
	costs := map[string]stageCost{}
	if offsetLog != nil {
		plan.duration = max(plan.duration-offsetLog.duration, 0)
		plan.bytes -= min(plan.bytes, offsetLog.bytes)
		plan.objects -= min(plan.objects, offsetLog.objects)
		costs["offset_log"] = *offsetLog
	}
	costs["plan"] = plan
	return costs
}

// eventContext returns the context to write the event log with. The event
// log is best effort, so it need not be durable at once: its files are
// ordered writes of the sync group of the next epoch, which flushes them
// with its own writes. Being ordered, an event file is never torn by a
// crash.
func (r *runner) eventContext(ctx context.Context) context.Context {
	return r.group().Ordered(ctx)
}

// commitEpoch writes the commit record of an epoch and makes the epoch
// durable. Every other write of the epoch is in the epoch's sync group:
//
//   - The offset log and the table log entries are ordered writes: each is
//     complete before its name appears, and it lands after the group's
//     writes that finished before it. So the offset log lands before any
//     table commit, and a table's data files (deferred writes, finished
//     before its log entry) land before the entry that names them.
//   - Node state files and the state manifest are deferred: nothing reads
//     them unless the commit record names the epoch.
//   - The commit record is an ordered write, so it lands after all of the
//     above. If the checkpoint bucket does not take part in sync groups
//     (S3, mem), its write is not ordered after them: the group is flushed
//     first.
//   - Then one flush of the group makes the epoch durable, before the
//     caller reports it committed or prunes older checkpoints (which are
//     only safe to delete once this epoch cannot be lost).
//
// So after a crash at any point, the last commit record that survives
// names an epoch whose files all survive, as without groups.
func (r *runner) commitEpoch(ctx context.Context, commit commitRecord) error {
	g := r.group()
	if !storage.JoinsSyncGroups(r.ckpt.b) {
		if err := g.Flush(ctx); err != nil {
			return orKind(ErrorKindCheckpoint, fmt.Errorf("flush epoch %d: %w", commit.Epoch, err))
		}
	}
	if err := r.ckpt.writeCommit(g.Ordered(ctx), commit); err != nil {
		return orKind(ErrorKindCheckpoint, err)
	}
	if err := r.hook(hookAfterCommit, commit.Epoch); err != nil {
		return err
	}
	if err := g.Flush(ctx); err != nil {
		return orKind(ErrorKindCheckpoint, fmt.Errorf("flush epoch %d: %w", commit.Epoch, err))
	}
	r.syncGroup = nil
	return nil
}

// executeNormal reads the planned ranges, runs the graph and commits the
// tables. An epoch with a source that has to be read in pieces goes on in
// executeSplit once the other sources are read.
func (r *runner) executeNormal(ctx context.Context, rec offsetRecord) (*dataflow.Result, []TableEvent, error) {
	split, err := r.splitSources(ctx, rec)
	if err != nil {
		return nil, nil, err
	}
	batches := map[dataflow.NodeID]any{}
	for _, src := range r.g.Sources() {
		rng, ok := rec.Sources[src.Name()]
		if !ok || bytes.Equal(rng.From, rng.To) || split[src.ID()] {
			continue // no new data; a missing entry is an empty batch
		}
		var b any
		origins := originsOf(src)
		timer := dataflow.StartTimer()
		err := guard("source "+src.Name()+": read", func() (err error) {
			b, err = src.Read(origins.reading(r.ingestion[src.Name()].Context(ctx)), rng.From, rng.To)
			return err
		})
		if err != nil {
			return nil, nil, err
		}
		b = origins.attach(b)
		if err := r.contracts.checkIngest(src.Name(), b); err != nil {
			return nil, nil, err
		}
		r.readStat(src, rng.From, rng.To, b, timer.Elapsed())
		batches[src.ID()] = b
	}
	if len(split) > 0 {
		return r.executeSplit(ctx, rec, split, batches)
	}
	r.clock.lap("read")
	res, err := r.g.Exec(ctx, batches)
	if err != nil {
		return nil, nil, orKind(ErrorKindCompute, err)
	}
	if err := r.hook(hookAfterExec, rec.Epoch); err != nil {
		return nil, nil, err
	}
	changes, err := r.withLeftovers(ctx, rec.Epoch, res)
	if err != nil {
		return nil, nil, err
	}
	if changes, err = r.withoutNeverHad(ctx, rec.Epoch, res, changes); err != nil {
		return nil, nil, err
	}
	tables, err := r.commitTables(ctx, rec.Epoch, changes)
	return res, tables, err
}

// nodeEvent describes what node n did in the epoch whose result is res.
// In a partial recompute, the nodes of the kept tables are given in res
// (they do not run from the beginning): such a node reports the stored
// rows it gave, or its run over the epoch's new data (r.keptRes), or that
// it did not run at all. A source runs in res; when it read the epoch's
// new data for the kept tables, it reports that read.
func (r *runner) nodeEvent(res *dataflow.Result, n dataflow.Node, stateBytes int64) NodeEvent {
	ne := NodeEvent{ID: int(n.ID()), Label: n.Label(), StateBytes: stateBytes}
	from := res
	if out, given := res.Given(n.ID()); given {
		if out != nil {
			ne.Origin = NodeStoredRows
			if l, ok := out.(interface{ Len() int }); ok {
				ne.Rows = l.Len()
			}
			return ne
		}
		if r.keptRes == nil {
			ne.Origin = NodeSkipped
			return ne
		}
		if _, given := r.keptRes.Given(n.ID()); given {
			ne.Origin = NodeSkipped
			return ne
		}
		from = r.keptRes
	} else if n.Kind() == dataflow.KindSource && r.keptRes != nil && r.keptRes.Rows(n.ID()) > 0 {
		from = r.keptRes
	}
	st := from.Stats(n.ID())
	ne.Rows, ne.RowsIn = from.Rows(n.ID()), st.RowsIn
	ne.DurationMS, ne.DurationUS, ne.DurationNS = st.Duration.Milliseconds(), st.Duration.Microseconds(), st.Duration.Nanoseconds()
	ne.StateRows, ne.StateRowsUpdated, ne.StateRowsRemoved = st.State.Rows, st.State.Updated, st.State.Removed
	ne.StateRowsExpired, ne.LateRows = st.State.Expired, st.Late
	ne.StateCommitNS = r.stateCommit[n.ID()].Nanoseconds()
	ne.AllocBytes, ne.AllocObjects = st.AllocBytes, st.AllocObjects
	return ne
}

// buildGraph builds prog's graph, with allocation counting turned on when
// the engine runs with MeasureAllocations.
func (runner *runner) buildGraph(prog *program) (*dataflow.Graph, error) {
	graph, err := prog.build()
	if err != nil {
		return nil, err
	}
	graph.TrackOrigins()
	if runner.e.cfg.measureAlloc {
		graph.MeasureAllocations()
	}
	if err := runner.memory.equip(graph, runner.def.p.Name()); err != nil {
		return nil, permanent(err)
	}
	return graph, nil
}

// replaceGraph makes graph the runner's, closing the one it replaces. A
// graph whose operators keep state on disk holds its run files open, so the
// graph a reset or a recompute throws away has to be closed or those files
// stay open until the process ends.
func (runner *runner) replaceGraph(graph *dataflow.Graph) {
	if runner.g != nil && runner.g != graph {
		if err := runner.g.Close(); err != nil {
			runner.log.Warn("close the operator state of the previous graph", "pipeline", runner.def.p.Name(), "error", err)
		}
	}
	runner.g = graph
	runner.measureState(nil)
}

// logSpineStats records what the run's disk-backed operator state did,
// once, at the end of a run that had any. A throughput on its own cannot
// be acted on: a Z-set point lookup cannot stop early, so it reads every
// run of every level, and lookups against cache misses is what says
// whether a slow run was limited by reading the state or by building it.
func (runner *runner) logSpineStats() {
	if runner.g == nil || !runner.g.Spined() {
		return
	}
	stats := runner.g.SpineStats()
	runner.log.Info("disk-backed operator state",
		"pipeline", runner.def.p.Name(),
		"lookups", stats.Lookups,
		"cacheHits", stats.CacheHits,
		"cacheMisses", stats.CacheMisses,
		"runsWritten", stats.RunsWritten,
		"compactions", stats.Compactions,
		"bytesWritten", stats.BytesWritten,
		"sortSeconds", float64(stats.SortNanos)/1e9,
		"flushSeconds", float64(stats.FlushNanos)/1e9,
		"mergeSeconds", float64(stats.MergeNanos)/1e9)
}

// sanitizePath makes a pipeline name usable as one path element.
func sanitizePath(name string) string {
	return strings.Map(func(char rune) rune {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
			return char
		case char == '-', char == '_', char == '.':
			return char
		}
		return '_'
	}, name)
}

// commitGrace is how long the commit of an epoch may go on after its
// context is canceled.
const commitGrace = 30 * time.Second

// commitContext returns the context of an epoch's commit steps (tables,
// sinks, state, commit record). A cancel stops a pipeline between steps,
// never inside a commit: the context is canceled only commitGrace after
// ctx is, or at once when the engine is stopped hard (Stop's context
// ended before the epoch did). A commit that is cut off is safe anyway:
// the epoch is replayed.
func (r *runner) commitContext(ctx context.Context) (context.Context, context.CancelFunc) {
	c, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stops := []func() bool{context.AfterFunc(ctx, func() { time.AfterFunc(commitGrace, cancel) })}
	if hard := r.e.hardContext(); hard != nil {
		stops = append(stops, context.AfterFunc(hard, cancel))
	}
	return c, func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
}

// commitTables writes every table's delta (out(t)) to its location and
// its extra sinks. Tables are independent, so they commit in parallel, at
// most Parallelism() at once.
func (r *runner) commitTables(ctx context.Context, epoch uint64, out func(dataflow.Table) any) ([]TableEvent, error) {
	r.clock.lap("compute")
	if err := ctx.Err(); err != nil {
		return nil, context.Cause(ctx) // canceled before the commit: stop here
	}
	// Audit first: the epoch's output is inspected while nothing of it has
	// been written, so a rule that refuses it leaves every table at the
	// version it already had (see audit.go).
	tables := r.g.Tables()
	staged, refused := r.auditEpoch(ctx, epoch, tables, out)
	r.staged = staged
	r.clock.lap("audit")
	if refused != nil {
		return auditEvents(staged), refused
	}
	ctx, cancel := r.commitContext(ctx)
	defer cancel()
	if err := r.openQuarantine(ctx, tables, staged); err != nil {
		return auditEvents(staged), err
	}
	evs := make([]TableEvent, len(tables))
	errs := make([]error, len(tables))
	sem := make(chan struct{}, r.g.Parallelism())
	var wg sync.WaitGroup
	for i, t := range tables {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			evs[i], errs[i] = r.commitTable(ctx, epoch, t, staged[i].delta(out(t)), staged[i])
		})
	}
	wg.Wait()
	return evs, errors.Join(errs...)
}

// auditEvents returns what each table's rules measured, for the event of
// an epoch that was refused before anything was written.
func auditEvents(staged []*Staged) []TableEvent {
	evs := make([]TableEvent, 0, len(staged))
	for _, one := range staged {
		if one == nil {
			continue
		}
		evs = append(evs, TableEvent{Name: one.Table, Rows: one.changes(), Expectations: one.Expectations, Gates: one.Gates,
			Quarantined: one.heldWeight()})
	}
	return evs
}

// openQuarantine opens a writer for the quarantine table of every table
// that held rows back in this epoch, or that may hold rows of an epoch
// this one supersedes. Nothing is opened for another table, so a pipeline
// that never quarantines a row writes no quarantine table at all.
func (r *runner) openQuarantine(ctx context.Context, tables []dataflow.Table, staged []*Staged) error {
	for i, gated := range tables {
		if staged[i] == nil || !r.writesQuarantine(staged[i]) {
			continue
		}
		if _, err := r.quarantineWriter(ctx, gated); err != nil {
			return err
		}
	}
	return nil
}

// writesQuarantine reports whether the epoch may change the quarantine
// table of the named table.
func (run *runner) writesQuarantine(staged *Staged) bool {
	return len(staged.held) > 0 || staged.Epoch > run.epoch+1
}

// quarantineWriter returns the writer of a table's quarantine table,
// opened on the first call.
func (run *runner) quarantineWriter(ctx context.Context, gated dataflow.Table) (tableWriter, error) {
	if writer, open := run.quarantine[gated.Name()]; open {
		return writer, nil
	}
	name := QuarantineName(gated.Name())
	location := QuarantineLocation(gated.Location())
	if location == "" {
		return nil, permanent(fmt.Errorf("table %s quarantined rows but has no storage location", gated.Name()))
	}
	if err := run.checkQuarantine(ctx, gated); err != nil {
		return nil, err
	}
	writer, err := run.e.cfg.tables.open(ctx, location, run.def.name, name)
	if err != nil {
		return nil, fmt.Errorf("open quarantine table %s: %w", name, err)
	}
	if run.quarantine == nil {
		run.quarantine = map[string]tableWriter{}
	}
	run.quarantine[gated.Name()] = writer
	return writer, nil
}

// commitTable commits one table's delta. A dynamic table's delta is a
// dataflow.RowBatch: it is written with CommitRows and its schema, also
// when it has no rows but its schema changed, so the table records the
// new schema.
func (r *runner) commitTable(ctx context.Context, epoch uint64, t dataflow.Table, delta any, staged *Staged) (TableEvent, error) {
	start := time.Now()
	te, err := r.commitTableTimed(ctx, epoch, t, delta, staged)
	te.DurationMS = time.Since(start).Milliseconds()
	return te, err
}

func (r *runner) commitTableTimed(ctx context.Context, epoch uint64, t dataflow.Table, delta any, staged *Staged) (TableEvent, error) {
	te := TableEvent{Name: t.Name()}
	te.Rows, te.Added, te.Removed = countDelta(t, delta)
	te.Expectations, te.Gates = staged.Expectations, staged.Gates
	te.Dropped = t.DroppedRows()
	// The rows kept out go to the quarantine table first, so that a reader
	// of the two tables never sees an epoch's let-through rows without the
	// rows it held back. Both commits are idempotent by epoch, and neither
	// counts until the commit record names the epoch.
	if r.writesQuarantine(staged) {
		version, err := r.commitQuarantine(ctx, epoch, t, staged)
		if err != nil {
			return te, err
		}
		te.QuarantineVersion = version
		te.Quarantined = staged.heldWeight()
	}
	w := r.writers[t.Name()]
	markCommit(w, t)
	var v int64
	var committed bool
	var err error
	if b, ok := delta.(dataflow.RowBatch); ok {
		if b, err = r.fitStored(ctx, t.Location(), t.Name(), epoch, b); err != nil {
			return te, err
		}
		delta, te.schema = b, b.Schema
		if te.Rows > 0 || (b.Schema != nil && !b.Schema.Equal(r.meta[t.Name()].Schema)) {
			err = guard("table "+t.Name()+": commit", func() (err error) {
				v, committed, err = w.CommitRows(ctx, epoch, b.Schema, b.Rows)
				return err
			})
		}
	} else if te.Rows > 0 {
		err = guard("table "+t.Name()+": commit", func() (err error) {
			v, committed, err = w.Commit(ctx, epoch, t.Changes(delta))
			return err
		})
	}
	if err != nil {
		return te, fmt.Errorf("table %s: commit epoch %d: %w", t.Name(), epoch, err)
	}
	te.Version, te.Committed = v, committed
	te.measure(w)
	for _, s := range t.Sinks() {
		if err := guard("sink "+s.Name()+": commit", func() error { return s.Commit(ctx, epoch, delta) }); err != nil {
			return te, fmt.Errorf("table %s: sink %s: commit epoch %d: %w", t.Name(), s.Name(), epoch, err)
		}
	}
	return te, nil
}

// countDelta returns how many changes a delta of a table has, and the sums
// of their positive and of their negative weights (removed is positive).
func countDelta(node dataflow.Table, delta any) (changes int, added, removed int64) {
	counter, ok := delta.(interface{ Len() int })
	if !ok || counter.Len() == 0 {
		return 0, 0, 0
	}
	count := func(weight int64) {
		if weight > 0 {
			added += weight
		} else {
			removed -= weight
		}
	}
	if batch, ok := delta.(dataflow.RowBatch); ok {
		for _, change := range batch.Rows {
			count(change.Weight)
		}
	} else {
		for _, weight := range node.Changes(delta) {
			count(weight)
		}
	}
	return counter.Len(), added, removed
}

// measure adds what the writer's commit of this event's table stored.
func (event *TableEvent) measure(writer tableWriter) {
	if !event.Committed {
		return
	}
	if stats, ok := writer.(statsWriter); ok {
		if lastCommit := stats.LastCommit(); lastCommit.Committed {
			event.BytesData, event.BytesLog = lastCommit.DataBytes, lastCommit.LogBytes
			event.BytesWritten = lastCommit.DataBytes + lastCommit.LogBytes
			event.FilesAdded, event.FilesRemoved = lastCommit.FilesAdded, lastCommit.FilesRemoved
			event.RowsTotal = lastCommit.Rows
		}
	}
}

// commitQuarantine writes the rows a table held back in this epoch to its
// quarantine table.
func (r *runner) commitQuarantine(ctx context.Context, epoch uint64, gated dataflow.Table, staged *Staged) (int64, error) {
	name := QuarantineName(gated.Name())
	writer, open := r.quarantine[gated.Name()]
	if !open {
		return 0, fmt.Errorf("table %s: quarantine table %s is not open", gated.Name(), name)
	}
	schema, err := quarantineSchema(staged.heldSchema)
	if err != nil {
		return 0, permanent(fmt.Errorf("table %s: %w", gated.Name(), err))
	}
	batch, takenBack := quarantineBatch(staged.held), released{}
	if takenBack.add(batch); len(takenBack) > 0 {
		batch = zset.Consolidate(batch) // it may take back what it adds
	}
	left, err := r.leftover(ctx, writer, QuarantineLocation(gated.Location()), name, epoch)
	if err != nil {
		return 0, err
	}
	if len(left.Rows) > 0 {
		batch = zset.Consolidate(zset.Concat(batch, left.Rows))
	}
	change, err := r.fitStored(ctx, QuarantineLocation(gated.Location()), name, epoch, dataflow.RowBatch{Schema: schema, Rows: batch})
	if err != nil {
		return 0, err
	}
	absent, err := takenBack.neverHeld(ctx, name, writer, epoch, change.Schema, func(visit func(zset.Batch[row.Row])) error {
		visit(change.Rows)
		return nil
	})
	if err != nil {
		return 0, err
	}
	if change.Rows = without(change.Rows, absent); len(change.Rows) == 0 {
		return 0, nil
	}
	var version int64
	err = guard("table "+name+": commit", func() (err error) {
		version, _, err = writer.CommitRows(ctx, epoch, change.Schema, change.Rows)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("table %s: quarantine commit epoch %d: %w", gated.Name(), epoch, err)
	}
	return version, nil
}

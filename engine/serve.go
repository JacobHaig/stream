package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// ErrStopped is returned by RunPipeline after Stop.
var ErrStopped = errors.New("engine: stopped")

// ErrUnknownPipeline is returned by RunPipeline for a name that was not
// added.
var ErrUnknownPipeline = errors.New("engine: unknown pipeline")

// ErrUpstreamRefreshPending is returned (wrapped) by RunPipeline for a
// pipeline whose upstream has a full refresh that has not run yet: the
// upstream must update first, or this pipeline would read tables that are
// about to be dropped.
var ErrUpstreamRefreshPending = errors.New("engine: an upstream pipeline has a full refresh pending")

// RunOptions configures one update started with RunPipeline.
type RunOptions struct {
	// FullRefresh rebuilds the pipeline from the beginning of its sources
	// in this update, as FullRefresh does for Run: its extra sinks are
	// reset, its tables dropped and its checkpoints deleted. Every
	// pipeline of the engine that depends on it, directly or not, is
	// refreshed at its next update.
	FullRefresh bool
	// Cause says why the update runs (such as "schedule", "manual" or
	// "upstream sales"). It is the Cause of the update's run_started event.
	Cause string
	// Reason is the longer reason, in the words of whoever asked for the
	// update ("new files in orders", "requested from the dashboard"). It
	// is the Reason of the update's run_started event, so that a reader
	// of the event log alone can tell why the update ran.
	Reason string
	// Settings names the settings the update runs with, such as the
	// content hash of a service's effective settings. It is the Settings
	// of the update's run_started event; the engine does not read it.
	Settings string
	// Actor names who asked for the update, such as the name of the API
	// token a person used. It is the Actor of the update's run_started
	// event; empty when the service started the update on its own.
	Actor string
	// RunAs names the identity the update runs as (ADR-0039), such as a
	// service's run_as setting. It is the RunAs of the update's
	// run_started event; the engine does not read it.
	RunAs string
	// Yield, when it is closed, ends the update between two epochs, as
	// completed, even when more input waits: the next update reads on
	// from there. A scheduler closes it to get the pipeline idle, such as
	// for a settings change, without waiting for the input to stop.
	Yield <-chan struct{}
	// Timeout, when more than 0, is how long the update may run. An update
	// that runs longer stops between two steps, as a canceled one does
	// (a commit that has started finishes first), but it ends as failed:
	// its error is a *TimeoutError and its run_failed event has the error
	// kind ErrorKindTimeout. The next update continues from the last
	// checkpoint.
	Timeout time.Duration
}

// TimeoutError is the error of an update that ran longer than its
// RunOptions.Timeout.
type TimeoutError struct {
	Pipeline string
	Timeout  time.Duration
}

func (timeout *TimeoutError) Error() string {
	return fmt.Sprintf("the update of %s ran longer than its timeout of %s and was stopped", timeout.Pipeline, timeout.Timeout)
}

// UpdateResult is the outcome of one update.
type UpdateResult struct {
	Pipeline string
	// State is StateCompleted, StateWaiting (a dynamic pipeline whose input
	// has no data yet; see Waiting), StateFailed or StateStopped.
	State   State
	Waiting string
	// FirstEpoch and LastEpoch are the epochs the update committed (0 when
	// none); Epochs counts them and Rows counts the changes written.
	FirstEpoch uint64
	LastEpoch  uint64
	Epochs     int64
	Rows       int64
	// Started is set when the update compiled the pipeline and loaded its
	// state from the checkpoints: the first update, the first after a
	// failure, a stop or a full refresh. Other updates continue from the
	// graph and state held in memory.
	Started    bool
	DurationMS int64
}

// live is the state of an engine that runs updates with RunPipeline.
type live struct {
	topo  *topology // guarded by Engine.mu
	root  storage.Bucket
	sem   chan struct{}
	runID string

	stop       context.Context // canceled by Stop
	stopCancel context.CancelCauseFunc
	cut        context.Context // canceled when Stop gives up waiting for a drain: the updates stop between steps
	cutCancel  context.CancelCauseFunc
	hard       context.Context // canceled when Stop gives up waiting
	hardCancel context.CancelFunc
	stopped    bool
	lost       error // why the hold on the checkpoints was lost, if it was
	hold       *lease
	inflight   int
	idle       chan struct{} // closed when inflight drops to 0 after Stop
}

// liveRunner is a pipeline's runner kept between updates.
type liveRunner struct {
	// r belongs to whoever holds the turn, its definition too: Replace
	// changes it.
	r *runner
	// turn is held by the running update (and briefly by others that wait
	// for it): updates of one pipeline run one at a time.
	turn chan struct{}
	// ready is set when r holds the pipeline's compiled graph and state;
	// otherwise the next update starts it from the checkpoints. Guarded
	// by turn.
	ready bool
	// refreshPending is set when a full refresh is planned for this
	// pipeline and has not run. Guarded by Engine.mu.
	refreshPending bool
}

// hardContext returns the context that a hard stop cancels, nil if the
// engine does not run updates.
func (e *Engine) hardContext() context.Context {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.live == nil {
		return nil
	}
	return e.live.hard
}

// RunPipeline runs one update of the named pipeline: it processes the data
// available now, epoch by epoch, as a Triggered Run does, and returns. The
// engine keeps the pipeline's compiled graph and operator state in memory
// between updates, so an update only plans, reads and processes the new
// data; the first update of a pipeline (and the first after a failure, a
// stop or a full refresh) compiles it and loads its state from the
// checkpoints. Exactly-once and crash safety are those of Run.
//
// Updates of different pipelines run at the same time (at most
// MaxConcurrentPipelines at once); updates of one pipeline run one after
// the other. An update waits until no update of an upstream pipeline is
// running, so that it sees the upstream's committed tables; an update whose
// upstream has a full refresh pending fails with ErrUpstreamRefreshPending.
//
// Canceling ctx stops the update between steps: never inside the commit of
// an epoch, which finishes first. The epoch that was planned and not
// committed is replayed by the next update. A stopped update returns
// StateStopped and the context's error.
//
// Unless Start already did so, the first RunPipeline checks the pipelines
// and takes the checkpoint location until Stop. A failed start can be
// retried. RunPipeline returns the error of a failed update and the result
// has the outcome either way. After startup Add and Run return errors.
// Use Replace to change a pipeline between updates, and Create to add one.
func (e *Engine) RunPipeline(ctx context.Context, name string, opts RunOptions) (UpdateResult, error) {
	res := UpdateResult{Pipeline: name}
	l, lr, err := e.enter(ctx, name)
	if err != nil {
		return res, err
	}
	defer e.leave()
	// The update stops between steps when ctx is canceled or Stop cuts
	// it. Stop drains first: the update finishes its epoch.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer context.AfterFunc(l.cut, func() { cancel(context.Cause(l.cut)) })()

	// An update that still waits for its turn has not started: Stop ends
	// the wait at once.
	turnCtx, cancelTurn := context.WithCancelCause(ctx)
	defer cancelTurn(nil)
	stopTurnWait := context.AfterFunc(l.stop, func() { cancelTurn(context.Cause(l.stop)) })
	held, topo, err := e.updateTurns(turnCtx, l, name, opts.FullRefresh)
	stopTurnWait()
	if err != nil {
		return e.notRun(res, err)
	}
	defer func() { held.release() }()
	// Check again with the turn held: an upstream's full refresh may have
	// been planned since. It sets the flags while it holds this
	// pipeline's turn, and they stay set until its refresh is done, so
	// now the check holds for the whole update.
	if err := e.refreshPending(topo, name); err != nil {
		return e.notRun(res, err)
	}
	// Storage is opened with the pipeline's opener, which the definition
	// may bring.
	ctx = e.pipelineContext(ctx, lr.r.def)
	if opts.FullRefresh {
		if err := e.planLiveRefresh(ctx, topo, name); err != nil {
			return e.notRun(res, err)
		}
		held = held.keep(lr)
	}
	return e.update(ctx, l, lr, opts)
}

// updateTurns waits until the pipeline may update and takes its turn, and
// for a full refresh the turns of the pipelines downstream of it, so that
// none reads a table that is dropped. It returns the topology it waited
// for, which does not change while the turn is held.
func (engine *Engine) updateTurns(ctx context.Context, group *live, name string, refresh bool) (turns, *topology, error) {
	for {
		topo := engine.topologyOf(group)
		// Wait for the upstreams' running updates, without holding this
		// pipeline: an upstream's full refresh takes the turns of its
		// downstream pipelines.
		for _, upstream := range topo.upstreams[name] {
			if err := takeTurn(ctx, topo.runners[upstream]); err != nil {
				return nil, nil, err
			}
			<-topo.runners[upstream].turn
		}
		if err := engine.refreshPending(topo, name); err != nil {
			return nil, nil, err
		}
		if err := engine.hook(name, hookBeforeTurn, 0); err != nil {
			return nil, nil, err
		}
		names := map[string]bool{name: true}
		if refresh {
			names = topo.downstream(name)
		}
		held, err := topo.takeTurns(ctx, names)
		if err != nil {
			return nil, nil, err
		}
		now := engine.topologyOf(group)
		if slices.Equal(topo.upstreams[name], now.upstreams[name]) && (!refresh || maps.Equal(names, now.downstream(name))) {
			return held, now, nil
		}
		held.release() // a Replace changed what this pipeline waits for
	}
}

// refreshPending returns ErrUpstreamRefreshPending if an upstream of name
// has a full refresh that has not run.
func (e *Engine) refreshPending(topo *topology, name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var pending []string
	for _, up := range topo.upstreams[name] {
		if topo.runners[up].refreshPending {
			pending = append(pending, up)
		}
	}
	if len(pending) > 0 {
		return fmt.Errorf("%w: pipeline %s: %v must update first", ErrUpstreamRefreshPending, name, pending)
	}
	return nil
}

// takeTurn waits for the turn of a pipeline.
func takeTurn(ctx context.Context, lr *liveRunner) error {
	select {
	case lr.turn <- struct{}{}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// notRun returns the result of an update that did not start.
func (e *Engine) notRun(res UpdateResult, err error) (UpdateResult, error) {
	res.State = StateFailed
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrStopped) {
		res.State = StateStopped
	}
	return res, err
}

// Start checks the pipelines and takes the checkpoint lease without
// running an update. Call it after Add to refuse a second service before
// it reads or changes history. A busy location returns ErrCheckpointsInUse.
// Start can be repeated. After it succeeds, call Stop to release the lease
// even if no update ran. Canceling ctx only cancels startup.
func (engine *Engine) Start(ctx context.Context) error {
	engine.mu.Lock()
	_, uses, err := engine.startLocked(ctx)
	engine.mu.Unlock()
	engine.warnOfDrives(ctx, uses)
	return err
}

// startLocked prepares the engine once. Report drive warnings after unlocking.
func (engine *Engine) startLocked(ctx context.Context) (*live, []driveUse, error) {
	if engine.running {
		return nil, nil, errors.New("engine: Run is running: it and RunPipeline cannot serve the same engine")
	}
	if engine.live == nil {
		group, uses, err := engine.prepareLive(ctx)
		if err == nil {
			engine.live = group
		}
		return group, uses, err
	}
	if engine.live.lost != nil {
		return nil, nil, engine.live.lost
	}
	if engine.live.stopped {
		return nil, nil, ErrStopped
	}
	return engine.live, nil, nil
}

// enter counts an update in flight before Stop can release the lease.
func (engine *Engine) enter(ctx context.Context, name string) (*live, *liveRunner, error) {
	return engine.enterFor(ctx, func(group *live) (*liveRunner, error) {
		runner := group.topo.runners[name]
		if runner == nil {
			return nil, fmt.Errorf("%w: %s", ErrUnknownPipeline, name)
		}
		return runner, nil
	})
}

// enterFor starts the engine if it has not, and counts a call in flight
// once pick, which runs with Engine.mu held, accepts it.
func (engine *Engine) enterFor(ctx context.Context, pick func(*live) (*liveRunner, error)) (*live, *liveRunner, error) {
	engine.mu.Lock()
	group, uses, err := engine.startLocked(ctx)
	defer engine.warnOfDrives(ctx, uses)
	defer engine.mu.Unlock()
	if err != nil {
		return nil, nil, err
	}
	runner, err := pick(group)
	if err != nil {
		return nil, nil, err
	}
	group.inflight++
	return group, runner, nil
}

func (e *Engine) leave() {
	e.mu.Lock()
	defer e.mu.Unlock()
	l := e.live
	l.inflight--
	if l.inflight == 0 && l.stopped && l.idle != nil {
		close(l.idle)
		l.idle = nil
	}
}

// prepareLive checks the pipelines and builds their runners. It runs with
// e.mu held. It also returns what is stored on which drive, as far as it
// came, for the caller to look at once it has let go of e.mu.
func (e *Engine) prepareLive(ctx context.Context) (*live, []driveUse, error) {
	if len(e.addErrs) > 0 {
		return nil, nil, errors.Join(e.addErrs...)
	}
	if e.cfg.checkpoints == "" {
		return nil, nil, errors.New("engine: no checkpoint location: use engine.Checkpoints(url)")
	}
	defs := e.defs
	upstreams, err := planDAG(defs)
	if err != nil {
		return nil, nil, err
	}
	root, err := storage.Open(e.storageContext(ctx), e.cfg.checkpoints)
	if err != nil {
		return nil, nil, fmt.Errorf("engine: open checkpoints: %w", err)
	}
	hold, err := acquireLease(ctx, root, e.cfg.checkpoints, e.cfg.leaseTTL, thisProcess)
	if err != nil {
		return nil, []driveUse{checkpointUse(root)}, err
	}
	prepared := false
	defer func() {
		if !prepared {
			hold.release(context.WithoutCancel(ctx))
		}
	}()
	uses := e.driveUses(ctx, root, defs)
	topo := &topology{defs: defs, upstreams: upstreams, buckets: map[string]storage.Bucket{}, runners: map[string]*liveRunner{}}
	l := &live{topo: topo, root: root, runID: newRunID(), hold: hold}
	l.stop, l.stopCancel = context.WithCancelCause(context.Background())
	l.cut, l.cutCancel = context.WithCancelCause(context.Background())
	l.hard, l.hardCancel = context.WithCancel(context.Background())
	if e.cfg.maxConcurrent > 0 {
		l.sem = make(chan struct{}, e.cfg.maxConcurrent)
	}
	memory, err := e.newMemory(len(defs))
	if err != nil {
		return nil, uses, err
	}
	for _, d := range defs {
		b, err := storage.Sub(root, d.name)
		if err != nil {
			return nil, uses, fmt.Errorf("engine: pipeline %s: checkpoints: %w", d.name, err)
		}
		topo.buckets[d.name] = b
		r := newRunner(e, d, b, l.sem, l.runID)
		r.memory = memory.pipeline()
		r.ev.history.held = hold.held
		r.markRefreshDone(true)
		topo.runners[d.name] = &liveRunner{r: r, turn: make(chan struct{}, 1)}
		d.status.Upstreams = upstreams[d.name]
		d.status.State = StatePending
		d.status.LastError = nil
	}
	// A FullRefresh option of Add, and markers left by a refresh that a
	// crash interrupted, apply to the first updates.
	markers, err := planRefresh(ctx, topo.buckets, defs, upstreams, func(d *pipelineDef) bool { return d.fullRefresh && !d.refreshed })
	if err != nil {
		return nil, uses, err
	}
	for name, m := range markers {
		lr := topo.runners[name]
		lr.r.refresh, lr.refreshPending = &m, true
	}
	prepared = true
	hold.keep(func(err error) {
		e.mu.Lock()
		l.lost, l.stopped = err, true
		e.mu.Unlock()
		l.stopCancel(err)
		l.cutCancel(err)
	})
	return l, uses, nil
}

// planLiveRefresh plans a full refresh of name and of the pipelines
// downstream of it, whose turns are all held.
func (e *Engine) planLiveRefresh(ctx context.Context, topo *topology, name string) error {
	// Plan over the cascade only: these are the runners whose turns are
	// held, so their fields can be written. Other pipelines with a refresh
	// marker got it with its runner set (at prepareLive, or by the refresh
	// that wrote it), and their updates may be running now.
	cascade := topo.downstream(name)
	defs := slices.DeleteFunc(slices.Clone(topo.defs), func(def *pipelineDef) bool { return !cascade[def.name] })
	markers, err := planRefresh(ctx, topo.buckets, defs, topo.upstreams, func(d *pipelineDef) bool { return d.name == name })
	if err != nil {
		return err
	}
	for n, m := range markers {
		lr := topo.runners[n]
		lr.r.refresh, lr.ready = &m, false // guarded by the turn
		e.mu.Lock()
		lr.refreshPending = true
		e.mu.Unlock()
	}
	return nil
}

// update runs one update of a pipeline whose turn is held.
func (e *Engine) update(ctx context.Context, l *live, lr *liveRunner, opts RunOptions) (UpdateResult, error) {
	r := lr.r
	start := time.Now()
	before := e.statusOf(r.def)
	res := UpdateResult{Pipeline: r.def.name}
	r.updateFirst = 0
	if opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, opts.Timeout, &TimeoutError{Pipeline: r.def.name, Timeout: opts.Timeout})
		defer cancel()
	}
	err := func() error {
		if r.draining() {
			return ErrStopped // Stop came while this update waited for its turn
		}
		r.setState(StateWaiting)
		if err := r.acquire(ctx); err != nil {
			return err
		}
		defer r.release()
		r.setState(StateRunning)
		// Table maintenance of the update's writes runs beside it, and
		// finish waits for it.
		r.startMaintainer(ctx)
		msg := "update"
		if opts.FullRefresh {
			msg = "update with full refresh"
		}
		started := Event{Type: EventRunStarted, Cause: opts.Cause, Reason: opts.Reason,
			FullRefresh: opts.FullRefresh, Settings: opts.Settings, Actor: opts.Actor, RunAs: opts.RunAs, Message: msg}
		if r.waitLog.quiet(r.waiting) {
			// An update of a pipeline that waits may write nothing at
			// all. Hold the event until the update has something to say.
			r.ev.hold(started)
		} else {
			r.ev.emit(started)
			// Write it now rather than with the first epoch. A reader of
			// the log is how the dashboard learns that an update runs,
			// and the first epoch of a slow update can be minutes away.
			r.ev.flush(r.eventContext(ctx))
		}
		r.yield = opts.Yield
		defer func() { r.yield = nil }()
		if !lr.ready {
			res.Started = true
			err := r.retry(ctx, 0, r.start)
			e.mu.Lock()
			lr.refreshPending = r.refresh != nil
			e.mu.Unlock()
			if err != nil {
				var we *waitingError
				if errors.As(err, &we) {
					r.setWaiting(we.reason)
				}
				return err
			}
			r.setWaiting("")
			lr.ready = true
		} else {
			r.updateDecisions()
		}
		return r.drain(ctx)
	}()
	if err != nil {
		// The graph may hold a half-applied epoch: start from the
		// checkpoints next time.
		lr.ready = false
	}
	res.State = r.finish(ctx, start, err)
	after := e.statusOf(r.def)
	res.Epochs, res.Rows = after.Epochs-before.Epochs, after.Rows-before.Rows
	if res.Epochs > 0 {
		res.FirstEpoch, res.LastEpoch = r.updateFirst, after.LastEpoch
	}
	res.Waiting = after.Waiting
	res.DurationMS = time.Since(start).Milliseconds()
	e.mu.Lock()
	r.def.status.Updates++
	last := res
	r.def.status.LastUpdate = &last
	e.mu.Unlock()
	if res.State == StateWaiting || res.State == StateCompleted {
		return res, nil
	}
	return res, r.result
}

func (e *Engine) statusOf(d *pipelineDef) Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	return d.status
}

// Stop ends the updates of an engine that runs them with RunPipeline. It
// drains the engine (see Drain): each running update finishes and commits
// the epoch it is in, starts no other, and returns ErrStopped, so the next
// start has nothing to replay. Stop waits until they return. If ctx ends
// first, Stop cuts the updates short: it stops them between steps, as a
// cancel of their context does, and cancels their commits too (which is
// safe: the epochs are replayed), and returns ctx's error once they
// return. Then it releases the checkpoint lease taken by Start or the
// first update. After Stop, Start and RunPipeline return ErrStopped. Stop
// of an engine that never started does nothing.
func (e *Engine) Stop(ctx context.Context) error {
	e.mu.Lock()
	l := e.live
	if l == nil {
		e.mu.Unlock()
		return nil
	}
	l.stopped = true
	var idle chan struct{}
	if l.inflight > 0 {
		if l.idle == nil {
			l.idle = make(chan struct{})
		}
		idle = l.idle
	}
	e.mu.Unlock()
	e.Drain()
	l.stopCancel(ErrStopped) // ends the waits of Create, Replace and of updates for their turn
	defer l.cutCancel(ErrStopped)
	if idle == nil {
		l.finish(ctx)
		return nil
	}
	select {
	case <-idle:
		l.finish(ctx)
		return nil
	case <-ctx.Done():
		l.cutCancel(ErrStopped)
		l.hardCancel()
		<-idle
		l.finish(ctx)
		return context.Cause(ctx)
	}
}

// finish releases what the runners' operators hold open, which for a
// pipeline with state on disk is its run files, and then the hold on the
// checkpoints. It runs once nothing is in flight, so no runner is using its
// graph or writing to the checkpoints.
func (group *live) finish(ctx context.Context) {
	for _, runner := range group.topo.runners {
		runner.r.replaceGraph(nil)
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), group.hold.ttl)
	defer cancel()
	group.hold.release(releaseCtx)
}

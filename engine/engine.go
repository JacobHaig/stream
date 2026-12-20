package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"

	// Register the s3:// scheme for checkpoint and table URLs.
	_ "github.com/uhstray-io/stream/storage/s3"
)

// ErrUpstreamFailed is the error (wrapped) of a Triggered pipeline that did
// not run because a pipeline it depends on failed or stopped.
var ErrUpstreamFailed = errors.New("engine: upstream pipeline failed")

// Engine runs pipelines. Create it with New, add pipelines with Add, then
// call Run. Status may be called at any time from any goroutine.
type Engine struct {
	cfg config

	mu      sync.Mutex
	defs    []*pipelineDef
	byName  map[string]*pipelineDef
	addErrs []error
	running bool
	live    *live // set by the first RunPipeline

	// Compiled schemas of dynamic tables by location, for pipelines that
	// read them before they have data.
	hintMu sync.Mutex
	hints  map[string]*row.Schema

	// memory is the memory limit of the current or the last run, nil
	// without one (see memory.go).
	memory atomic.Pointer[nodeMemory]

	warnedDrives sync.Map // of warnedDrive: the drive warnings given so far

	drain drainSignal // see Drain
}

// config holds the engine options.
type config struct {
	checkpoints   string
	log           *slog.Logger
	maxConcurrent int
	retries       int
	backoffMin    time.Duration
	backoffMax    time.Duration
	keep          int
	tables        tableStore
	hook          hookFunc // test hook, nil in production
	onEvent       func(Event)
	mask          func(string) string
	onFlush       func(pipeline string)
	opener        storage.Opener
	measureAlloc  bool
	tablePolicy   table.Policy
	historyEvery  time.Duration // how often at most a table drops its old history
	taps          *Taps
	memoryLimit   int64
	stateScratch  string
	lineage       bool
	auditors      []Auditor
	leaseTTL      time.Duration // how long a hold on the checkpoints lasts unrenewed

	eventRetention time.Duration // how long the event log keeps events, 0 for ever
}

// Option configures an Engine.
type Option func(*config)

// Checkpoints sets the URL under which each pipeline keeps its checkpoints
// and event log, in <url>/<pipeline>/. Any storage.Open URL works:
// a local path, file://, mem:// or s3://. It is required.
func Checkpoints(url string) Option { return func(c *config) { c.checkpoints = url } }

// Logger sets the logger for the event log. The default is slog.Default().
func Logger(l *slog.Logger) Option { return func(c *config) { c.log = l } }

// MaxConcurrentPipelines limits how many pipelines process data at the same
// time. A Continuous pipeline gives up its slot while it waits for its next
// pass. The default, 0, is no limit.
func MaxConcurrentPipelines(n int) Option { return func(c *config) { c.maxConcurrent = n } }

// Retries sets how many times a failed epoch is tried again before the
// pipeline is marked failed. The default is 3. Errors that cannot succeed on
// a retry (a Fail expectation, an append-only violation) are never retried.
func Retries(n int) Option { return func(c *config) { c.retries = n } }

// Backoff sets the delay before the first retry and the largest delay. The
// delay doubles after each failed attempt. The defaults are 500ms and 30s.
func Backoff(initial, max time.Duration) Option {
	return func(c *config) { c.backoffMin, c.backoffMax = initial, max }
}

// KeepCheckpoints sets how many committed epochs keep their offset, state
// and commit files. Older ones are deleted. The default is 10; values below
// 1 mean 1.
func KeepCheckpoints(n int) Option { return func(c *config) { c.keep = n } }

// EventRetention sets how long the event log keeps the events of an
// update. The default is 30 days, and 0 keeps them for ever. It is
// history.retention in stream.yaml.
//
// An update is deleted as a whole, once all of its events are older than
// that. Events are deleted in groups, so one can stay for an eighth of the
// retention longer. These stay with every event they have, however old they
// are: the newest update that ended, and an update that has not ended. An
// update that never ends so has a log that grows for as long as it runs.
// The usage a budget is measured from stays too. What an engine needs to
// recover is stored elsewhere (see KeepCheckpoints) and is not touched.
//
// A retention of events says nothing about how many updates a dashboard
// lists: that is observe.HistoryLimit, history.max_updates in stream.yaml.
func EventRetention(retention time.Duration) Option {
	return func(cfg *config) { cfg.eventRetention = max(retention, 0) }
}

// OnEvent calls f with every event as it is emitted, after the logger and
// before it is written to the event log files. f runs on the goroutine
// that made the event: the pipeline's own, or the one that maintains its
// managed tables. Two events of one pipeline never reach f at the same
// time, but pipelines running at the same time call it concurrently. It
// must be quick and must not call back into the engine's Run.
func OnEvent(f func(Event)) Option { return func(c *config) { c.onEvent = f } }

// Mask rewrites the text of every event before the logger, OnEvent or
// the event log files see it: every string field, at any depth. A
// service gives it the function that puts <secret:name> in place of each
// secret value, so that no file the engine writes holds a secret in
// clear (ADR-0028, ADR-0039). mask must be safe to call from several
// goroutines.
func Mask(mask func(string) string) Option { return func(c *config) { c.mask = mask } }

// WithTaps lets a watcher see the rows going through a running pipeline's
// nodes, through taps. A pipeline nobody watches pays one atomic load per
// epoch and nothing else, and a tap can never change what a pipeline
// computes or writes: it reads the batches an epoch has already made, after
// the epoch committed. The dashboard's data panel subscribes through the
// same tap set; the engine never imports the server.
func WithTaps(taps *Taps) Option { return func(cfg *config) { cfg.taps = taps } }

// OnEventsFlushed calls f with a pipeline's name after its buffered
// events have been written to the event log, so that a reader of the log
// can pick them up without waiting for its next poll. It runs on the
// pipeline's goroutine, so pipelines running at the same time call it
// concurrently; it must be quick, must not block and must not call back
// into the engine.
func OnEventsFlushed(f func(pipeline string)) Option { return func(c *config) { c.onFlush = f } }

// MeasureAllocations makes every epoch report what it allocated: the heap
// bytes and objects of each step in StageEvent, and of each operator in
// NodeEvent. It is for the memory harnesses in bench/, not for production.
//
// Three things come with it. The counters are the whole process's, so the
// figures are the epoch's only while one pipeline runs at a time. An
// operator's share can only be told apart while operators do not run at
// the same time, so this sets each pipeline's parallelism to 1: a run
// that measures operators is not a run that measures throughput. And the
// runtime moves these counters a span at a time, so a step that allocated
// a few hundred bytes can report 0: the figures are for epochs of
// thousands of rows, not for a handful.
func MeasureAllocations() Option { return func(cfg *config) { cfg.measureAlloc = true } }

// CaptureLineage makes every epoch record, beside each table it writes,
// which files of which source it read for that table. lineage.Versions
// then answers, for any committed version, exactly what produced it.
//
// It is off by default because it is the one part of lineage that costs
// an epoch anything: one small object per table per epoch, written in the
// epoch's sync group, so it is durable with the epoch and adds no flush.
// Column lineage needs none of this and is always there, derived from the
// definition (ADR-0017).
//
// The records expire with the table's own log cleanup, so their retention
// is the table's: seven days by default.
//
// This is the default for every pipeline of the engine. A pipeline that
// says otherwise, with Lineage or in its own definition
// (stream.CaptureLineage, or lineage.capture in stream.yaml), wins.
func CaptureLineage() Option { return func(cfg *config) { cfg.lineage = true } }

// ManagedTables makes the engine keep every table it writes small and
// quick to read, with policy. It is off by default (the zero
// table.Policy): maintenance deletes data past the retention period, and
// it changes the order of the live files, which is the order a snapshot
// returns rows in. table.DefaultPolicy returns settings that suit a table
// a pipeline appends to often.
//
// The work runs on its own goroutine, after an epoch commits, and never
// blocks or reorders a pipeline commit. What it does shows in the event
// log as table_maintenance events. ManageTable sets the policy of one
// table over this default.
func ManagedTables(policy table.Policy) Option {
	return func(cfg *config) { cfg.tablePolicy = policy }
}

// DefaultHistoryInterval is how often at most the engine drops the old
// history of a table that sets the pipelines.retention.* properties.
const DefaultHistoryInterval = time.Minute

// HistoryInterval sets how often at most the engine drops the old history
// of a table that sets the pipelines.retention.* properties: after a
// write, once this long has passed since the last time. Each time costs
// a listing of the table's log and data files. The default is
// DefaultHistoryInterval; 0 drops it after every write.
func HistoryInterval(interval time.Duration) Option {
	return func(cfg *config) { cfg.historyEvery = max(interval, 0) }
}

// Opener makes the engine open storage with o instead of the process
// default (storage.Open): the checkpoint location, and the storage of every
// pipeline (its tables, files and table feeds) that does not set its own
// opener (stream.Opener). Build o with s3.Opener to give the engine its own
// S3 endpoint and credentials. ReadEvents and ReadCheckpoint take the
// opener from their context: pass storage.Opener(ctx, o).
func Opener(o storage.Opener) Option { return func(c *config) { c.opener = o } }

// openerOf is implemented by pipelines that open storage with their own
// opener (stream.Pipeline with stream.Opener).
type openerOf interface {
	Opener() storage.Opener
}

// storageContext returns ctx with the engine's opener, for the checkpoint
// location.
func (e *Engine) storageContext(ctx context.Context) context.Context {
	if e.cfg.opener == nil {
		return ctx
	}
	return storage.WithOpener(ctx, e.cfg.opener)
}

// pipelineContext returns ctx with the opener of pipeline d (its own, else
// the engine's) and with d's name, so that a storage backend can charge
// the requests and bytes it serves to the pipeline that caused them.
func (e *Engine) pipelineContext(ctx context.Context, d *pipelineDef) context.Context {
	ctx = storage.WithPipeline(ctx, d.name)
	if p, ok := d.p.(openerOf); ok {
		if o := p.Opener(); o != nil {
			return storage.WithOpener(ctx, o)
		}
	}
	return e.storageContext(ctx)
}

// New returns an engine with no pipelines.
func New(opts ...Option) *Engine {
	cfg := config{
		retries:    3,
		backoffMin: 500 * time.Millisecond,
		backoffMax: 30 * time.Second,
		keep:       10,
		tables:     defaultTables,
		leaseTTL:   defaultLeaseTTL,

		historyEvery: DefaultHistoryInterval,

		eventRetention: defaultEventRetention,
	}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.log == nil {
		cfg.log = slog.Default()
	}
	cfg.keep = max(cfg.keep, 1)
	cfg.retries = max(cfg.retries, 0)
	cfg.backoffMin = max(cfg.backoffMin, 0)
	cfg.backoffMax = max(cfg.backoffMax, cfg.backoffMin)
	return &Engine{cfg: cfg, byName: map[string]*pipelineDef{}}
}

// Trigger says when a pipeline processes data.
type Trigger struct {
	continuous bool
	interval   time.Duration
}

// Triggered processes all data available when the pipeline starts (epoch by
// epoch, until no source has new data), then stops.
func Triggered() Trigger { return Trigger{} }

// Continuous processes all available data, waits interval, and does it
// again, until Run's context is canceled.
func Continuous(interval time.Duration) Trigger {
	return Trigger{continuous: true, interval: interval}
}

// String returns "triggered" or "continuous(<interval>)".
func (t Trigger) String() string {
	if t.continuous {
		return fmt.Sprintf("continuous(%s)", t.interval)
	}
	return "triggered"
}

// PipelineOption configures one pipeline added with Add.
type PipelineOption func(*pipelineDef)

// FullRefresh rebuilds the pipeline from the beginning of its sources on
// the first Run: it resets the extra sinks, drops the tables and deletes the
// checkpoints, and does the same for every pipeline of this engine that
// depends on it. Every extra sink must implement stream.ResettableSink.
// See the package documentation.
func FullRefresh() PipelineOption { return func(d *pipelineDef) { d.fullRefresh = true } }

// AdoptTables lets the pipeline write tables that another pipeline wrote
// last. Without it such a run fails with a *ForeignTableError, because the
// usual cause is a renamed pipeline: the new name has no checkpoints, so it
// would read its sources from the beginning and write every row into the
// table a second time.
//
// Pass it for the one run that takes the tables over, when that is what you
// mean: the pipeline was renamed and its data is to be kept. The run writes
// as itself, so from its first commit the tables are its own and later runs
// need the option no more. It does not reset anything; use FullRefresh to
// rebuild the data instead.
func AdoptTables() PipelineOption { return func(def *pipelineDef) { def.adoptTables = true } }

// ManageTable sets the maintenance policy of one of the pipeline's tables,
// over the engine's ManagedTables default. Pass the zero table.Policy to
// leave one table alone while the rest are managed.
func ManageTable(name string, policy table.Policy) PipelineOption {
	return func(def *pipelineDef) {
		if def.tablePolicies == nil {
			def.tablePolicies = map[string]table.Policy{}
		}
		def.tablePolicies[name] = policy
	}
}

// ForeignTableError reports that a table's latest commit came from another
// pipeline, so writing it now would most likely store the same rows twice.
type ForeignTableError struct {
	// Pipeline is the pipeline that is about to write the table.
	Pipeline string
	// Owner is the pipeline whose commit is the table's latest.
	Owner string
	// Table is the table's name in Pipeline, and Location is where it is
	// stored.
	Table, Location string
}

func (foreignTableError *ForeignTableError) Error() string {
	return fmt.Sprintf("table %s at %s was last written by pipeline %q, but this pipeline is %q: "+
		"writing it now would store its rows a second time. Rename the pipeline back to %q, "+
		"or pass engine.AdoptTables() to take the table over as %q, "+
		"or engine.FullRefresh() to rebuild it from the start of the sources.",
		foreignTableError.Table, foreignTableError.Location, foreignTableError.Owner, foreignTableError.Pipeline, foreignTableError.Owner, foreignTableError.Pipeline)
}

// DependsOn declares that the pipeline depends on the named pipelines, in
// addition to the dependencies the engine finds itself (a source that reads
// another pipeline's table). See the package documentation for what a
// dependency does.
func DependsOn(names ...string) PipelineOption {
	return func(d *pipelineDef) { d.dependsOn = append(d.dependsOn, names...) }
}

// UpdateTimeout stops a Triggered pipeline's run that takes longer than
// d, from when Run starts it, and fails it with a *TimeoutError (error
// kind timeout). Its committed epochs stay; the next run resumes from the
// last checkpoint. A Continuous pipeline has no single update to bound,
// so it ignores the option. RunPipeline takes RunOptions.Timeout instead.
func UpdateTimeout(d time.Duration) PipelineOption {
	return func(def *pipelineDef) { def.timeout = max(d, 0) }
}

// pipelineDef is one added pipeline.
type pipelineDef struct {
	name        string
	p           Pipeline
	trigger     Trigger
	fullRefresh bool
	adoptTables bool
	dependsOn   []string
	// timeout bounds a triggered run of the pipeline (UpdateTimeout).
	timeout   time.Duration
	refreshed bool // the full refresh was done; guarded by Engine.mu while the engine runs
	// tablePolicies are the per-table maintenance policies set with
	// ManageTable, over the engine's ManagedTables default.
	tablePolicies map[string]table.Policy
	// budget is what the pipeline may spend, and budgetSet says it came
	// from Budget rather than from the definition.
	budget    budget.Budget
	budgetSet bool
	// lineage says the pipeline's epochs record what they read. Add
	// resolves it; before that it holds what Lineage gave, and
	// lineageSet says that it was given.
	lineage    bool
	lineageSet bool

	status Status // guarded by Engine.mu

}

// Add adds a pipeline. It checks the pipeline definition (by building it)
// and returns an error if it is invalid, if a pipeline with the same name
// was added already, or if the engine is running. Run also returns every
// error of Add, so a program may ignore Add's result.
func (e *Engine) Add(p Pipeline, trigger Trigger, opts ...PipelineOption) error {
	err := e.add(p, trigger, opts)
	if err != nil {
		e.mu.Lock()
		e.addErrs = append(e.addErrs, err)
		e.mu.Unlock()
	}
	return err
}

func (e *Engine) add(p Pipeline, trigger Trigger, opts []PipelineOption) error {
	if isNil(p) {
		return errors.New("engine: Add: nil pipeline")
	}
	d := &pipelineDef{name: p.Name(), p: p, trigger: trigger}
	for _, o := range opts {
		o(d)
	}
	if trigger.continuous && trigger.interval <= 0 {
		return fmt.Errorf("engine: pipeline %s: Continuous interval must be positive, got %s", d.name, trigger.interval)
	}
	if err := d.resolve(e.cfg.lineage); err != nil {
		return fmt.Errorf("engine: %w", err)
	}
	sh, err := shapeOf(p)
	if err != nil {
		return fmt.Errorf("engine: %w", err)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.running || e.live != nil {
		return fmt.Errorf("engine: Add %s: the engine is running", d.name)
	}
	if _, ok := e.byName[d.name]; ok {
		return fmt.Errorf("engine: pipeline %s added twice", d.name)
	}
	d.status = Status{Pipeline: d.name, Trigger: trigger.String(), State: StatePending}
	d.status.describe(sh)
	e.defs = append(e.defs, d)
	e.byName[d.name] = d
	return nil
}

func isNil(pipeline Pipeline) bool {
	return pipeline == nil || reflect.ValueOf(pipeline).Kind() == reflect.Pointer && reflect.ValueOf(pipeline).IsNil()
}

// resolve checks the definition and works out the settings it may bring,
// where no option of Add gave them.
func (def *pipelineDef) resolve(lineageDefault bool) error {
	if err := check(def.p); err != nil {
		return err
	}
	def.budget = budgetOf(def.p, def)
	if err := def.budget.Validate(); err != nil {
		return fmt.Errorf("pipeline %s: %w", def.name, err)
	}
	def.lineage = lineageOf(def.p, def, lineageDefault)
	return nil
}

// Run runs every added pipeline, each in its own goroutine, and returns when
// all of them have stopped.
//
// Before anything starts, Run checks the whole set: every table has a
// location, no two tables share one, every DependsOn name exists, and the
// pipeline dependencies have no cycle. It reports every problem found, and
// every error of Add.
//
// A Triggered pipeline stops when it has processed the data available. A
// Continuous pipeline stops when ctx is canceled. A pipeline that fails
// stops without stopping the others. Run returns the errors of the failed
// pipelines joined (use errors.Is and errors.As), plus the context's error
// if ctx was canceled before a Triggered pipeline finished. Canceling ctx is
// the normal way to stop Continuous pipelines, and is not an error for them.
//
// Run may be called again after it returns; each pipeline then continues
// from its checkpoints. Run must not be called while it is running.
//
// While it runs, the engine holds the checkpoint location (ADR-0024): Run
// on another engine with the same location returns ErrCheckpointsInUse
// before it starts anything. An engine that stops without letting go, by
// a crash, keeps the location for 35 seconds. An engine that loses its
// hold stops its pipelines and returns ErrCheckpointsInUse.
func (e *Engine) Run(ctx context.Context) error {
	e.mu.Lock()
	if e.running {
		e.mu.Unlock()
		return errors.New("engine: Run is already running")
	}
	if e.live != nil {
		e.mu.Unlock()
		return errors.New("engine: Run: the engine runs updates with RunPipeline")
	}
	if len(e.addErrs) > 0 {
		err := errors.Join(e.addErrs...)
		e.mu.Unlock()
		return err
	}
	e.running = true
	defs := slices.Clone(e.defs)
	e.mu.Unlock()
	defer func() {
		e.mu.Lock()
		e.running = false
		e.mu.Unlock()
	}()

	if e.cfg.checkpoints == "" {
		return errors.New("engine: no checkpoint location: use engine.Checkpoints(url)")
	}
	upstreams, err := planDAG(defs)
	if err != nil {
		return err
	}
	root, err := storage.Open(e.storageContext(ctx), e.cfg.checkpoints)
	if err != nil {
		return fmt.Errorf("engine: open checkpoints: %w", err)
	}
	hold, err := acquireLease(ctx, root, e.cfg.checkpoints, e.cfg.leaseTTL, thisProcess)
	if err != nil {
		e.warnOfDrives(ctx, []driveUse{checkpointUse(root)})
		e.stoppedIfCanceled(ctx, defs)
		return err
	}
	// Let go once every pipeline has stopped writing (the deferred calls
	// run after the wait below).
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.cfg.leaseTTL)
		defer cancel()
		hold.release(releaseCtx)
	}()
	outer := ctx
	ctx, cancelRun := context.WithCancelCause(ctx)
	defer cancelRun(nil)
	hold.keep(cancelRun)
	e.warnOfDrives(ctx, e.driveUses(ctx, root, defs))

	memory, err := e.newMemory(len(defs))
	if err != nil {
		return err
	}
	var sem chan struct{}
	if e.cfg.maxConcurrent > 0 {
		sem = make(chan struct{}, e.cfg.maxConcurrent)
	}
	runID := newRunID()
	buckets := make(map[string]storage.Bucket, len(defs))
	for _, d := range defs {
		b, err := storage.Sub(root, d.name)
		if err != nil {
			return fmt.Errorf("engine: pipeline %s: checkpoints: %w", d.name, err)
		}
		buckets[d.name] = b
	}
	refresh, err := planRefresh(ctx, buckets, defs, upstreams, func(d *pipelineDef) bool { return d.fullRefresh && !d.refreshed })
	if err != nil {
		e.stoppedIfCanceled(ctx, defs)
		return err
	}
	runners := make(map[string]*runner, len(defs))
	for _, d := range defs {
		r := newRunner(e, d, buckets[d.name], sem, runID)
		r.memory = memory.pipeline()
		r.ev.history.held = hold.held
		if m, ok := refresh[d.name]; ok {
			r.refresh = &m
		} else {
			r.markRefreshDone(true)
		}
		runners[d.name] = r
	}
	for _, d := range defs {
		r := runners[d.name]
		for _, up := range upstreams[d.name] {
			r.upstreams = append(r.upstreams, runners[up])
		}
		e.setStatus(d, func(s *Status) {
			s.Upstreams = upstreams[d.name]
			s.State = StatePending
			s.LastError = nil
		})
	}

	var wg sync.WaitGroup
	for _, d := range defs {
		wg.Go(func() { runners[d.name].run(e.pipelineContext(ctx, d)) })
	}
	wg.Wait()

	var errs []error
	stopped := false
	for _, d := range defs {
		r := runners[d.name]
		switch {
		case r.result == nil:
		case r.stopped:
			if !d.trigger.continuous {
				stopped = true
			}
		default:
			errs = append(errs, fmt.Errorf("pipeline %s: %w", d.name, r.result))
		}
	}
	if lost := hold.lostErr(); lost != nil {
		errs = append(errs, lost)
	} else if stopped {
		errs = append(errs, context.Cause(outer))
	}
	return errors.Join(errs...)
}

// stoppedIfCanceled marks every pipeline stopped if ctx has ended: Run
// gave up before it started them because it was canceled.
func (e *Engine) stoppedIfCanceled(ctx context.Context, defs []*pipelineDef) {
	if ctx.Err() == nil {
		return
	}
	for _, def := range defs {
		e.setStatus(def, func(status *Status) { status.State = StateStopped })
	}
}

// isContextError reports whether err is the end of a context and nothing
// more: the error a step returns because the run was stopped, rather than
// one that says something about the data.
func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// State is the state of a pipeline.
type State string

// The pipeline states.
const (
	// StatePending: added, and not started in the current Run (or Run was
	// not called yet).
	StatePending State = "pending"
	// StateWaiting: waiting for upstream pipelines, for a free slot, or
	// (Status.Waiting) for input data that a dynamic pipeline needs to
	// compile.
	StateWaiting State = "waiting"
	// StateRunning: processing epochs.
	StateRunning State = "running"
	// StateIdle: a Continuous pipeline that has caught up and waits for its
	// next pass.
	StateIdle State = "idle"
	// StateCompleted: a Triggered pipeline that processed all available
	// data.
	StateCompleted State = "completed"
	// StateFailed: the pipeline stopped with an error (see LastError).
	StateFailed State = "failed"
	// StateStopped: the pipeline stopped because Run's context was
	// canceled.
	StateStopped State = "stopped"
)

// Status is a snapshot of one pipeline.
type Status struct {
	Pipeline string
	// Trigger is "triggered" or "continuous(<interval>)".
	Trigger string
	State   State
	// Upstreams are the pipelines this one depends on, explicit and found,
	// sorted. Set when Run starts.
	Upstreams []string
	// LastEpoch is the last committed epoch, including epochs committed
	// before this engine started.
	LastEpoch uint64
	// LastCommit is when LastEpoch was committed by this engine.
	LastCommit time.Time
	// LastError is the error that failed the pipeline, or the last
	// retryable error of the current epoch.
	LastError error
	// Waiting is why a dynamic pipeline waits for its input, such as
	// "waiting for data from raw: table silver: column user_id does not
	// exist; the input has no columns yet". Empty when it does not wait.
	Waiting string
	// Epochs is the number of epochs this engine committed.
	Epochs int64
	// Rows is the number of changes this engine wrote to the pipeline's
	// tables.
	Rows int64
	// Retries is the number of failed attempts that were retried.
	Retries int64
	// Updates is the number of updates run with RunPipeline, and
	// LastUpdate their last result.
	Updates    int64
	LastUpdate *UpdateResult
	// Tables has one entry per table, in the pipeline's order, with
	// totals over the epochs this engine committed.
	Tables []TableStatus
}

// TableStatus is the running totals of one table over the epochs this
// engine committed. Failed attempts are not counted, so a retried epoch
// counts once.
type TableStatus struct {
	Name     string
	Location string
	// Rows is the number of changes written to the table.
	Rows int64
	// Expectations has the pass and fail counts of each expectation, in
	// the order they were declared. It is empty until the first commit.
	Expectations []ExpectationStatus
	// Gates has the result of each table-level gate as the last committed
	// epoch measured it, in the order they were declared. A gate is a
	// statement about the whole table, so the latest result replaces the
	// one before it instead of adding to it.
	Gates []GateEvent
	// Quarantined is the rows the table's Quarantine expectations kept out
	// of the table and wrote to its quarantine table.
	Quarantined int64
	// Decision and Reason say what the engine decided for the table when
	// the pipeline last started or updated (see Decision). A typed table
	// is new on its first run, then unchanged, or full_refresh.
	Decision Decision
	Reason   string
}

// ExpectationStatus counts the rows that passed and failed one expectation.
// Rows are counted by weight.
type ExpectationStatus struct {
	Name   string
	Policy string // "warn", "drop", "quarantine" or "fail"
	Passed int64
	Failed int64
	// Dropped and Quarantined are the failed rows this expectation kept
	// out of the table, and of those the ones written to the table's
	// quarantine table. Both are zero for a warn or fail expectation.
	Dropped     int64
	Quarantined int64
}

// addEpoch adds the table results of one committed epoch to the totals.
func (s *Status) addEpoch(tables []TableEvent) {
	for _, te := range tables {
		i := slices.IndexFunc(s.Tables, func(ts TableStatus) bool { return ts.Name == te.Name })
		if i < 0 {
			s.Tables = append(s.Tables, TableStatus{Name: te.Name})
			i = len(s.Tables) - 1
		}
		ts := &s.Tables[i]
		ts.Rows += int64(te.Rows)
		ts.Quarantined += te.Quarantined
		if len(te.Gates) > 0 {
			ts.Gates = slices.Clone(te.Gates)
		}
		for _, x := range te.Expectations {
			j := slices.IndexFunc(ts.Expectations, func(es ExpectationStatus) bool { return es.Name == x.Name })
			if j < 0 {
				ts.Expectations = append(ts.Expectations, ExpectationStatus{Name: x.Name, Policy: x.Policy})
				j = len(ts.Expectations) - 1
			}
			ts.Expectations[j].Passed += x.Passed
			ts.Expectations[j].Failed += x.Failed
			ts.Expectations[j].Dropped += x.Dropped
			ts.Expectations[j].Quarantined += x.Quarantined
		}
	}
}

// Status returns a snapshot of every pipeline, in the order they were added.
func (e *Engine) Status() []Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Status, len(e.defs))
	for i, d := range e.defs {
		out[i] = d.status
		out[i].Upstreams = slices.Clone(d.status.Upstreams)
		out[i].Tables = slices.Clone(d.status.Tables)
		for j := range out[i].Tables {
			out[i].Tables[j].Expectations = slices.Clone(out[i].Tables[j].Expectations)
			out[i].Tables[j].Gates = slices.Clone(out[i].Tables[j].Gates)
		}
	}
	return out
}

// setStatus updates the status of a pipeline under the engine lock.
func (e *Engine) setStatus(d *pipelineDef, f func(*Status)) {
	e.mu.Lock()
	f(&d.status)
	e.mu.Unlock()
}

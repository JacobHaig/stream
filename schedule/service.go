// Package schedule runs pipelines as a long-lived service: each pipeline
// has a trigger (every, on_arrival, continuous, cron, manual, once), the
// service checks its sources cheaply and runs an update when there is new
// input, wakes pipelines when an upstream pipeline commits a table they
// read, and can pause, resume, run now, full refresh and cancel.
//
// OnArrival is the trigger for a folder that files land in: it looks a few
// times a second, which costs about one stat while nothing arrives, and
// starts an epoch once the new input has stopped changing. Every is the
// trigger for a slower, fixed beat.
//
// The service drives package engine through its public API: one
// long-lived engine holds every pipeline (as Triggered), and each update is
// one Engine.RunPipeline call. Between updates the engine keeps each
// pipeline's compiled graph and operator state in memory, so an update only
// reads what is new. Exactly-once output comes from the engine's
// checkpoints, so a canceled or interrupted update resumes safely at the
// next one.
//
// Dependencies between pipelines come from their table sources (a pipeline
// that reads a table another pipeline of the service writes) and from
// DependsOn. At start, a pipeline's first update waits until its upstreams
// finished their first update. A full refresh cascades to every pipeline
// downstream, which refreshes after its upstreams did.
package schedule

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/notify"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/table"
)

// Errors of the control methods.
var (
	ErrUnknownPipeline = errors.New("schedule: unknown pipeline")
	ErrNotRunning      = errors.New("schedule: no update is running or queued")
	ErrStopped         = errors.New("schedule: the service is not running")
)

// Service runs pipelines on their triggers. Make it with New, add
// pipelines with Add, then call Run. While it runs, Create adds a pipeline
// and Replace changes one.
type Service struct {
	cfg config
	rec *observe.Recorder
	met *observe.Metrics

	mu      sync.Mutex
	pipes   []*pipe
	byName  map[string]*pipe
	running bool
	ran     bool // Run was called: a service runs once
	stopped bool // Run's context was canceled: no new updates
	started time.Time
	ready   bool
	// slots are the slots of MaxConcurrentUpdates, nil without a limit;
	// poolSlots those of each compute pool with a limit, and poolRunning
	// counts the running updates of each pool.
	slots       *slotQueue
	poolSlots   map[string]*slotQueue
	poolRunning map[string]int
	// checking holds a slot for each source check that runs; nil is no
	// limit (MaxConcurrentChecks).
	checking chan struct{}
	runs     int // updates running now
	rows     int64
	// eng runs every update: one long-lived engine for the service's
	// pipelines, built by Run. Between updates it keeps each pipeline's
	// compiled graph and state in memory.
	eng *engine.Engine
	// events feeds the recorder from the durable event log. The engine
	// writes the log and the recorder reads it, so the run model is a
	// projection of what is stored, not of what this process remembers.
	events *observe.LogSource
	// fresh measures the tables that declared a freshness bound; nil when
	// none did.
	fresh   *freshChecker
	freshWG sync.WaitGroup
	// windows are the maintenance windows; maintStop ends their watch.
	windows   []*window
	maintStop context.CancelFunc
	// tableStop ends the table maintenance watch, and tableWake wakes it
	// when a pipeline goes idle.
	tableStop context.CancelFunc
	tableWake chan struct{}
	runCtx    context.Context
	// backfills are the running backfills, by pipeline (backfill.go).
	backfills map[string]*backfillRun
	replacing *pipe         // reserves one definition and serializes topology changes
	swapDone  chan struct{} // closed when Engine.Replace and publication finish
	hard      context.Context
	loops     int        // pipeline loops running
	loopsDone *sync.Cond // on s.mu: a loop ended or Run's context did
}

type config struct {
	checkpoints string
	log         *slog.Logger
	engineOpts  []engine.Option
	idle        time.Duration
	grace       time.Duration
	maxRunning  int
	maxChecks   int
	// pools are the declared compute pools and their limits (0: none),
	// poolOrder the order they were declared in.
	pools       map[string]int
	poolOrder   []string
	failBackoff time.Duration
	unready     int
	// Apply the startup check to live replacements in configured services.
	validateFreshnessOnReplace bool
	// freshCheck is how often the freshness checker measures the declared
	// tables, and now is the clock it reads (the tests give it a fake
	// one). notifier gets the notices of failures, freshness changes and
	// budget holds.
	freshCheck time.Duration
	now        func() time.Time
	notifier   *notify.Notifier
	// windows are the maintenance windows, checked at least every
	// maintCheck.
	windows    []MaintenanceWindow
	maintCheck time.Duration
	// tableCheck is how often the table maintenance watch looks for due
	// tiers (tablemaint.go).
	tableCheck time.Duration
}

// Option configures a Service.
type Option func(*config)

// Checkpoints sets the checkpoint location of every pipeline (required).
func Checkpoints(url string) Option { return func(c *config) { c.checkpoints = url } }

// Logger sets the logger; the default is slog.Default().
func Logger(l *slog.Logger) Option { return func(c *config) { c.log = l } }

// EngineOptions adds options to the engine of every update (Retries,
// Backoff, KeepCheckpoints ...). Checkpoints, Logger and OnEvent are set by
// the service.
func EngineOptions(opts ...engine.Option) Option {
	return func(c *config) { c.engineOpts = append(c.engineOpts, opts...) }
}

// ContinuousIdle sets how long a Continuous pipeline waits after a check
// that found nothing new. The default is 1s.
func ContinuousIdle(d time.Duration) Option { return func(c *config) { c.idle = d } }

// ShutdownGrace sets how long Run waits, after its context is canceled,
// for running updates to stop: each finishes the epoch it is in, commits
// it and starts no other (engine.Engine.Stop), so the next start has
// nothing to replay. After the grace they are cut between steps, and
// their commits too. The default is 10s; 0 cuts at once. Either is safe:
// the next start resumes from the last checkpoint and replays an
// unfinished epoch.
func ShutdownGrace(d time.Duration) Option { return func(c *config) { c.grace = d } }

// MaxConcurrentUpdates limits how many updates run at once; 0 (the
// default) is no limit.
func MaxConcurrentUpdates(n int) Option { return func(c *config) { c.maxRunning = n } }

// MaxConcurrentChecks limits how many source checks run at once; 0 (the
// default) is no limit. Each check reads a checkpoint and asks each source
// for its latest offset, which waits on storage. Without a limit, every
// pipeline whose trigger fires checks at once, and a service of thousands
// of pipelines sends thousands of file calls to one disk together. Those
// calls hold an OS thread each, and they delay the engine's own lease
// renewal until it lapses. A pipeline whose check waits for a slot checks
// late; its trigger is counted from when the check was due.
func MaxConcurrentChecks(limit int) Option { return func(cfg *config) { cfg.maxChecks = limit } }

// FailureBackoff sets the first delay before a failed pipeline is tried
// again without new input; it doubles up to 10 minutes. The default is 30s.
func FailureBackoff(d time.Duration) Option { return func(c *config) { c.failBackoff = d } }

// UnreadyAfter sets after how many failed updates in a row a pipeline makes
// the service not ready (Ready). The default is 3.
func UnreadyAfter(n int) Option { return func(c *config) { c.unready = max(n, 1) } }

// FreshnessCheck sets how often the freshness checker measures the tables
// that declared a bound. The default is 5s. A service whose pipelines
// declare no bound starts no checker, whatever this says.
func FreshnessCheck(interval time.Duration) Option {
	return func(cfg *config) { cfg.freshCheck = max(interval, time.Millisecond) }
}

// Notifications gives the service a notifier: it sends a notice for every
// failed update (update_failed), freshness level change (freshness_warn,
// freshness_breach, freshness_recovered), budget hold (budget_held) and
// maintenance window (maintenance_started, maintenance_ended). Sending
// never blocks the service, and never changes what a pipeline commits.
// The caller closes the notifier after Run returns.
func Notifications(notifier *notify.Notifier) Option {
	return func(cfg *config) { cfg.notifier = notifier }
}

// Clock replaces the wall clock the freshness checker reads. It is for
// tests, which move time themselves instead of waiting.
func Clock(now func() time.Time) Option {
	return func(cfg *config) {
		if now != nil {
			cfg.now = now
		}
	}
}

// New returns a service. rec receives the run model of every update; m (may
// be nil) gets the scheduler's metrics. If rec is nil, the service makes
// one.
func New(rec *observe.Recorder, m *observe.Metrics, opts ...Option) *Service {
	cfg := config{log: slog.Default(), idle: time.Second, grace: 10 * time.Second, failBackoff: 30 * time.Second,
		unready: 3, freshCheck: DefaultFreshnessCheck, now: time.Now,
		maintCheck: DefaultMaintenanceCheck, tableCheck: DefaultTableMaintenanceCheck}
	for _, o := range opts {
		o(&cfg)
	}
	if rec == nil {
		rec = observe.NewRecorder(observe.WithMetrics(m))
	}
	s := &Service{cfg: cfg, rec: rec, met: m, byName: map[string]*pipe{}}
	if cfg.maxRunning > 0 {
		s.slots = newSlotQueue("", cfg.maxRunning)
	}
	s.poolSlots, s.poolRunning = map[string]*slotQueue{}, map[string]int{}
	for name, limit := range cfg.pools {
		if limit > 0 {
			s.poolSlots[name] = newSlotQueue(name, limit)
		}
		if m != nil {
			m.PoolSlots.With(name).Set(float64(limit))
			m.PoolSlotsInUse.With(name).Set(0)
		}
	}
	for _, win := range cfg.windows {
		s.windows = append(s.windows, &window{MaintenanceWindow: win})
	}
	if cfg.maxChecks > 0 {
		s.checking = make(chan struct{}, cfg.maxChecks)
	}
	return s
}

// Recorder returns the service's recorder.
func (s *Service) Recorder() *observe.Recorder { return s.rec }

// Checkpoints returns the checkpoint location.
func (s *Service) Checkpoints() string { return s.cfg.checkpoints }

// pipe is one pipeline of the service.
type pipe struct {
	s          *Service
	published  []byte                          // the last snapshot published (JSON), to skip repeats
	planned    map[uint64][]engine.SourceEvent // source ranges of the running update's epochs
	name       string
	p          engine.Pipeline
	trig       Trigger
	configured Trigger // trigger before a freshness mode takes over
	generation uint64  // identifies the definition used by a slow Redescribe
	working    bool    // loop is checking input, waiting for upstreams or running an update
	measuring  bool    // freshness checker is reading this definition
	origin     string
	path       string
	compute    string // the compute pool; "" is DefaultPool
	dependsOn  []string
	info       *observe.PipelineInfo
	wake       chan struct{}
	firstDone  chan struct{} // closed after the first update (any outcome)

	// fresh is the pipeline's freshness declaration; every table that
	// declares none of its own inherits it. deferred is set when its mode
	// batches upstream changes instead of following them.
	fresh    freshness.Declaration
	deferred bool

	// The settle window of an on_arrival trigger, touched only by the
	// pipeline's own loop (see settled).
	arrival      map[string][]byte // the latest offsets the last check read
	arrivalAt    time.Time         // when those offsets were first seen
	arrivalSince time.Time         // when the input first differed from the committed offsets

	// Guarded by Service.mu.
	state       observe.PipelineState
	paused      bool
	next        time.Time
	upstreams   []string
	downstreams []string
	request     *request // an update asked for, not started yet
	queued      *observe.Queued
	cancel      context.CancelFunc // of the running or queued update
	updateCtx   context.Context    // of the running or queued update
	canceled    bool               // cancel was asked for the current update
	waiting     string
	lastErr     string
	failures    int
	lastFail    time.Time
	sources     map[string]*observe.SourceStatus
	stateBytes  int64
	nodeState   []observe.NodeState // per node, at the last checkpoint read
	done        bool                // a once pipeline that ran
	refreshing  bool                // a full refresh is pending or running
	// base is the pipeline's own definition while a run with its own
	// settings (RunWith) has another one installed; override describes
	// that run. Both are nil otherwise.
	base     *definition
	override *observe.RunOverride
	// restoring serializes restore, which the update of a run with its
	// own settings calls when it ends and the next update calls again in
	// case that one failed.
	restoring sync.Mutex
	// settings is the content hash of the pipeline's effective settings,
	// which each update records (see Change). wanted counts
	// the changes that wait for the pipeline's idle point (reserveWait).
	// refreshAtStart, when set, is the reason of a full refresh the
	// pipeline runs first when the service starts.
	settings       string
	wanted         int
	refreshAtStart string
	// yield, while an update of the pipeline's own runs, is closed to end
	// it between two epochs when a change waits (engine.RunOptions.Yield).
	yield chan struct{}

	// The pipeline's cost budget (see budget.go). budget is what it
	// declared; the rest is where it stands, read from the event log at
	// start and followed from the engine's events after that.
	budget       budget.Budget
	budgetStatus []budget.Status
	budgetState  budget.State
	budgetHeld   bool // a limit holds the pipeline: it is paused for budget
	// gatePaused says why a gate paused the pipeline (a PAUSE PIPELINE
	// level), "" when none did. Resume clears it.
	gatePaused    string
	budgetLimit   budget.Limit
	budgetAuto    bool      // the holding limit resumes by itself at the window reset
	budgetUntil   time.Time // when that window resets
	throttled     bool      // a throttling limit is over: check less often
	throttleUntil time.Time
	// freshness is the state of each table of the pipeline that declared
	// a freshness bound (empty when none did).
	freshness []observe.FreshnessStatus

	// policy is the pipeline's update timeout, retries and priority.
	// gaveUp, when set, says why the pipeline stopped trying a failed
	// update by itself: only a person's run, a full refresh, Resume or a
	// settings change starts it again.
	policy Policy
	gaveUp string
	// maintenance is the open maintenance window that holds the pipeline,
	// or nil.
	maintenance *window
}

// request is an update asked for by a person, an upstream or the start.
type request struct {
	updateID    int64 // a replacement opens its manual update before waking the loop
	cause       string
	reason      string
	fullRefresh bool
	since       time.Time
	// actor names who asked for the update (By); empty for the
	// service's own.
	actor string
	// definition, when set, is the definition RunWith gave this update
	// alone. The update installs it once it has its slots and puts the
	// pipeline's own back as soon as it ends, so while it waits, and after
	// it, the pipeline checks its own sources. generation is the
	// pipeline's generation when the run was asked for: a definition
	// installed since then makes the run refuse to start.
	definition *definition
	generation uint64
	// pool, when set, is the compute pool this update takes a slot of
	// instead of the pipeline's own.
	pool string
	// settings, when set, is the content hash of the settings of a run
	// with its own (RunOptions.Settings), recorded instead of the
	// pipeline's.
	settings string
}

// PipelineOption configures a pipeline added with Add.
type PipelineOption func(*pipe)

// DependsOn adds dependencies on other pipelines of the service, besides
// the ones found through table sources.
func DependsOn(names ...string) PipelineOption {
	return func(p *pipe) { p.dependsOn = append(p.dependsOn, names...) }
}

// Freshness declares the pipeline's freshness service level: how far
// behind its sources its tables may fall, and how the engine keeps them
// current. Every table of the pipeline that sets no freshness.* property
// of its own inherits it.
//
// A declaration with a mode takes the pipeline's triggering over: eager
// runs an update as soon as upstream input lands, and deferred collects
// upstream changes and runs them in one pass on the declared interval. The
// user declares the trait and the mode; the service does the triggering.
func Freshness(declaration freshness.Declaration) PipelineOption {
	return func(pipeline *pipe) { pipeline.fresh = declaration }
}

// RefreshAtStart makes the pipeline's first update a full refresh, with
// reason as its reason, which cascades downstream as FullRefresh does. A
// settings change that needed a full refresh uses it when the service
// stopped before the refresh completed.
func RefreshAtStart(reason string) PipelineOption {
	return func(pipeline *pipe) { pipeline.refreshAtStart = reason }
}

// Origin describes where the pipeline comes from, for the dashboard:
// "sql" with the folder, "dataframe" or "typed". The default is found
// from the definition (dataframe or typed).
func Origin(origin, path string) PipelineOption {
	return func(p *pipe) { p.origin, p.path = origin, path }
}

// Add adds a pipeline (built with the DataFrame API, loaded from SQL, or a
// typed pipeline) with its trigger. It describes the pipeline (compiling
// it if it can; a pipeline whose input is not there yet still works).
func (s *Service) Add(ctx context.Context, p engine.Pipeline, t Trigger, opts ...PipelineOption) error {
	if p == nil {
		return errors.New("schedule: Add: nil pipeline")
	}
	pp, err := s.newPipe(ctx, p, t, opts)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		return fmt.Errorf("schedule: Add %s: the service is running", pp.name)
	}
	if _, ok := s.byName[pp.name]; ok {
		return fmt.Errorf("schedule: pipeline %s added twice", pp.name)
	}
	s.pipes = append(s.pipes, pp)
	s.byName[pp.name] = pp
	s.rec.Register(pp.info, pp.configured.String())
	return nil
}

// newPipe checks the trigger, describes the pipeline and applies the
// options, for Add and Create.
func (s *Service) newPipe(ctx context.Context, p engine.Pipeline, t Trigger, opts []PipelineOption) (*pipe, error) {
	if t.kind == "every" && t.interval <= 0 {
		return nil, fmt.Errorf("schedule: pipeline %s: every needs a positive interval", p.Name())
	}
	// A cron that matches no time gives the pipeline no next check and no
	// error: it would sit idle for the life of the service. ParseCron
	// refuses those, so this catches a Cron built another way.
	if t.kind == "cron" && (t.cron == nil || t.cron.Next(time.Now()).IsZero()) {
		return nil, fmt.Errorf("schedule: pipeline %s: the cron trigger matches no time in the next five years, so it would never run", p.Name())
	}
	info, err := observe.Describe(ctx, p)
	if err != nil {
		return nil, fmt.Errorf("schedule: pipeline %s: %w", p.Name(), err)
	}
	pp := &pipe{s: s, name: p.Name(), p: p, trig: t, configured: t, info: info, wake: make(chan struct{}, 1),
		firstDone: make(chan struct{}), state: observe.PipelineIdle, sources: map[string]*observe.SourceStatus{},
		budget: engine.BudgetOf(p), budgetState: budget.StateOK}
	if err := pp.budget.Validate(); err != nil {
		return nil, fmt.Errorf("schedule: pipeline %s: %w", pp.name, err)
	}
	for _, o := range opts {
		o(pp)
	}
	if pp.origin == "" {
		pp.origin = info.Origin
	}
	if err := pp.applyFreshness(); err != nil {
		return nil, err
	}
	info.Origin, info.Path = pp.origin, pp.path
	for _, src := range info.Sources {
		pp.sources[src.Name] = &observe.SourceStatus{Name: src.Name, Kind: src.Kind, Path: src.Path}
	}
	return pp, nil
}

// Names returns the pipeline names in the order they were added.
func (s *Service) Names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.pipes))
	for i, p := range s.pipes {
		out[i] = p.name
	}
	return out
}

// Pipeline returns the definition of a pipeline.
func (s *Service) Pipeline(name string) (engine.Pipeline, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.byName[name]; ok {
		return p.p, true
	}
	return nil, false
}

// plan finds the dependencies between pipelines and checks them.
func (s *Service) plan() (map[string]string, error) {
	owner := map[string]string{} // normalized table location -> pipeline
	var errs []error
	for _, p := range s.pipes {
		for _, t := range p.info.Tables {
			if t.Location == "" {
				continue
			}
			loc := table.NormalizeLocation(t.Location)
			if o, ok := owner[loc]; ok && o != p.name {
				errs = append(errs, fmt.Errorf("schedule: pipelines %s and %s both write %s", o, p.name, t.Location))
			}
			owner[loc] = p.name
		}
	}
	for _, p := range s.pipes {
		ups := []string{}
		for _, n := range p.dependsOn {
			if s.byName[n] == nil {
				errs = append(errs, fmt.Errorf("schedule: pipeline %s depends on %s, which was not added", p.name, n))
				continue
			}
			if n != p.name {
				ups = append(ups, n)
			}
		}
		for _, src := range p.info.Sources {
			if src.TableLocation == "" {
				continue
			}
			if o, ok := owner[table.NormalizeLocation(src.TableLocation)]; ok && o != p.name {
				ups = append(ups, o)
			}
		}
		slices.Sort(ups)
		p.upstreams = slices.Compact(ups)
	}
	for _, p := range s.pipes {
		p.downstreams = []string{}
		for _, q := range s.pipes {
			if slices.Contains(q.upstreams, p.name) {
				p.downstreams = append(p.downstreams, q.name)
			}
		}
	}
	// Cycles.
	state := map[string]int{}
	var visit func(n string, path []string) []string
	visit = func(n string, path []string) []string {
		switch state[n] {
		case 1:
			return append(path, n)
		case 2:
			return nil
		}
		state[n] = 1
		for _, up := range s.byName[n].upstreams {
			if c := visit(up, append(path, n)); c != nil {
				return c
			}
		}
		state[n] = 2
		return nil
	}
	for _, p := range s.pipes {
		if c := visit(p.name, nil); c != nil {
			errs = append(errs, fmt.Errorf("schedule: pipeline dependencies have a cycle: %s", strings.Join(c, " <- ")))
			break
		}
	}
	return owner, errors.Join(errs...)
}

// setLayers sets the table layers of every pipeline, counting the depth of
// the tables they read in other pipelines (with s.mu held). A
// PipelineInfo is never changed once others may read it (the recorder
// reads it under its own lock): a pipeline whose layers change gets a new
// copy, registered with the recorder again.
func (s *Service) setLayers(owner map[string]string) {
	done := map[string]bool{}
	var visit func(p *pipe, stack []string)
	visit = func(p *pipe, stack []string) {
		if done[p.name] || slices.Contains(stack, p.name) {
			return
		}
		srcDepth := map[string]int{}
		for _, src := range p.info.Sources {
			srcDepth[src.Name] = -1
			if src.TableLocation == "" {
				continue
			}
			loc := table.NormalizeLocation(src.TableLocation)
			o, ok := owner[loc]
			if !ok || o == p.name {
				continue
			}
			up := s.byName[o]
			visit(up, append(stack, p.name))
			for _, t := range up.info.Tables {
				if table.NormalizeLocation(t.Location) == loc {
					srcDepth[src.Name] = t.Depth
				}
			}
		}
		info := p.info.Clone()
		observe.SetLayers(info, func(src string) int { return srcDepth[src] })
		changed := false
		for i, t := range info.Tables {
			old := p.info.Tables[i]
			changed = changed || t.Depth != old.Depth || t.Layer != old.Layer
		}
		if changed {
			p.info = info
			s.rec.Register(info, p.trig.String())
		}
		done[p.name] = true
	}
	for _, p := range s.pipes {
		visit(p, nil)
	}
}

// Run runs the service until ctx is canceled (or, when every pipeline is
// Once, until they all ran). A service with no pipelines serves until ctx
// is canceled, so that Create can add them. It returns nil on a clean shutdown. All
// updates run on one long-lived engine, which keeps each pipeline's graph
// and state in memory between updates. Run takes the checkpoint lease
// before loading history, even for manual pipelines. If another engine
// holds it, Run returns engine.ErrCheckpointsInUse wrapped with context.
// On cancellation, running updates finish the epoch they are in, for up
// to ShutdownGrace, and are then cut. The tables stay exactly-once correct.
// Run may be called once: a second call returns an error.
func (s *Service) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return errors.New("schedule: Run is already running")
	}
	if s.ran {
		s.mu.Unlock()
		return errors.New("schedule: Run was already called: a Service runs once; create a new one with New")
	}
	if s.cfg.checkpoints == "" {
		s.mu.Unlock()
		return errors.New("schedule: no checkpoint location: use schedule.Checkpoints(url)")
	}
	if err := s.checkWindows(); err != nil {
		s.mu.Unlock()
		return err
	}
	owner, err := s.plan()
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.setLayers(owner)
	s.runCtx = ctx
	s.running, s.ran, s.stopped, s.started = true, true, false, time.Now()
	pipes := slices.Clone(s.pipes)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.running, s.ready = false, false
		s.mu.Unlock()
	}()

	// Loading history can expire records and close interrupted updates.
	// Take the lease first so a second service cannot close a live run.
	events := observe.NewLogSource(s.rec, s.cfg.checkpoints)
	opts := append([]engine.Option{engine.Logger(s.cfg.log),
		engine.OnEvent(s.handleEvent), engine.OnEventsFlushed(events.Wake)}, s.cfg.engineOpts...)
	// The engine must lease the location whose history we read.
	eng := engine.New(append(opts, engine.Checkpoints(s.cfg.checkpoints))...)
	for _, p := range pipes {
		if err := eng.Add(p.p, engine.Triggered()); err != nil {
			return fmt.Errorf("schedule: pipeline %s: %w", p.name, err)
		}
	}
	if err := eng.Start(ctx); err != nil {
		return fmt.Errorf("schedule: start engine: %w", err)
	}
	// Updates run under hard, which outlives ctx: when ctx ends, the
	// engine stops them between steps (Stop), then hard ends.
	hard, cancelHard := context.WithCancel(context.WithoutCancel(ctx))
	stopEngine := sync.OnceFunc(func() {
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), max(s.cfg.grace, 0))
		defer cancel()
		if err := eng.Stop(sctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
			s.cfg.log.Warn("schedule: stop the engine", "error", err)
		}
		cancelHard()
	})
	defer stopEngine()
	names := make([]string, 0, len(pipes))
	for _, p := range pipes {
		names = append(names, p.name)
	}
	if err := s.rec.Load(ctx, names...); err != nil {
		s.cfg.log.Warn("schedule: load update history", "error", err)
	}
	// The run model is built from the event log, not from the engine's
	// callback: every pipeline's reader starts where the stored history
	// stopped, and reads on from there.
	for _, pipeline := range pipes {
		if err := events.Add(ctx, pipeline.name); err != nil {
			s.cfg.log.Warn("schedule: open the event log", "pipeline", pipeline.name, "error", err)
		}
	}
	if err := events.Sync(ctx); err != nil {
		s.cfg.log.Warn("schedule: read the event log", "error", err)
	}
	if ctx.Err() != nil {
		return nil
	}
	// A process that died mid-update left an update open in the log.
	// Nothing runs yet, so every update still open ended with that
	// process.
	s.rec.CloseInterrupted("the service stopped before this update finished")
	s.mu.Lock()
	s.events = events
	s.mu.Unlock()
	// Read every checkpoint once: the service is ready after this.
	for _, p := range pipes {
		if cp, err := engine.ReadCheckpoint(ctx, s.cfg.checkpoints, p.name); err == nil {
			s.setStateBytes(p, cp)
		}
	}
	// A pipeline a budget held when this service last stopped is held now:
	// the hold lives in the event log, with the usage that caused it.
	s.loadBudgetState(ctx, pipes)

	s.mu.Lock()
	s.eng = eng
	s.mu.Unlock()

	// Read the last events flushed at shutdown before Run returns.
	defer func() {
		last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if err := events.Sync(last); err != nil {
			s.cfg.log.Warn("schedule: read the event log", "error", err)
		}
	}()
	// A Once service can return while ctx is still live. Stop its reader
	// before the final sync so it cannot follow the next service's log.
	follow, stopFollowing := context.WithCancel(ctx)
	var reader sync.WaitGroup
	reader.Go(func() { events.Follow(follow) })
	defer func() {
		stopFollowing()
		reader.Wait()
	}()
	stopped := make(chan struct{})
	stopGrace := context.AfterFunc(ctx, func() {
		defer close(stopped)
		s.mu.Lock()
		s.stopped = true
		swapping := s.swapDone
		s.mu.Unlock()
		if swapping != nil {
			<-swapping // let an in-flight replacement finish
		}
		stopEngine()
	})
	defer func() {
		if !stopGrace() {
			<-stopped
		}
	}()

	// A pipeline that a maintenance window holds now does not run its
	// first update until the window closes.
	s.mu.Lock()
	held, _ := s.checkMaintenance()
	s.mu.Unlock()
	s.sendMaintenance(held)

	s.mu.Lock()
	s.ready = true
	for _, p := range pipes {
		if p.trig.Kind() != "manual" {
			cause := observe.CauseStartup
			if p.trig.Kind() == "once" {
				cause = observe.CauseOnce
			}
			p.request = &request{cause: cause, reason: "the service started", since: time.Now()}
		} else {
			close(p.firstDone)
		}
		s.setState(p, observe.PipelineIdle)
	}
	for _, p := range pipes {
		if p.refreshAtStart != "" {
			p.request = &request{cause: observe.CauseFullRefresh, reason: p.refreshAtStart, fullRefresh: true, since: time.Now()}
			s.refreshDownstream(p)
		}
	}
	s.startFreshness()
	s.startMaintenance()
	s.startTableMaintenance()
	s.loopsDone = sync.NewCond(&s.mu)
	s.hard = hard
	for _, p := range pipes {
		s.startLoop(p, p.trig.Kind() == "manual")
	}
	// Serve until ctx ends, or until every pipeline is a Once that ran.
	// Create adds loops meanwhile, so count them here rather than in a
	// WaitGroup that may not grow once it waits.
	defer context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.loopsDone.Broadcast()
		s.mu.Unlock()
	})()
	for s.loops > 0 || ctx.Err() == nil && !s.onlyOnceLocked() {
		s.loopsDone.Wait()
	}
	s.stopped = true
	if s.fresh != nil {
		s.fresh.stop()
	}
	if s.maintStop != nil {
		s.maintStop()
	}
	if s.tableStop != nil {
		s.tableStop()
	}
	swapping := s.swapDone
	s.mu.Unlock()
	if swapping != nil {
		<-swapping
	}
	s.freshWG.Wait()
	s.mu.Lock()
	pipes = slices.Clone(s.pipes)
	for _, p := range pipes {
		if p.request != nil && p.request.updateID != 0 {
			s.rec.Cancel(p.name, observe.UpdateCanceled, "the service stopped")
			p.request = nil
			p.queued = nil
		}
		if !p.done || p.state != observe.PipelineFailed && p.state != observe.PipelineCompleted {
			s.setState(p, observe.PipelineStopped)
		}
	}
	// A once pipeline gets one update, so that update's failure is the
	// pipeline's result and nothing later can clear it. Report it whatever
	// else the service runs: a service that also has a trigger-driven
	// pipeline would otherwise return nil and call a failed job a success.
	var errs []error
	for _, pipeline := range pipes {
		if pipeline.trig.Kind() == "once" && pipeline.lastErr != "" {
			errs = append(errs, fmt.Errorf("pipeline %s: %s", pipeline.name, pipeline.lastErr))
		}
	}
	s.mu.Unlock()
	return errors.Join(errs...)
}

// startLoop runs the loop of a pipeline until it ends (with s.mu held).
func (s *Service) startLoop(p *pipe, firstClosed bool) {
	s.loops++
	p.maintenance = s.holder(p)
	go func() {
		defer func() {
			s.mu.Lock()
			s.loops--
			s.loopsDone.Broadcast()
			s.mu.Unlock()
		}()
		p.loop(s.runCtx, s.hard, firstClosed)
	}()
}

// onlyOnceLocked reports whether the service has pipelines and all of them
// are Once (with s.mu held). Their loops end when they ran, and so does Run.
func (s *Service) onlyOnceLocked() bool {
	return len(s.pipes) > 0 && !slices.ContainsFunc(s.pipes, func(p *pipe) bool { return p.trig.Kind() != "once" })
}

// loop is the life of one pipeline in the service.
func (p *pipe) loop(ctx, hard context.Context, firstClosed bool) {
	s := p.s
	defer func() {
		if !firstClosed {
			close(p.firstDone)
		}
	}()
	lastCheck := time.Now()
	for {
		s.mu.Lock()
		p.working = false
		s.wakeTableMaintenance()
		if s.replacing == p {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-p.wake:
				continue
			}
		}
		if p.trig.Kind() == "once" && p.done {
			s.mu.Unlock()
			return
		}
		var timer <-chan time.Time
		var t *time.Timer
		switch budgetWake := p.budgetWake(); {
		case !budgetWake.IsZero():
			// Paused by a budget that resumes by itself: the only thing
			// this pipeline waits for is its window reset.
			p.next = budgetWake
			t = time.NewTimer(time.Until(budgetWake))
			timer = t.C
		case p.request == nil && p.wanted == 0 && !p.held():
			if next, ok := p.trig.next(lastCheck, s.cfg.idle); ok {
				if p.failures > 0 {
					next = laterOf(next, p.lastFail.Add(p.retryDelay(s.cfg.failBackoff)))
				}
				if p.throttled {
					// Over a limit whose action is throttle: the same work,
					// spread over longer. The epochs also read smaller
					// batches (engine, boundedSource), and neither changes
					// what the pipeline finally commits.
					next = laterOf(next, lastCheck.Add(p.throttleDelay(s.cfg.idle)))
				}
				p.next = next
				t = time.NewTimer(time.Until(next))
				timer = t.C
			} else {
				p.next = time.Time{}
			}
		default:
			p.next = time.Time{}
		}
		s.publish(p)
		generation := p.generation
		ready := p.request != nil && !p.held() && !p.yielding()
		s.mu.Unlock()

		scheduled := false
		if !ready {
			select {
			case <-ctx.Done():
				stopTimer(t)
				return
			case <-p.wake:
			case <-timer:
				scheduled = true
			}
			stopTimer(t)
		}
		if ctx.Err() != nil {
			return
		}
		if s.liftBudgetPause(ctx, p) {
			continue // the window reset: plan the next check from scratch
		}

		s.mu.Lock()
		// A timer armed for a previous definition no longer applies,
		// even if the deployment request was canceled before this wake.
		if s.replacing == p || p.generation != generation || p.held() || p.yielding() || p.request == nil && !scheduled {
			s.mu.Unlock()
			continue
		}
		req := p.request
		p.working = true
		s.mu.Unlock()
		if req == nil {
			// A scheduled check: run only when a source has new input.
			lastCheck = time.Now()
			if !s.checkSlot(ctx) {
				return
			}
			newData, reason, forced := p.check(ctx)
			s.releaseCheckSlot()
			if !newData && !forced {
				continue
			}
			cause := observe.CauseNewData
			if p.trig.Kind() == "cron" {
				cause = observe.CauseSchedule
			}
			req = &request{cause: cause, reason: reason, since: time.Now()}
			s.mu.Lock()
			if p.request == nil {
				p.request = req
			} else {
				req = p.request
			}
			s.mu.Unlock()
		}
		// Hold the first update until the upstreams ran theirs, and a full
		// refresh until refreshing upstreams finished.
		if !p.waitUpstreams(ctx) {
			return
		}
		p.runUpdate(ctx, hard)
		lastCheck = time.Now()
		if !firstClosed {
			firstClosed = true
			close(p.firstDone)
		}
	}
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

func stopTimer(t *time.Timer) {
	if t != nil {
		t.Stop()
	}
}

// held reports whether the current request waits (with s.mu held): for
// Resume, for a person after the pipeline stopped retrying a failure, or
// for the end of a maintenance window. A person's run and a full refresh
// are never held.
func (pipeline *pipe) held() bool {
	if pipeline.request != nil && (pipeline.request.cause == observe.CauseManual || pipeline.request.fullRefresh) {
		return false
	}
	return pipeline.paused || pipeline.gaveUp != "" || pipeline.maintenance != nil
}

// waitUpstreams waits, queued, until the upstreams finished their first
// update and until no upstream has a full refresh pending. It reads the
// request again each time: when the request is dropped (Cancel) or held
// (Pause) while it waits, the wait ends unqueued, and runUpdate then finds
// nothing to run. It returns false when ctx is canceled.
func (p *pipe) waitUpstreams(ctx context.Context) bool {
	s := p.s
	for {
		s.mu.Lock()
		req := p.request
		if req == nil || p.held() {
			s.unqueue(p)
			s.mu.Unlock()
			return true
		}
		var blocker string
		var wait <-chan struct{}
		for _, name := range p.upstreams {
			up := s.byName[name]
			select {
			case <-up.firstDone:
			default:
				blocker, wait = "waiting for upstream "+name+" to run first", up.firstDone
			}
			if blocker == "" && req.fullRefresh && up.refreshing {
				blocker = "waiting for the full refresh of upstream " + name
			}
			if blocker != "" {
				break
			}
		}
		if blocker == "" {
			s.mu.Unlock()
			return true
		}
		if p.queued == nil || p.queued.Reason != blocker {
			p.queued = &observe.Queued{Reason: blocker, Since: time.Now().UTC()}
			s.setState(p, observe.PipelineQueued)
		}
		s.mu.Unlock()
		var t *time.Timer
		var tick <-chan time.Time
		if wait == nil {
			// An upstream's refresh ends with a wake; poll as well.
			t = time.NewTimer(time.Second)
			tick = t.C
		}
		select {
		case <-ctx.Done():
			stopTimer(t)
			return false
		case <-wait:
		case <-p.wake:
		case <-tick:
		}
		stopTimer(t)
	}
}

// unqueue ends a queued wait that will not run (with s.mu held).
func (s *Service) unqueue(p *pipe) {
	if p.queued == nil {
		return
	}
	p.queued = nil
	if p.state == observe.PipelineQueued {
		s.setState(p, observe.PipelineIdle) // or paused
	}
}

// check polls the sources of a pipeline: newData is true when a source has
// input after the committed offsets; forced is true when the pipeline
// should run anyway (a pending epoch, an unknown source, a retry after a
// failure).
//
// The committed offsets are the only memory this answer uses. An update
// that read the input moved them; an update that did not (it failed, it
// waited for a column, it was canceled, the service stopped) left them
// where they were, and the input is still unread, so the answer stays
// "there is new input" until a pipeline actually reads it. Remembering
// what an earlier update saw would let that memory silence a pipeline that
// still has input nobody has read.
func (p *pipe) check(ctx context.Context) (newData bool, reason string, forced bool) {
	s := p.s
	start := time.Now()
	cp, err := engine.ReadCheckpoint(ctx, s.cfg.checkpoints, p.name)
	if err != nil {
		return false, "", true
	}
	s.setStateBytes(p, cp)
	s.mu.Lock()
	info := p.info
	failures := p.failures
	failed := failures > 0 && time.Since(p.lastFail) >= p.retryDelay(s.cfg.failBackoff)
	s.mu.Unlock()
	if cp.Pending {
		return true, "an unfinished epoch is pending", false
	}
	if cp.RefreshPending {
		return true, "an unfinished full refresh is pending", false
	}
	var news, bad []string
	offsets := map[string][]byte{}
	for _, src := range info.Sources {
		t0 := time.Now()
		st := observe.SourceStatus{Name: src.Name, Kind: src.Kind, Path: src.Path}
		committed := cp.Ends[src.Name]
		st.Offset = observe.DescribeOffset(committed)
		if src.Latest == nil {
			forced = true
		} else if latest, err := src.Latest(ctx, committed); err != nil {
			st.Error = err.Error()
			bad = append(bad, src.Name)
		} else {
			offsets[src.Name] = latest
			if src.Backlog == nil {
				if n, unit, ok := observe.Backlog(committed, latest); ok {
					st.Backlog, st.BacklogUnit = &n, unit
				}
			}
			if !bytes.Equal(latest, committed) {
				news = append(news, src.Name)
			}
		}
		if err := sourceBacklog(ctx, src, committed, &st); err != nil && st.Error == "" {
			st.Error = err.Error()
		}
		now := time.Now().UTC()
		st.LastCheck = &now
		st.PollMS = now.Sub(t0).Milliseconds()
		s.mu.Lock()
		if old := p.sources[src.Name]; old != nil {
			st.LastNewInput = old.LastNewInput
		}
		if slices.Contains(news, src.Name) {
			st.LastNewInput = &now
		}
		p.sources[src.Name] = &st
		s.mu.Unlock()
		s.setBacklogMetric(p, st)
	}
	if s.met != nil {
		s.met.SourcePoll.With(p.name).Observe(time.Since(start).Seconds())
	}
	if len(news) > 0 {
		if !p.settled(offsets, time.Now()) {
			return false, "", forced // the input is still changing
		}
		return true, "new input in " + strings.Join(news, ", "), false
	}
	p.forgetArrival()
	// A source that cannot be read: run an update, so that the error is
	// recorded as a failed update (and retried with the failure backoff).
	if len(bad) > 0 && (failures == 0 || failed) {
		return false, "cannot read " + strings.Join(bad, ", "), true
	}
	if failed {
		return false, "retry after a failure", true
	}
	return false, "", forced
}

// checkSlot waits for a free check slot (MaxConcurrentChecks). It returns
// false when ctx ends first.
func (service *Service) checkSlot(ctx context.Context) bool {
	if service.checking == nil {
		return true
	}
	select {
	case service.checking <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// releaseCheckSlot frees the slot checkSlot took.
func (service *Service) releaseCheckSlot() {
	if service.checking != nil {
		<-service.checking
	}
}

// settled reports whether a trigger with a settle window may start an
// epoch now. offsets are the latest offsets this check read.
//
// A file that is still being written keeps its source's latest offset
// moving, because the offset records each file's size. So "the offsets
// stopped changing" is how the service knows the writers are done, and
// waiting for it also gathers a burst of files into few epochs. Input that
// never stops changing would hold an update off forever, so a pipeline
// waits at most maxSettleWait windows.
//
// A trigger with no settle window (every, continuous, cron) is always
// settled, so nothing is delayed for it.
func (p *pipe) settled(offsets map[string][]byte, now time.Time) bool {
	window := p.trig.settle
	if window <= 0 {
		return true
	}
	if !maps.EqualFunc(p.arrival, offsets, bytes.Equal) {
		p.arrival, p.arrivalAt = offsets, now
		if p.arrivalSince.IsZero() {
			p.arrivalSince = now
		}
	}
	return now.Sub(p.arrivalAt) >= window || now.Sub(p.arrivalSince) >= maxSettleWait*window
}

// forgetArrival drops what settled remembers, so that the next arrival
// gets a full settle window.
func (p *pipe) forgetArrival() {
	p.arrival, p.arrivalAt, p.arrivalSince = nil, time.Time{}, time.Time{}
}

// runUpdate runs one update of the pending request.
func (p *pipe) runUpdate(ctx, hard context.Context) {
	s := p.s
	s.mu.Lock()
	req := p.request
	if req == nil || s.stopped {
		s.unqueue(p)
		s.mu.Unlock()
		return
	}
	if p.held() {
		// Paused after the check: the request waits for Resume.
		s.unqueue(p)
		s.mu.Unlock()
		return
	}
	p.request = nil
	p.canceled = false
	info := p.info
	timeout, runAs := p.policy.Timeout, p.policy.RunAs
	settings := p.settings
	if req.settings != "" {
		settings = req.settings
	}
	// An update gives way to a change that waits for the idle point,
	// between two epochs, unless it is a full refresh or a run with its
	// own settings: those run to the end.
	var yield chan struct{}
	if !req.fullRefresh && req.definition == nil {
		yield = make(chan struct{})
		if p.wanted > 0 {
			close(yield)
		} else {
			p.yield = yield
		}
		defer func() {
			s.mu.Lock()
			if p.yield == yield {
				p.yield = nil
			}
			s.mu.Unlock()
		}()
	}
	uctx, cancel := context.WithCancel(hard)
	defer cancel()
	p.cancel, p.updateCtx = cancel, uctx
	if req.fullRefresh {
		p.refreshing = true
	}
	s.mu.Unlock()

	if info.CompileError != "" {
		// The input may be there now: compile again for the flows' plans.
		// It may also arrive just after this, so describeLate looks again
		// once the engine has compiled the pipeline.
		if _, err := s.Redescribe(uctx, p.name); err != nil {
			s.cfg.log.Debug("schedule: no compiled plan for this update",
				"pipeline", p.name, "compile_error", info.CompileError, "error", err)
		}
	}
	id := req.updateID
	if id == 0 {
		id = s.rec.Begin(p.name, req.cause, req.reason, req.fullRefresh)
	}
	s.rec.ActionEvent(p.name, req.actor, "update_queued", "info", fmt.Sprintf("update %d queued: %s", id, orText(req.reason, req.cause)))

	// A run with its own settings puts the pipeline's own definition back
	// when it ends. If that failed, put it back now, before this update.
	if err := s.restore(uctx, p); err != nil {
		s.cfg.log.Error("schedule: restore settings", "pipeline", p.name, "error", err)
		s.release(p)
		s.rec.Cancel(p.name, observe.UpdateFailed, err.Error())
		s.endUpdate(p, req, err)
		return
	}

	// Wait for a slot of the compute pool, then one of the service. In
	// that order, a full pool holds back only its own pipelines.
	s.mu.Lock()
	pool := p.pool()
	if req.pool != "" {
		pool = req.pool
	}
	poolSlots := s.poolSlots[pool]
	s.mu.Unlock()
	waitStart := time.Now()
	if poolSlots != nil {
		if !s.waitSlot(ctx, uctx, p, poolSlots) {
			s.endUpdate(p, req, nil)
			return
		}
		defer s.releaseSlot(poolSlots)
	}
	if s.slots != nil {
		if !s.waitSlot(ctx, uctx, p, s.slots) {
			s.endUpdate(p, req, nil)
			return
		}
		defer s.releaseSlot(s.slots)
	}
	if s.met != nil {
		s.met.PoolQueueTime.With(pool).Observe(time.Since(waitStart).Seconds())
	}

	if req.definition != nil {
		if err := s.installRun(uctx, p, req); err != nil {
			s.release(p)
			s.rec.Cancel(p.name, observe.UpdateFailed, err.Error())
			s.endUpdate(p, req, err)
			return
		}
	}

	s.mu.Lock()
	p.queued = nil
	p.planned = nil
	s.runs++
	s.poolRunning[pool]++
	s.setPoolInUse(pool)
	s.setState(p, observe.PipelineRunning)
	eng := s.eng
	s.mu.Unlock()
	res, err := eng.RunPipeline(uctx, p.name, engine.RunOptions{FullRefresh: req.fullRefresh, Cause: req.cause, Reason: req.reason,
		Settings: settings, Actor: req.actor, RunAs: runAs, Yield: yield, Timeout: timeout})
	if req.definition != nil {
		// Back to the pipeline's own definition at once, whatever the
		// outcome, even when the update was canceled: the service's
		// context, not the update's. A failure here is retried by the
		// next update.
		if restoreErr := s.restore(hard, p); restoreErr != nil {
			s.cfg.log.Error("schedule: restore settings", "pipeline", p.name, "error", restoreErr)
		}
	}
	refreshPending := errors.Is(err, engine.ErrUpstreamRefreshPending)
	if errors.Is(err, engine.ErrStopped) {
		err = nil // the service is shutting down
	}
	// Whether this update was stopped rather than finished, decided once
	// and before anything slow runs: the history below and the error
	// endUpdate keeps must say the same thing. Reading uctx twice let a
	// cancel that arrives in between make an update the history records
	// as failed into no error at all, and a once pipeline's job then
	// ended 0 after it failed. The log read below takes long enough on
	// its own for such a cancel to land.
	interrupted := uctx.Err() != nil || res.State == engine.StateStopped
	// The engine writes its last events before RunPipeline returns, so
	// reading the log now puts the model in step with the update that
	// just ended. Without it the next update of this pipeline could open
	// while the model still shows the last one running.
	s.syncEvents(hard, p.name)
	// The engine may stop before it starts the update (a bad definition,
	// a refresh it cannot do, a cancel while waiting).
	s.release(p)
	if _, open := s.rec.CurrentSummary(p.name); open {
		switch {
		case refreshPending:
			// Not a failure: the upstream's refresh commits, which wakes
			// this pipeline again.
			s.rec.Cancel(p.name, observe.UpdateWaiting, "waiting for the full refresh of an upstream pipeline")
		case interrupted:
			s.rec.Cancel(p.name, observe.UpdateCanceled, "canceled")
		case err != nil:
			s.rec.Cancel(p.name, observe.UpdateFailed, err.Error())
		default:
			s.rec.Cancel(p.name, observe.UpdateCompleted, "")
		}
	}
	if refreshPending {
		err = nil
	}
	s.mu.Lock()
	s.runs--
	s.poolRunning[pool]--
	s.setPoolInUse(pool)
	switch {
	case refreshPending:
		p.waiting = "waiting for the full refresh of an upstream pipeline"
	case res.State == engine.StateWaiting:
		p.waiting = res.Waiting
	case res.State == engine.StateCompleted:
		p.waiting = ""
	}
	s.mu.Unlock()
	if interrupted && err != nil {
		err = nil // canceled or shut down: not a failure
	}
	s.endUpdate(p, req, err)
	if hard.Err() == nil {
		p.refreshSources(hard, err == nil && res.State == engine.StateCompleted)
	}

	// A pipeline whose input was missing when it was added has no compiled
	// plan yet; one whose schema changed has a stale one. Describe it again
	// so the next updates show their plans and operators.
	s.mu.Lock()
	stale := p.info.CompileError != ""
	s.mu.Unlock()
	if u, ok := s.rec.Last(p.name); ok && u.ID > 0 && len(u.SchemaChanges) > 0 {
		stale = true
	}
	if stale && hard.Err() == nil {
		dctx, dcancel := context.WithTimeout(hard, time.Minute)
		if _, err := s.Redescribe(dctx, p.name); err != nil {
			s.cfg.log.Debug("schedule: describe again", "pipeline", p.name, "error", err)
		}
		dcancel()
	}
}

// sourceBacklog fills the backlog of st from the source's own count (files
// listed, or table versions in the log), which works even when a file is
// bad and Latest fails. The backlog stays unknown (nil) if the source
// cannot count.
func sourceBacklog(ctx context.Context, src *observe.SourceInfo, committed []byte, st *observe.SourceStatus) error {
	if src.Backlog == nil {
		return nil
	}
	n, size, _, err := src.Backlog(ctx, committed)
	if err != nil {
		return err
	}
	count := int64(n)
	st.Backlog, st.BacklogBytes, st.BacklogUnit = &count, &size, "files"
	if src.Kind == "table" {
		st.BacklogUnit = "versions"
	}
	return nil
}

// refreshSources counts the sources' backlogs again after an update, from
// the offsets it committed. After an update that completed, the engine
// read every source, so earlier read errors are cleared.
func (p *pipe) refreshSources(ctx context.Context, completed bool) {
	s := p.s
	cp, err := engine.ReadCheckpoint(ctx, s.cfg.checkpoints, p.name)
	if err != nil {
		return
	}
	s.setStateBytes(p, cp)
	s.mu.Lock()
	info := p.info
	s.mu.Unlock()
	for _, src := range info.Sources {
		var st observe.SourceStatus
		counted := src.Backlog != nil && sourceBacklog(ctx, src, cp.Ends[src.Name], &st) == nil
		s.mu.Lock()
		cur := p.sources[src.Name]
		if cur != nil {
			if completed {
				cur.Error = ""
			}
			if counted {
				cur.Backlog, cur.BacklogBytes, cur.BacklogUnit = st.Backlog, st.BacklogBytes, st.BacklogUnit
			}
			cur.Offset = observe.DescribeOffset(cp.Ends[src.Name])
			st = *cur
		}
		s.mu.Unlock()
		if cur != nil && counted {
			s.setBacklogMetric(p, st)
		}
	}
}

// setBacklogMetric sets the backlog gauge of a source, or removes it when
// the backlog is unknown.
func (s *Service) setBacklogMetric(p *pipe, st observe.SourceStatus) {
	if s.met == nil {
		return
	}
	if st.Backlog == nil {
		s.met.SourceBacklog.Delete(p.name, st.Name)
		return
	}
	s.met.SourceBacklog.With(p.name, st.Name).Set(float64(*st.Backlog))
}

// handleEvent is the engine's OnEvent: it follows the sources and commits
// of the running updates. The run model is not built here; the event log
// feeds it (see Run), so that it says the same thing in this process and
// in one that only reads the lake.
func (s *Service) handleEvent(ev engine.Event) {
	s.mu.Lock()
	p := s.byName[ev.Pipeline]
	if p != nil && (ev.Type == engine.EventRunCompleted || ev.Type == engine.EventRunStopped || ev.Type == engine.EventRunFailed) {
		// The update ends: Cancel has nothing to stop from here on. Drop
		// the handle before the recorder shows the update finished, so a
		// Cancel that sees it finished gets ErrNotRunning.
		p.cancel = nil
	}
	s.mu.Unlock()
	if p == nil {
		return
	}
	switch ev.Type {
	case engine.EventEpochPlanned:
		s.mu.Lock()
		if p.planned == nil {
			p.planned = map[uint64][]engine.SourceEvent{}
		}
		p.planned[ev.Epoch] = ev.Sources
		s.mu.Unlock()
		s.describeLate(p)
	case engine.EventEpochCommitted:
		var tables []string
		var rows int64
		for _, t := range ev.Tables {
			// Only a table that committed wrote anything. One that did
			// not already held this epoch, and counting its rows would
			// count a replay's rows a second time.
			if t.Committed {
				rows += int64(t.Rows)
				tables = append(tables, t.Name)
			}
		}
		s.mu.Lock()
		s.rows += rows
		now := time.Now().UTC()
		for _, se := range p.planned[ev.Epoch] {
			st := p.sources[se.Name]
			if st == nil {
				continue
			}
			// The engine read the source when it planned the epoch. The
			// backlog is counted again when the update ends.
			st.LastCheck = &now
			st.Error = "" // read and committed: any earlier read error is over
			if !bytes.Equal(se.From, se.To) {
				st.LastNewInput = &now
				st.Offset = observe.DescribeOffset(se.To)
			}
		}
		delete(p.planned, ev.Epoch)
		s.mu.Unlock()
		if len(tables) > 0 {
			s.wakeDownstream(p, tables)
		}
	case engine.EventWaiting:
		s.mu.Lock()
		if ev.Message == "input is ready: compiled" {
			p.waiting = ""
		} else {
			p.waiting = ev.Message
		}
		s.mu.Unlock()
	case engine.EventBudgetUsage, engine.EventBudgetWarned, engine.EventBudgetThrottled,
		engine.EventBudgetPaused, engine.EventBudgetFailed, engine.EventBudgetResumed:
		s.handleBudgetEvent(p, ev)
	case engine.EventGatePaused:
		s.handleGatePause(p, ev)
	}
}

// describeLate describes a pipeline that had no compiled plan when its
// update opened, because its input arrived after that. The engine has
// planned an epoch, so it has compiled the pipeline and the plan can be had.
//
// It runs inside the engine's event callback on purpose. An event is
// written to the log only after the callback returns, so the open update
// has its plan before the run model can read that the epoch committed or
// that the update ended. Describing the pipeline after the update is too
// late: a finished update is not filled in, and would stay in the history
// with no plan. It costs one compile, the first time input arrives.
func (service *Service) describeLate(pipeline *pipe) {
	service.mu.Lock()
	missing, ctx := pipeline.info.CompileError != "", pipeline.updateCtx
	service.mu.Unlock()
	if !missing || ctx == nil {
		return
	}
	info, err := service.Redescribe(ctx, pipeline.name)
	if err == nil && info.CompileError != "" {
		err = errors.New(info.CompileError)
	}
	if err != nil {
		service.cfg.log.Warn("schedule: no compiled plan for this update", "pipeline", pipeline.name, "error", err)
	}
}

// syncEvents reads what a pipeline's event log holds now into the run
// model, so that a caller about to look at the model sees the update that
// just ended. It reads that pipeline's log alone: reading every log after
// every update made a service's work grow with the square of its
// pipelines. A read that fails is logged: the engine's flush already woke
// the reader for this log, and it tries again.
func (service *Service) syncEvents(ctx context.Context, pipeline string) {
	service.mu.Lock()
	events := service.events
	service.mu.Unlock()
	if events == nil {
		return
	}
	read, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := events.SyncPipeline(read, pipeline); err != nil {
		service.cfg.log.Warn("schedule: read the event log", "pipeline", pipeline, "error", err)
	}
}

func orText(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// release drops the cancel handle of p's update before the update is
// recorded as finished (see handleEvent).
func (s *Service) release(p *pipe) {
	s.mu.Lock()
	p.cancel = nil
	s.mu.Unlock()
}

// endUpdate records the outcome of an update.
func (s *Service) endUpdate(p *pipe, req *request, err error) {
	s.mu.Lock()
	s.endUpdateLocked(p, req, err)
	gaveUp, delay, failures := p.gaveUp, p.retryDelay(s.cfg.failBackoff), p.failures
	s.mu.Unlock()
	if err == nil {
		return
	}
	if gaveUp != "" {
		s.rec.ServiceEvent(p.name, "retries_stopped", "warn",
			"the pipeline stops trying by itself: "+gaveUp+"; run it, fully refresh it or change its settings to start it again")
	}
	s.notifyFailure(p, err, gaveUp, delay, failures)
}

// notifyFailure sends the update_failed notice of an update that failed.
func (service *Service) notifyFailure(pipeline *pipe, err error, gaveUp string, delay time.Duration, failures int) {
	if service.cfg.notifier == nil {
		return
	}
	notice := notify.Notice{Event: notify.UpdateFailed, Level: "error", Pipeline: pipeline.name,
		ErrorKind: engine.ErrorKindOf(err), Details: map[string]any{"failures_in_a_row": failures}}
	subject := "an update"
	if update, found := service.rec.Last(pipeline.name); found && update.State == observe.UpdateFailed {
		notice.UpdateID = update.ID
		subject = "update " + strconv.FormatInt(update.ID, 10)
		if update.ErrorKind != "" {
			notice.ErrorKind = update.ErrorKind
		}
	}
	notice.Message = fmt.Sprintf("%s failed (%s): %s", subject, notice.ErrorKind, err.Error())
	if gaveUp != "" {
		notice.Message += "; it is not tried again by itself: " + gaveUp
		notice.Details["retries_stopped"] = gaveUp
	} else if pipeline.trig.Kind() != "once" {
		notice.Message += "; it is tried again in " + delay.String()
		notice.Details["retry_in_seconds"] = delay.Seconds()
	}
	service.cfg.notifier.Send(notice)
}

// endUpdateLocked is endUpdate with s.mu held.
func (service *Service) endUpdateLocked(pipeline *pipe, req *request, err error) {
	pipeline.cancel = nil
	pipeline.queued = nil
	if req.fullRefresh {
		pipeline.refreshing = false
		for _, downstream := range pipeline.downstreams {
			service.wakeLocked(service.byName[downstream])
		}
	}
	if pipeline.trig.Kind() == "once" {
		pipeline.done = true
	}
	switch {
	case err != nil:
		pipeline.lastErr = err.Error()
		pipeline.failures++
		pipeline.lastFail = time.Now()
		pipeline.gaveUp = pipeline.giveUp(engine.ErrorKindOf(err))
		service.setState(pipeline, observe.PipelineFailed)
	case pipeline.waiting != "":
		pipeline.lastErr = ""
		pipeline.failures, pipeline.gaveUp = 0, ""
		service.setState(pipeline, observe.PipelineWaiting)
	default:
		pipeline.lastErr = ""
		pipeline.failures, pipeline.gaveUp = 0, ""
		if pipeline.done {
			service.setState(pipeline, observe.PipelineCompleted)
		} else if pipeline.paused {
			service.setState(pipeline, observe.PipelinePaused)
		} else {
			service.setState(pipeline, observe.PipelineIdle)
		}
	}
	if service.stopped {
		service.setState(pipeline, observe.PipelineStopped)
	}
}

// wakeDownstream asks every pipeline that reads one of the tables for an
// update.
func (s *Service) wakeDownstream(p *pipe, tables []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range p.downstreams {
		q := s.byName[d]
		if q.deferred {
			// Deferred freshness: the changes are collected and run in
			// one pass on the declared interval, so an upstream commit
			// does not wake it. Its timer finds the same input waiting.
			continue
		}
		reads, viaTables := readsOf(q, p, tables)
		if viaTables && len(reads) == 0 {
			continue // q reads other tables of p
		}
		if q.request == nil {
			reason := "woken by " + p.name
			if len(reads) > 0 {
				reason += " (" + strings.Join(reads, ", ") + ")"
			}
			q.request = &request{cause: observe.CauseUpstream, since: time.Now(), reason: reason}
		}
		s.wakeLocked(q)
	}
}

// readsOf returns which of the tables p committed q reads through its
// table sources. viaTables is false when q reads no table of p at all (it
// depends on p through DependsOn): then every commit of p wakes it.
func readsOf(q, p *pipe, tables []string) (reads []string, viaTables bool) {
	read := map[string]bool{}
	for _, src := range q.info.Sources {
		if src.TableLocation != "" {
			read[table.NormalizeLocation(src.TableLocation)] = true
		}
	}
	for _, t := range p.info.Tables {
		if t.Location == "" || !read[table.NormalizeLocation(t.Location)] {
			continue
		}
		viaTables = true
		if slices.Contains(tables, t.Name) {
			reads = append(reads, t.Name)
		}
	}
	return reads, viaTables
}

func (s *Service) wakeLocked(p *pipe) {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// setState changes a pipeline's state (with s.mu held) and publishes it.
func (s *Service) setState(p *pipe, st observe.PipelineState) {
	if p.paused && (st == observe.PipelineIdle) {
		st = observe.PipelinePaused
	}
	p.state = st
	if s.met != nil {
		s.met.SetPipelineState(p.name, st)
	}
	s.publish(p)
}

func (s *Service) setStateBytes(p *pipe, cp engine.Checkpoint) {
	nodes := make([]observe.NodeState, 0, len(cp.Nodes))
	for _, n := range cp.Nodes {
		nodes = append(nodes, observe.NodeState{Node: nodeName(n.ID, n.Label), Table: n.Table, Bytes: n.Bytes})
	}
	s.mu.Lock()
	old := p.nodeState
	p.stateBytes, p.nodeState = cp.StateBytes, nodes
	s.mu.Unlock()
	if s.met == nil {
		return
	}
	// A recompiled pipeline (after a failure, stop or full refresh) can
	// number its nodes differently: drop the series of the old ones.
	for _, o := range old {
		if !slices.ContainsFunc(nodes, func(n observe.NodeState) bool { return n.Node == o.Node }) {
			s.met.StateBytes.Delete(p.name, o.Node)
		}
	}
	s.met.StateBytes.With(p.name, "").Set(float64(cp.StateBytes))
	for _, n := range nodes {
		s.met.StateBytes.With(p.name, n.Node).Set(float64(n.Bytes))
	}
}

// NodeState returns the saved state of each dataflow node of a pipeline at
// the last checkpoint the service read.
func (s *Service) NodeState(name string) []observe.NodeState {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.byName[name]; ok {
		return slices.Clone(p.nodeState)
	}
	return nil
}

// nodeName is the node label of the state metrics: "<id> <label>", such
// as "4 aggregate".
func nodeName(id int, label string) string {
	if label == "" {
		return strconv.Itoa(id)
	}
	return strconv.Itoa(id) + " " + label
}

// publish sends the pipeline's snapshot to the recorder's subscribers
// (with s.mu held).
// publish sends p's snapshot to the live subscribers (with s.mu held)
// when it changed. Snapshots share the recorder's ring with the event log,
// so an idle pipeline must not fill it. A next check that moves on every
// idle loop (continuous, or a short interval) does not count as a change.
func (s *Service) publish(p *pipe) {
	snap := s.snapshot(p)
	key := snap
	if p.trig.kind == "continuous" || p.trig.kind == "every" && p.trig.interval < 10*time.Second {
		key.NextCheck = nil
	}
	b, err := json.Marshal(key)
	if err == nil && bytes.Equal(b, p.published) {
		return
	}
	p.published = b
	s.rec.PublishPipeline(snap)
}

// ---- control ----

func (s *Service) get(name string) (*pipe, error) {
	p, ok := s.byName[name]
	if !ok {
		return nil, fmt.Errorf("%w %q", ErrUnknownPipeline, name)
	}
	return p, nil
}

// RunNow asks for an update of the pipeline now (cause manual). It runs
// even when the pipeline is paused. It returns at once.
func (s *Service) RunNow(name string, opts ...ControlOption) error {
	return s.ask(name, &request{cause: observe.CauseManual, reason: "run now", actor: actorOf(opts)})
}

// FullRefresh asks for a full refresh of the pipeline and of every
// pipeline downstream of it; each refreshes after its upstreams did.
func (s *Service) FullRefresh(name string, opts ...ControlOption) error {
	actor := actorOf(opts)
	s.mu.Lock()
	if !s.running || s.stopped {
		s.mu.Unlock()
		return ErrStopped
	}
	p, err := s.get(name)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	set := []*pipe{p}
	for i := 0; i < len(set); i++ {
		for _, d := range set[i].downstreams {
			if q := s.byName[d]; !slices.Contains(set, q) {
				set = append(set, q)
			}
		}
	}
	for _, target := range set {
		if s.replacing != nil || target.request != nil && target.request.updateID != 0 {
			s.mu.Unlock()
			return ErrBusy
		}
	}
	for i, q := range set {
		reason := "full refresh requested"
		if i > 0 {
			reason = "full refresh of upstream " + name
		}
		q.refreshing = true
		q.request = &request{cause: observe.CauseFullRefresh, reason: reason, fullRefresh: true, since: time.Now(), actor: actor}
		s.wakeLocked(q)
	}
	s.mu.Unlock()
	s.rec.ActionEvent(name, actor, "full_refresh_requested", "info", fmt.Sprintf("full refresh of %d pipeline(s)", len(set)))
	return nil
}

func (s *Service) ask(name string, r *request) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.running || s.stopped {
		return ErrStopped
	}
	p, err := s.get(name)
	if err != nil {
		return err
	}
	if s.replacing == p || p.request != nil && p.request.updateID != 0 {
		return ErrBusy
	}
	r.since = time.Now()
	// A person's request replaces a pending upstream or scheduled one, but
	// not a full refresh.
	if p.request == nil || !p.request.fullRefresh {
		p.request = r
	}
	s.wakeLocked(p)
	return nil
}

// Pause stops new updates of the pipeline (a running one finishes).
// Requests that arrive while paused (upstream commits) run on Resume;
// RunNow and FullRefresh still run.
func (s *Service) Pause(name string, opts ...ControlOption) error {
	s.mu.Lock()
	p, err := s.get(name)
	if err == nil {
		p.paused = true
		if p.state == observe.PipelineIdle {
			s.setState(p, observe.PipelinePaused)
		}
		s.wakeLocked(p)
	}
	s.mu.Unlock()
	if err == nil {
		s.rec.ActionEvent(name, actorOf(opts), "paused", "info", "paused")
	}
	return err
}

// Resume lets the pipeline run again.
//
// A pipeline a cost budget held is resumed through the engine, which
// records the resume in the event log and keeps the limit that held it
// quiet until its window resets. Without that quiet the next epoch would
// pass the same window total again and a resume would buy one epoch.
func (s *Service) Resume(name string, opts ...ControlOption) error {
	s.mu.Lock()
	p, err := s.get(name)
	held := err == nil && p.budgetHeld
	if err == nil {
		p.gaveUp = "" // Resume starts a pipeline that stopped retrying too
		s.wakeLocked(p)
	}
	if err == nil {
		p.gatePaused = ""
	}
	if err == nil && !held {
		p.paused = false
		if p.state == observe.PipelinePaused {
			s.setState(p, observe.PipelineIdle)
		}
		s.wakeLocked(p)
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if held {
		if err := s.resumeBudget(context.Background(), p); err != nil {
			return err
		}
	}
	if err := s.resumeGates(context.Background(), name); err != nil {
		return err
	}
	s.rec.ActionEvent(name, actorOf(opts), "resumed", "info", "resumed")
	return nil
}

// Cancel stops the running or queued update of the pipeline. The engine
// stops between steps; the exactly-once protocol makes the stop safe and
// the next update continues from the last checkpoint. It returns the id
// of the canceled update, or ErrNotRunning.
func (s *Service) Cancel(name string, opts ...ControlOption) (int64, error) {
	s.mu.Lock()
	p, err := s.get(name)
	if err != nil {
		s.mu.Unlock()
		return 0, err
	}
	if p.cancel == nil {
		if req := p.request; req != nil {
			p.request = nil // a request that has not started
			if req.updateID != 0 {
				s.rec.Cancel(name, observe.UpdateCanceled, "canceled before it started")
			}
			s.unqueue(p)
			if req.fullRefresh && p.refreshing {
				// The refresh will not run: downstreams waiting for it
				// go on (their own refresh requests stay).
				p.refreshing = false
				for _, d := range p.downstreams {
					s.wakeLocked(s.byName[d])
				}
			}
			s.wakeLocked(p)
			s.mu.Unlock()
			s.rec.ActionEvent(name, actorOf(opts), "update_canceled", "info", "a pending request was dropped")
			return req.updateID, nil
		}
		s.mu.Unlock()
		return 0, ErrNotRunning
	}
	p.canceled = true
	p.cancel()
	s.mu.Unlock()
	u, _ := s.rec.CurrentSummary(name)
	s.rec.ActionEvent(name, actorOf(opts), "update_canceled", "info", fmt.Sprintf("update %d canceled", u.ID))
	return u.ID, nil
}

// ---- status ----

// Healthy reports whether the service is alive (Run is running).
func (s *Service) Healthy() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running
}

// Ready reports whether the service is ready: Run has loaded every
// checkpoint and no pipeline failed UnreadyAfter updates in a row. The
// reason says why not.
func (s *Service) Ready() (bool, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.running || !s.ready {
		return false, "checkpoints are not loaded yet"
	}
	if s.stopped {
		return false, "shutting down"
	}
	var failing []string
	for _, p := range s.pipes {
		if p.failures >= s.cfg.unready {
			failing = append(failing, fmt.Sprintf("%s failed %d updates in a row: %s", p.name, p.failures, p.lastErr))
		}
	}
	if len(failing) > 0 {
		return false, strings.Join(failing, "; ")
	}
	return true, ""
}

// Started returns when Run started.
func (s *Service) Started() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started
}

// RunningUpdates returns the number of running updates and the changes
// written since the service started.
func (s *Service) RunningUpdates() (running int, rows int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.runs, s.rows
}

// Pipelines returns a snapshot of every pipeline, in the order they were
// added.
func (s *Service) Pipelines() []observe.Pipeline {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]observe.Pipeline, 0, len(s.pipes))
	for _, p := range s.pipes {
		out = append(out, s.snapshot(p))
	}
	return out
}

// Snapshot returns a snapshot of one pipeline.
func (s *Service) Snapshot(name string) (observe.Pipeline, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.byName[name]
	if !ok {
		return observe.Pipeline{}, false
	}
	return s.snapshot(p), true
}

// Info returns the description of a pipeline.
func (s *Service) Info(name string) (*observe.PipelineInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.byName[name]
	if !ok {
		return nil, false
	}
	return p.info, true
}

// Redescribe compiles the pipeline again (for its current plans and
// schemas) and keeps the new description.
func (s *Service) Redescribe(ctx context.Context, name string) (*observe.PipelineInfo, error) {
	s.mu.Lock()
	p, err := s.get(name)
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	definition, generation := p.p, p.generation
	s.mu.Unlock()
	info, err := observe.Describe(ctx, definition)
	if err != nil {
		return nil, err
	}
	info.Origin, info.Path = p.origin, p.path
	s.mu.Lock()
	if p.generation != generation {
		s.mu.Unlock()
		return nil, fmt.Errorf("schedule: pipeline %s changed during description", name)
	}
	p.info = info
	owner := map[string]string{}
	for _, q := range s.pipes {
		for _, t := range q.info.Tables {
			if t.Location != "" {
				owner[table.NormalizeLocation(t.Location)] = q.name
			}
		}
	}
	s.setLayers(owner)
	info = p.info // with its layers
	s.rec.Register(info, p.trig.String())
	s.mu.Unlock()
	return info, nil
}

// Sources returns the status of a pipeline's sources.
func (s *Service) Sources(name string) []observe.SourceStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.byName[name]
	if !ok {
		return nil
	}
	out := []observe.SourceStatus{}
	for _, src := range p.info.Sources {
		if st := p.sources[src.Name]; st != nil {
			c := *st
			c.Path = s.sourcePath(src)
			out = append(out, c)
		}
	}
	return out
}

// sourcePath is the path shown for a source (with s.mu held): the folder
// of a files source, or "<pipeline>/<table>" for a table source that reads
// a table of a service pipeline.
func (s *Service) sourcePath(src *observe.SourceInfo) string {
	if src.TableLocation == "" {
		return src.Path
	}
	loc := table.NormalizeLocation(src.TableLocation)
	for _, q := range s.pipes {
		for _, t := range q.info.Tables {
			if t.Location != "" && table.NormalizeLocation(t.Location) == loc {
				return q.name + "/" + t.Name
			}
		}
	}
	return src.Path
}

// Trigger returns a pipeline's trigger.
func (s *Service) Trigger(name string) (Trigger, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.byName[name]
	if !ok {
		return Trigger{}, false
	}
	return p.trig, true
}

// snapshot builds the API view of a pipeline (with s.mu held).
func (s *Service) snapshot(p *pipe) observe.Pipeline {
	out := observe.Pipeline{Name: p.name, State: p.state, Paused: p.paused, Trigger: p.trig.API(), Compute: p.pool(),
		RunOverride: p.override, SettingsHash: p.settings, Priority: p.policy.Priority, RunAs: p.policy.RunAs, RetriesStopped: p.gaveUp,
		Origin: p.origin, Path: p.path, Upstreams: nonNil(p.upstreams), Downstreams: nonNil(p.downstreams),
		Tables: len(p.info.Tables), TableKinds: p.info.TableKinds(), Sources: len(p.info.Sources), Queued: p.queued, StateBytes: p.stateBytes,
		History: []observe.UpdatePoint{}, Budget: p.budgetView()}
	if p.maintenance != nil {
		out.Maintenance = p.maintenance.view()
	}
	if !p.next.IsZero() {
		n := p.next.UTC()
		out.NextCheck = &n
	}
	for _, st := range p.sources {
		if st.Backlog != nil {
			out.Backlog += *st.Backlog
		}
		if st.Error != "" {
			out.SourceErrors++
		}
	}
	if len(p.freshness) > 0 {
		out.Freshness = slices.Clone(p.freshness)
	}
	if p.waiting != "" {
		w := p.waiting
		out.Waiting = &w
	}
	if p.lastErr != "" {
		e := p.lastErr
		out.Error = &e
	}
	if p.request != nil && p.queued == nil && p.cancel == nil {
		out.Queued = &observe.Queued{Reason: orText(p.request.reason, p.request.cause), Since: p.request.since.UTC()}
	}
	if u, ok := s.rec.CurrentSummary(p.name); ok {
		sum := u.Summary()
		out.CurrentUpdate = &sum
	}
	if u, ok := s.rec.Last(p.name); ok {
		sum := u.Summary()
		out.LastUpdate = &sum
	}
	hist := s.rec.History(p.name)
	if len(hist) > 30 {
		hist = hist[len(hist)-30:]
	}
	for _, u := range hist {
		out.History = append(out.History, observe.UpdatePoint{ID: u.ID, State: u.State, Cause: u.Cause,
			Started: u.Started, DurationMS: u.DurationMS, Rows: u.Rows})
	}
	return out
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return slices.Clone(s)
}

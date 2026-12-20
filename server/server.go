// Package server runs pipelines as a long-lived service with an HTTP API,
// a live event stream, Prometheus metrics, health checks and the embedded
// dashboard (package server/internal/ui). It uses net/http only.
//
//	srv := server.New(
//	    server.Pipelines(ingest, analytics),
//	    server.Checkpoints("s3://lake/_checkpoints"),
//	    server.Address("127.0.0.1:8080"),
//	    server.Dashboard(), server.Metrics(),
//	)
//	log.Fatal(srv.Run(ctx))
//
// Run stops cleanly on ctx cancel, SIGINT or SIGTERM: running updates get
// a grace period, the HTTP server drains, and Run returns nil.
//
// Security defaults: the server listens on 127.0.0.1. A bearer token
// (Token, or the STREAM_TOKEN environment variable) protects every
// endpoint except /healthz and /readyz. Each token has a role (viewer,
// operator, editor, admin; RoleToken), and each route needs one (see
// access.go). Without a token, a server on a non-loopback address is
// read-only: control actions are refused. Control
// POSTs from another origin are refused (CSRF), and a loopback server
// only answers Host names that are loopback (DNS rebinding).
//
// The JSON API is described in API.md next to this file.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/secrets"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/notify"
	"github.com/uhstray-io/stream/observe"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// DefaultTrigger is the trigger of pipelines given with Pipelines: every
// config.DefaultEvery (10s).
var DefaultTrigger = schedule.Every(config.DefaultEvery)

// Server is the service with its HTTP API.
type Server struct {
	cfg     serverConfig
	svc     *schedule.Service
	rec     *observe.Recorder
	met     *observe.Metrics
	sampler *observe.Sampler
	// notifier posts notices to the webhooks; nil without any.
	notifier *notify.Notifier
	taps     *engine.Taps
	mux      *http.ServeMux
	handler  http.Handler // mux, with the Opener option in each request
	// registered are the patterns of mux, each in routeAccess.
	registered []string
	addErrs    []error

	editor editorHub

	// settings are the saved pipeline settings; settingsMu serializes
	// changes to them and the runs with their own settings, and guards
	// pending and skipped. pending holds the changes of definition that
	// wait for their pipeline's idle point; skipped the pipelines that do
	// not run because their saved settings could not be used, with why.
	settings   *settingsStore
	settingsMu sync.Mutex
	// backfills are the backfills of every pipeline (backfills.go).
	backfills *backfillStore
	pending   map[string]*pendingChange
	skipped   map[string]string
	// ignored are saved layers found under the checkpoints that do not
	// apply, because the target refuses saved settings.
	ignored map[string]config.Overrides

	// lineageWritten is the lineage snapshots this process has already
	// put in the lake, keyed by pipeline, table and fingerprint, so a
	// catalog tick that changes nothing costs no reads. Only the catalog
	// sync goroutine touches it.
	lineageWritten map[string]bool

	mu      sync.Mutex
	addr    string // the address Run listens on
	tables  map[string]tableSample
	cat     *catalog.Reader
	started time.Time
	// runCtx is the context RunService runs the service with, for the
	// work that outlives a request; watching names the pipelines whose
	// pending full refresh is watched (watchRefresh).
	runCtx   context.Context
	watching map[string]bool
}

type tableSample struct {
	version int64
	stats   observe.TableStats
}

type serverConfig struct {
	name        string
	version     string
	checkpoints string
	storage     string
	project     string
	opener      storage.Opener
	address     string
	// tokens are the bearer tokens, each with the name events record as
	// the actor (Token is the one named "default").
	tokens      []config.NamedToken
	allowAnon   bool
	dashboard   bool
	metrics     bool
	signals     bool
	listener    net.Listener
	onListen    func(addr string)
	log         *slog.Logger
	history     int
	retention   time.Duration
	interval    time.Duration
	keep        int
	svcOpts     []schedule.Option
	engOpts     []engine.Option
	pipelines   []pipelineSpec
	deployments map[string]sqlproject.Spec
	engineLimit int64
	discovery   *config.Config
	// source is the config of the SQL pipelines whose settings the
	// settings API can change (FromConfig); nil for other servers.
	source *config.Config
	// target is the target of stream.yaml the server runs; savedSettings
	// is config.SavedSettingsRefuse when only the file counts.
	target        string
	savedSettings string
	// settings are the saved settings, read by FromConfig; New makes an
	// empty store for other servers.
	settings *settingsStore
	// declaredTriggers are the triggers the pipelines were added with,
	// before saved settings: what "reset" goes back to.
	declaredTriggers map[string]schedule.Trigger
	// settingsWait is how long a settings change waits for its pipeline
	// to be idle before the API answers that it is pending.
	settingsWait time.Duration
	// settingsVersions is how many versions of each pipeline's saved
	// settings the history keeps.
	settingsVersions int
	// secrets resolve the {{secret:name}} references of the SQL, and mask
	// their values in every API answer and log line. Nil: no secrets.
	secrets *secrets.Store
	// notifyTargets and notifyRules are the webhooks (Notifications).
	notifyTargets []notify.Target
	notifyRules   []notify.Rule
}

type pipelineSpec struct {
	p    engine.Pipeline
	t    schedule.Trigger
	opts []schedule.PipelineOption
}

// Option configures a Server.
type Option func(*serverConfig)

// Pipelines adds pipelines with DefaultTrigger (every 10s).
func Pipelines(ps ...engine.Pipeline) Option {
	return func(c *serverConfig) {
		for _, p := range ps {
			c.pipelines = append(c.pipelines, pipelineSpec{p: p, t: DefaultTrigger})
		}
	}
}

// Pipeline adds one pipeline with its trigger and options (such as
// schedule.Origin("sql", dir) or schedule.DependsOn).
func Pipeline(p engine.Pipeline, t schedule.Trigger, opts ...schedule.PipelineOption) Option {
	return func(c *serverConfig) { c.pipelines = append(c.pipelines, pipelineSpec{p, t, opts}) }
}

// Checkpoints sets the checkpoint location (required).
func Checkpoints(url string) Option { return func(c *serverConfig) { c.checkpoints = url } }

// Storage sets the lake: the folder or bucket where this server's tables
// live (config's storage key). The catalog is kept under it, in
// <storage>/_catalog, and the service registers its tables there. Without
// it the catalog shows only the tables of the running pipelines.
func Storage(url string) Option { return func(settings *serverConfig) { settings.storage = url } }

// Project is the folder of SQL pipelines the workspace editor reads and
// writes. Without it the Editor page still draws and still validates, but
// it has nowhere to save: a server that only runs pipelines does not get
// an editor that can change them.
func Project(dir string) Option { return func(settings *serverConfig) { settings.project = dir } }

// Address sets the listen address; the default is config.DefaultAddress
// (127.0.0.1:8081).
func Address(addr string) Option { return func(c *serverConfig) { c.address = addr } }

// Token sets the bearer token named "default" (config's
// server.auth_token). The default is $STREAM_TOKEN; empty means no such
// token. NamedToken adds others.
func Token(token string) Option { return func(cfg *serverConfig) { cfg.setDefaultToken(token) } }

// Opener makes every storage access of the server use open (such as an
// s3.Opener built from stream.yaml): describing the pipelines, the engine
// runs, the update history, the table pages and the metric samples. It is
// carried in the contexts, as storage.WithOpener does. Without it, storage
// URLs open with storage.Open's default (environment credentials).
func Opener(open storage.Opener) Option { return func(c *serverConfig) { c.opener = open } }

// AllowUnauthenticated lets a server on a non-loopback address without a
// token accept control actions (config's server.allow_unauthenticated).
// Without it such a server is read-only.
func AllowUnauthenticated() Option { return func(c *serverConfig) { c.allowAnon = true } }

// Dashboard serves the web dashboard at /.
func Dashboard() Option { return func(c *serverConfig) { c.dashboard = true } }

// Metrics serves Prometheus metrics at /metrics.
func Metrics() Option { return func(c *serverConfig) { c.metrics = true } }

// Name sets the service name shown by the dashboard.
func Name(n string) Option { return func(c *serverConfig) { c.name = n } }

// Version sets the version shown by the dashboard; the default is the
// module version from the build info.
func Version(v string) Option { return func(c *serverConfig) { c.version = v } }

// Logger sets the logger.
func Logger(l *slog.Logger) Option { return func(c *serverConfig) { c.log = l } }

// MaxUpdates sets how many updates per pipeline are kept (config's
// history.max_updates; default 1000).
func MaxUpdates(n int) Option { return func(c *serverConfig) { c.history = n } }

// Retention drops updates that ended longer than d ago (config's
// history.retention; default 30 days), from the history the dashboard
// shows and from the event log on disk (engine.EventRetention). 0 keeps
// events for ever, and updates until MaxUpdates, which limits the
// dashboard's history alone.
func Retention(d time.Duration) Option { return func(c *serverConfig) { c.retention = d } }

// SampleEvery sets how often the dashboard's metric series are sampled
// (default 5s) and how many samples are kept (default 720: one hour).
func SampleEvery(d time.Duration, keep int) Option {
	return func(c *serverConfig) { c.interval, c.keep = d, keep }
}

// ServiceOptions passes options to the scheduler (ShutdownGrace,
// MaxConcurrentUpdates, ContinuousIdle ...).
func ServiceOptions(opts ...schedule.Option) Option {
	return func(c *serverConfig) { c.svcOpts = append(c.svcOpts, opts...) }
}

// EngineOptions passes options to the engine of every update.
func EngineOptions(opts ...engine.Option) Option {
	return func(c *serverConfig) { c.engOpts = append(c.engOpts, opts...) }
}

// Listener makes Run serve on ln, which the caller opened (so a taken port
// fails before anything starts). Address is then ignored: the loopback and
// read-only rules use ln's address.
func Listener(ln net.Listener) Option { return func(c *serverConfig) { c.listener = ln } }

// OnListen calls f with the address Run listens on, once it listens.
func OnListen(f func(addr string)) Option { return func(c *serverConfig) { c.onListen = f } }

// NoSignals makes Run ignore SIGINT and SIGTERM (stop it with its context).
func NoSignals() Option { return func(c *serverConfig) { c.signals = false } }

// SettingsWait sets how long a settings change that replaces the
// pipeline's definition waits for the pipeline to be idle before the API
// answers 202 with the change pending (default 3s). The change still
// applies at the pipeline's next idle point.
func SettingsWait(wait time.Duration) Option {
	return func(cfg *serverConfig) { cfg.settingsWait = max(wait, 0) }
}

// Target names the target of stream.yaml the server runs (config's
// Target), for the API and the dashboard, and says whether settings may
// be saved over the file: config.SavedSettingsAllow (the default) or
// config.SavedSettingsRefuse, which refuses every save and leaves saved
// settings found at start unapplied.
func Target(name, savedSettings string) Option {
	return func(cfg *serverConfig) {
		cfg.target = name
		cfg.savedSettings = savedSettings
	}
}

// SettingsHistory sets how many versions of each pipeline's saved
// settings the settings history keeps (config's
// history.settings_versions; default 100; 0 is the default). The oldest
// go first.
func SettingsHistory(versions int) Option {
	return func(cfg *serverConfig) {
		if versions <= 0 {
			versions = config.DefaultSettingsVersions
		}
		cfg.settingsVersions = versions
	}
}

// Secrets gives the server the secrets that the SQL's {{secret:name}}
// references resolve to. The server masks their values in every API
// answer, event and log line, as <secret:name>. FromConfig reads them from
// the environment and the config's secrets file.
func Secrets(store *secrets.Store) Option {
	return func(cfg *serverConfig) { cfg.secrets = store }
}

// New returns a server. Errors in the pipelines are reported by Run.
func New(opts ...Option) *Server {
	cfg := serverConfig{name: "stream", address: config.DefaultAddress, signals: true,
		log: slog.Default(), history: config.DefaultMaxUpdates, retention: config.DefaultRetention, interval: 5 * time.Second, keep: 720,
		settingsWait: 3 * time.Second, settingsVersions: config.DefaultSettingsVersions}
	cfg.setDefaultToken(os.Getenv(config.AuthTokenEnv))
	for _, o := range opts {
		o(&cfg)
	}
	if !cfg.secrets.Empty() {
		cfg.log = slog.New(cfg.secrets.Handler(cfg.log.Handler()))
	}
	if cfg.version == "" {
		cfg.version = "devel"
		if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
			cfg.version = bi.Main.Version
		}
	}
	if cfg.settings == nil {
		cfg.settings = newSettingsStore(cfg.checkpoints)
	}
	cfg.declaredTriggers = map[string]schedule.Trigger{}
	for _, spec := range cfg.pipelines {
		cfg.declaredTriggers[spec.p.Name()] = spec.t
	}
	s := &Server{cfg: cfg, tables: map[string]tableSample{}, settings: cfg.settings, pending: map[string]*pendingChange{},
		skipped: map[string]string{}, ignored: map[string]config.Overrides{}, watching: map[string]bool{}, backfills: newBackfillStore(cfg.checkpoints)}
	if err := config.CheckTokens(config.Server{Tokens: cfg.tokens}); err != nil {
		s.addErrs = append(s.addErrs, fmt.Errorf("server: %w", err))
	}
	cfg.settings.keep = cfg.settingsVersions
	s.taps = engine.NewTaps()
	s.met = observe.NewMetrics()
	s.rec = observe.NewRecorder(observe.WithMetrics(s.met), observe.Persist(cfg.checkpoints),
		observe.HistoryLimit(cfg.history), observe.Retention(cfg.retention), observe.Logger(cfg.log),
		observe.Opener(cfg.opener), observe.Mask(maskOf(cfg.secrets)))
	s.sampler = observe.NewSampler(s.met, cfg.interval, cfg.keep)
	notifier, err := s.startNotifier()
	if err != nil {
		s.addErrs = append(s.addErrs, err)
	}
	s.notifier = notifier
	// Every engine publishes to one tap set, so the inspector can show the
	// rows going through a running pipeline. A pipeline nobody watches
	// pays one atomic load per epoch for it and nothing else.
	engOpts := append([]engine.Option{engine.WithTaps(s.taps), engine.EventRetention(cfg.retention)}, cfg.engOpts...)
	if cfg.opener != nil {
		engOpts = append([]engine.Option{engine.Opener(cfg.opener)}, engOpts...)
	}
	if mask := maskOf(cfg.secrets); mask != nil {
		// No secret value reaches a file the engine writes (ADR-0039).
		engOpts = append([]engine.Option{engine.Mask(mask)}, engOpts...)
	}
	svcOpts := append([]schedule.Option{schedule.Checkpoints(cfg.checkpoints), schedule.Logger(cfg.log),
		schedule.EngineOptions(engOpts...), schedule.Notifications(notifier)}, cfg.svcOpts...)
	s.svc = schedule.New(s.rec, s.met, svcOpts...)
	ctx := s.withOpener(context.Background())
	for _, ps := range cfg.pipelines {
		if err := s.svc.Add(ctx, ps.p, ps.t, ps.opts...); err != nil {
			s.addErrs = append(s.addErrs, err)
		}
	}
	// A scope that names a pipeline the server does not run gives no
	// rights there; it may be a typo, or a pipeline deployed later.
	names := s.svc.Names()
	for _, named := range cfg.tokens {
		for _, pipeline := range named.Pipelines {
			if !slices.Contains(names, pipeline) {
				cfg.log.Warn("server: a token's pipelines name one this server does not run", "token", named.Name, "pipeline", pipeline)
			}
		}
	}
	s.mux = s.routes()
	s.handler = s.mux
	if cfg.opener != nil {
		s.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.mux.ServeHTTP(w, r.WithContext(s.withOpener(r.Context())))
		})
	}
	if !cfg.secrets.Empty() {
		s.handler = maskSecrets(s.handler, cfg.secrets)
	}
	return s
}

// withOpener returns ctx carrying the Opener option, if one was given.
func (s *Server) withOpener(ctx context.Context) context.Context {
	if s.cfg.opener == nil {
		return ctx
	}
	return storage.WithOpener(ctx, s.cfg.opener)
}

// Service returns the scheduler.
func (s *Server) Service() *schedule.Service { return s.svc }

// Recorder returns the run model recorder.
func (s *Server) Recorder() *observe.Recorder { return s.rec }

// Addr returns the address Run listens on, once it listens.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// Handler returns the HTTP handler (API, metrics, health and dashboard).
// Run serves it; tests may serve it with httptest. The service must be
// running (Run or RunService) for the API to show live data.
func (s *Server) Handler() http.Handler { return s.handler }

// Run starts the service and the HTTP server, and returns when ctx is
// canceled or the process gets SIGINT or SIGTERM (unless NoSignals), after
// a clean shutdown.
func (s *Server) Run(ctx context.Context) error {
	if len(s.addErrs) > 0 {
		return errors.Join(s.addErrs...)
	}
	if s.cfg.checkpoints == "" {
		return errors.New("server: no checkpoint location: use server.Checkpoints(url)")
	}
	ctx = s.withOpener(ctx)
	if s.cfg.signals {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
	}
	// The service stops with ctx, or when the HTTP server fails. Its
	// saved settings are ready before the server listens, so the first
	// request sees the service as it starts.
	svcCtx, stopSvc := context.WithCancel(ctx)
	defer stopSvc()
	records, err := s.startService(svcCtx)
	if err != nil {
		return err
	}
	ln := s.cfg.listener
	if ln == nil {
		var err error
		if ln, err = net.Listen("tcp", s.cfg.address); err != nil {
			return fmt.Errorf("server: %w", err)
		}
	}
	s.mu.Lock()
	s.addr = ln.Addr().String()
	s.mu.Unlock()
	if s.cfg.onListen != nil {
		s.cfg.onListen(s.addr)
	}
	hs := &http.Server{Handler: s.handler, ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	s.cfg.log.Info("server: listening", "address", "http://"+s.addr, "dashboard", s.cfg.dashboard, "metrics", s.cfg.metrics,
		"auth", s.authEnabled())

	httpErr := make(chan error, 1)
	go func() { httpErr <- hs.Serve(ln) }()
	svcErr := make(chan error, 1)
	go func() { svcErr <- s.runService(svcCtx, records) }()

	var errs []error
	select {
	case err := <-httpErr:
		errs = append(errs, fmt.Errorf("server: %w", err))
		hs.Close() // connections that are still open
		stopSvc()
		if err := <-svcErr; err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, err)
		}
	case err := <-svcErr:
		if err != nil {
			errs = append(errs, err)
		}
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		// SSE streams end with the base context; give the rest 10s.
		if err := hs.Shutdown(sctx); err != nil {
			hs.Close()
		}
		cancel()
	}
	s.cfg.log.Info("server: stopped")
	return errors.Join(errs...)
}

// RunService runs the scheduler and the metrics sampler without the HTTP
// server (for programs that serve Handler themselves).
func (s *Server) RunService(ctx context.Context) error {
	if len(s.addErrs) > 0 {
		return errors.Join(s.addErrs...)
	}
	ctx = s.withOpener(ctx)
	records, err := s.startService(ctx)
	if err != nil {
		return err
	}
	return s.runService(ctx, records)
}

// startService notes the start time and gets the saved settings ready.
func (s *Server) startService(ctx context.Context) ([]settingsRecord, error) {
	s.mu.Lock()
	s.started = time.Now()
	s.mu.Unlock()
	return s.startSettings(ctx)
}

// runService runs the scheduler and the metrics sampler, and writes the
// records of the settings the pipelines start with.
func (s *Server) runService(ctx context.Context, records []settingsRecord) error {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	wg.Go(func() { s.writeRecords(ctx, records) })
	wg.Go(func() { s.sample(sctx) })
	wg.Go(func() { s.syncCatalog(sctx) })
	err := s.svc.Run(ctx)
	cancel()
	wg.Wait()
	s.closeNotifier(ctx)
	return err
}

// sample takes the dashboard's metric samples every interval.
func (s *Server) sample(ctx context.Context) {
	t := time.NewTicker(s.cfg.interval)
	defer t.Stop()
	s.sampleOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.sampleOnce(ctx)
		}
	}
}

func (s *Server) sampleOnce(ctx context.Context) {
	now := time.Now()
	running, rows := s.svc.RunningUpdates()
	s.sampler.SampleRuntime(now, running, rows)
	for _, p := range s.svc.Pipelines() {
		s.sampler.SampleState(now, p.Name, "", "", p.StateBytes)
		for _, n := range s.svc.NodeState(p.Name) {
			s.sampler.SampleState(now, p.Name, n.Node, n.Table, n.Bytes)
		}
		for _, src := range s.svc.Sources(p.Name) {
			s.sampler.SampleSource(now, p.Name, src)
		}
		info, ok := s.svc.Info(p.Name)
		if !ok {
			continue
		}
		for _, t := range info.Tables {
			if t.Location == "" || ctx.Err() != nil {
				continue
			}
			st, ok := s.tableStats(ctx, t.Location)
			if !ok {
				continue
			}
			s.sampler.SampleTable(now, p.Name, t.Name, st)
			s.met.TableBytes.With(p.Name, t.Name).Set(float64(st.Bytes))
			s.met.TableFiles.With(p.Name, t.Name).Set(float64(st.Files))
			if st.Rows != nil {
				s.met.TableRows.With(p.Name, t.Name).Set(float64(*st.Rows))
			}
			s.met.TableVersions.With(p.Name, t.Name).Set(float64(st.Versions))
			if st.LastCommit != nil {
				s.met.TableLastCommit.With(p.Name, t.Name).Set(float64(st.LastCommit.UnixMilli()) / 1000)
			}
		}
	}
}

// tableStats returns a table's size, reading its log only when its
// version changed.
func (s *Server) tableStats(ctx context.Context, location string) (observe.TableStats, bool) {
	v, err := table.LatestVersion(ctx, location)
	if err != nil {
		return observe.TableStats{}, false
	}
	s.mu.Lock()
	prev, ok := s.tables[location]
	s.mu.Unlock()
	if ok && prev.version == v {
		return prev.stats, true
	}
	st, _, err := observe.TableSize(ctx, location)
	if err != nil {
		return observe.TableStats{}, false
	}
	s.mu.Lock()
	s.tables[location] = tableSample{v, st}
	s.mu.Unlock()
	return st, true
}

// info returns GET /api/info.
func (s *Server) info(r *http.Request) observe.ServerInfo {
	s.mu.Lock()
	addr, started := s.addr, s.started
	s.mu.Unlock()
	if addr == "" {
		addr = s.cfg.address
	}
	ready, why := s.svc.Ready()
	who := callerOf(r)
	return observe.ServerInfo{Name: s.cfg.name, Version: s.cfg.version, Now: time.Now().UTC(), StartedAt: started.UTC(),
		Address: addr, ReadOnly: s.readOnly(r), Auth: s.authEnabled(), Checkpoints: s.cfg.checkpoints,
		GoVersion: runtime.Version(), Pipelines: len(s.svc.Names()), Ready: ready, NotReady: why,
		Target: s.cfg.target, SavedSettings: s.savedPolicy(),
		Caller: observe.Caller{Name: who.Name, Role: string(who.Role), Pipelines: who.Pipelines}}
}

// loopback reports whether the server only listens on loopback: the
// Listener's address if there is one, else the configured address.
func (s *Server) loopback() bool {
	addr := s.cfg.address
	if s.cfg.listener != nil {
		addr = s.cfg.listener.Addr().String()
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// readOnly reports whether control actions are refused for r: the server
// listens beyond loopback and has no token.
func (s *Server) readOnly(*http.Request) bool {
	return !s.authEnabled() && !s.cfg.allowAnon && !s.loopback()
}

// loopbackHost reports whether a Host header names a loopback host.
func loopbackHost(host string) bool {
	h := host
	if hh, _, err := net.SplitHostPort(host); err == nil {
		h = hh
	}
	h = strings.Trim(h, "[]")
	if strings.EqualFold(h, "localhost") || strings.HasSuffix(strings.ToLower(h), ".localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

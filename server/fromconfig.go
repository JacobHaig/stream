package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/schedule"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/storage/s3"
)

// FromConfig returns a server for a resolved config (config.Load or
// config.Discover): its SQL pipelines with their triggers, storage,
// checkpoints, listen address, auth token, dashboard and metrics switches,
// history limits, memory target and log settings. Options apply after
// the config, so they override it and may add Go pipelines (Pipeline,
// Pipelines) to run next to the SQL ones.
//
// The SQL files are parsed now: syntax errors, and tables defined in two
// pipelines, are returned here. Freshness bounds are checked against the
// effective triggers and upstream promises at startup and on replacement.
// A declaration with unachievable: warn logs a warning and permits startup.
// Binding errors are returned by Run.
//
// Relative paths in the SQL, such as read_files('landing/'), are relative
// to the working folder; `stream serve` changes to cfg.Dir first.
func FromConfig(cfg *config.Config, opts ...Option) (*Server, error) {
	open := S3Opener(cfg)
	o, err := configOptions(cfg, open)
	if err != nil {
		return nil, err
	}
	// The settings saved while the service last ran apply on top of the
	// file. They live under the checkpoints the server will use, which
	// opts may change.
	var probe serverConfig
	for _, option := range append(slices.Clone(o), opts...) {
		option(&probe)
	}
	ctx := context.Background()
	if open != nil {
		ctx = storage.WithOpener(ctx, open)
	}
	store := newSettingsStore(probe.checkpoints)
	names := make([]string, len(cfg.Pipelines))
	for i, declared := range cfg.Pipelines {
		names[i] = declared.Name
	}
	if err := store.load(ctx, names); err != nil {
		return nil, err
	}
	specs, err := sqlproject.SpecsOf(cfg, store.all())
	if err != nil {
		return nil, err
	}
	pr, err := sqlproject.Load(sqlproject.Options{Root: cfg.Dir, Storage: cfg.Storage, Checkpoints: cfg.Checkpoints, Opener: open}, specs)
	if err != nil {
		return nil, err
	}
	deployments := make(map[string]sqlproject.Spec)
	for i, sp := range pr.Pipelines {
		cp := cfg.Pipelines[i]
		effective, err := cfg.Effective(cp, store.get(cp.Name))
		if err != nil {
			return nil, err
		}
		t, err := Trigger(effective.Trigger)
		if err != nil {
			return nil, fmt.Errorf("pipeline %s: %w", cp.Name, err)
		}
		o = append(o, Pipeline(sp, t, schedule.Origin("sql", originPath(cfg.Dir, cp)), schedule.Freshness(cp.Freshness),
			schedule.Compute(specs[i].Compute)))
		// The editor rebuilds a pipeline from one SQL file named after it,
		// in any folder of the project. Once triggers cannot be replaced.
		if cp.Trigger.Kind != config.TriggerOnce && len(sp.Files) == 1 && editorFile(cfg.Dir, cp.Name, sp.Files[0]) {
			spec := specs[i]
			spec.Files = []string{sp.Files[0]}
			deployments[cp.Name] = spec
		}
	}
	var pools []schedule.Option
	for _, pool := range cfg.Pools() {
		pools = append(pools, schedule.ComputePool(pool.Name, pool.MaxConcurrentUpdates))
	}
	o = append(o, Project(cfg.Dir), ServiceOptions(append(pools, schedule.ValidateFreshnessOnReplace())...),
		withSettings(store))
	srv := New(append(o, opts...)...)
	srv.cfg.engineLimit = cfg.MemoryLimit
	for _, err := range srv.addErrs {
		if _, matched := errors.AsType[*schedule.FreshnessError](err); matched {
			return nil, err
		}
	}
	warnings, err := srv.svc.CheckFreshness()
	for _, warning := range warnings {
		srv.cfg.log.Warn(warning)
	}
	if err != nil {
		return nil, err
	}
	// The settings API rebuilds SQL pipelines the way they were built here,
	// so it may only when the server kept the config's locations.
	if srv.cfg.project == cfg.Dir && srv.cfg.storage == cfg.Storage && srv.svc.Checkpoints() == cfg.Checkpoints {
		srv.cfg.deployments = deployments
		srv.cfg.source = cfg
		if cfg.FolderDiscovery() {
			snapshot := *cfg
			srv.cfg.discovery = &snapshot
		}
	}
	return srv, nil
}

// editorFile reports whether the editor saves pipeline name in file: one
// SQL file named after the pipeline, inside the project folder.
func editorFile(dir, name, file string) bool {
	relative, err := filepath.Rel(dir, file)
	return err == nil && filepath.IsLocal(relative) && filepath.Base(relative) == name+".sql"
}

// withSettings gives the server the settings FromConfig read.
func withSettings(store *settingsStore) Option {
	return func(cfg *serverConfig) { cfg.settings = store }
}

// ConfigOptions returns the server options for the settings of a config,
// without its pipelines: for programs that build their pipelines in Go but
// take everything else from stream.yaml. With an s3 section, it includes
// Opener(S3Opener(cfg)); Go pipelines that read the same storage should
// use that opener too (stream.Opener).
func ConfigOptions(cfg *config.Config) ([]Option, error) {
	return configOptions(cfg, S3Opener(cfg))
}

// configOptions is ConfigOptions with the storage opener already built
// (nil: none).
func configOptions(cfg *config.Config, open storage.Opener) ([]Option, error) {
	logger, err := configLogger(cfg.Log)
	if err != nil {
		return nil, err
	}
	o := []Option{
		Name(cfg.Name),
		Checkpoints(cfg.Checkpoints),
		Storage(cfg.Storage),
		Address(cfg.Server.Address),
		Token(string(cfg.Server.AuthToken)),
		MaxUpdates(cfg.History.MaxUpdates),
		Retention(cfg.History.Retention),
		EngineOptions(engine.MemoryLimit(cfg.MemoryLimit)),
		Logger(logger),
	}
	if cfg.Server.AllowUnauthenticated {
		o = append(o, AllowUnauthenticated())
	}
	if cfg.Server.Dashboard {
		o = append(o, Dashboard())
	}
	if cfg.Server.Metrics {
		o = append(o, Metrics())
	}
	if open != nil {
		o = append(o, Opener(open))
	}
	freshOpts := []schedule.Option{schedule.FreshnessCheck(cfg.Freshness.Check)}
	if cfg.Freshness.Webhook != "" {
		freshOpts = append(freshOpts, schedule.FreshnessWebhook(cfg.Freshness.Webhook))
	}
	o = append(o, ServiceOptions(freshOpts...))
	return o, nil
}

// Trigger converts a config trigger to a scheduler trigger.
func Trigger(t config.Trigger) (schedule.Trigger, error) {
	switch t.Kind {
	case config.TriggerEvery:
		return schedule.Every(t.Every), nil
	case config.TriggerOnArrival:
		return schedule.OnArrival(t.Every, t.Settle), nil
	case config.TriggerContinuous:
		return schedule.Continuous(), nil
	case config.TriggerManual:
		return schedule.Manual(), nil
	case config.TriggerOnce:
		return schedule.Once(), nil
	case config.TriggerCron:
		var c *schedule.Cron
		var err error
		if t.Timezone != "" {
			c, err = schedule.ParseCronIn(t.Cron, t.Timezone)
		} else {
			c, err = schedule.ParseCron(t.Cron)
		}
		if err != nil {
			return schedule.Trigger{}, err
		}
		return schedule.CronTrigger(c), nil
	}
	return schedule.Trigger{}, fmt.Errorf("unknown trigger %q", t.Kind)
}

// configLogger returns a logger to stderr with the config's level and
// format.
func configLogger(l config.Log) (*slog.Logger, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(l.Level)); err != nil {
		return nil, fmt.Errorf("log.level: %w", err)
	}
	ho := &slog.HandlerOptions{Level: level}
	if l.Format == "json" {
		return slog.New(slog.NewJSONHandler(os.Stderr, ho)), nil
	}
	return slog.New(slog.NewTextHandler(os.Stderr, ho)), nil
}

// originPath is the pipeline's sql entries for the dashboard, relative to
// the project folder.
func originPath(dir string, p *config.Pipeline) string {
	out := make([]string, len(p.SQL))
	for i, s := range p.SQL {
		if filepath.IsAbs(s) {
			if r, err := filepath.Rel(dir, s); err == nil && !strings.HasPrefix(r, "..") {
				s = r
			}
		}
		out[i] = filepath.ToSlash(s)
	}
	return strings.Join(out, ", ")
}

// S3Opener returns the storage opener for the config's s3 settings, or nil
// when it has none (s3:// URLs then use the AWS_* environment). FromConfig
// gives it to its pipelines and to the server (Opener); a program that reads
// the same storage itself puts it in its context with storage.WithOpener.
func S3Opener(cfg *config.Config) storage.Opener {
	s := cfg.S3
	if s.IsZero() {
		return nil
	}
	return s3.Opener(s3.Config{
		Region: s.Region, Endpoint: s.Endpoint, PathStyle: s.PathStyle,
		Credentials: s3.Credentials{AccessKeyID: s.AccessKeyID, SecretAccessKey: string(s.SecretAccessKey),
			SessionToken: string(s.SessionToken)},
	})
}

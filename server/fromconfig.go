package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/engine"
	"github.com/uhstray-io/stream/internal/secrets"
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
	failed := store.load(ctx, names)
	if err := failed[""]; err != nil {
		return nil, err
	}
	skipped := map[string]string{}
	var ignored map[string]config.Overrides
	if cfg.SavedSettings == config.SavedSettingsRefuse {
		// Only the file counts: a saved layer is kept aside, and a file
		// that cannot be read holds back nothing.
		ignored = store.setAside(names)
		failed = nil
	}
	for name, err := range failed {
		skipped[name] = skipMessage(name, err)
	}
	loaded, specs, err := loadWithSettings(cfg, open, probe.secrets, store, skipped)
	if err != nil {
		return nil, err
	}
	deployments := make(map[string]sqlproject.Spec)
	for i, built := range loaded.Pipelines {
		declared := cfg.Pipelines[i]
		if _, skip := skipped[declared.Name]; skip {
			continue
		}
		effective, err := cfg.Effective(declared, store.get(declared.Name))
		if err != nil {
			return nil, err
		}
		trigger, err := Trigger(effective.Trigger)
		if err != nil {
			return nil, fmt.Errorf("pipeline %s: %w", declared.Name, err)
		}
		options := []schedule.PipelineOption{schedule.Origin("sql", originPath(cfg.Dir, declared)), schedule.Freshness(declared.Freshness),
			schedule.Compute(specs[i].Compute), schedule.WithPolicy(PolicyOf(effective.Settings))}
		if store.refreshPending(declared.Name) {
			options = append(options, schedule.RefreshAtStart("a full refresh for saved settings that the service stopped before"))
		}
		o = append(o, Pipeline(built, trigger, options...))
		// The editor rebuilds a pipeline from one SQL file named after it,
		// in any folder of the project. Once triggers cannot be replaced.
		if declared.Trigger.Kind != config.TriggerOnce && len(built.Files) == 1 && editorFile(cfg.Dir, declared.Name, built.Files[0]) {
			spec := specs[i]
			spec.Files = []string{built.Files[0]}
			deployments[declared.Name] = spec
		}
	}
	var pools []schedule.Option
	for _, pool := range cfg.Pools() {
		pools = append(pools, schedule.ComputePool(pool.Name, pool.MaxConcurrentUpdates))
	}
	for _, spec := range probe.pipelines {
		names = append(names, spec.p.Name())
	}
	targets, rules, err := notificationsOf(cfg, names, probe.secrets)
	if err != nil {
		return nil, err
	}
	windows, err := maintenanceOf(cfg, names)
	if err != nil {
		return nil, err
	}
	o = append(o, Project(cfg.Dir), ServiceOptions(append(pools, schedule.ValidateFreshnessOnReplace(), schedule.Maintenance(windows...),
		schedule.ShutdownGrace(cfg.Server.ShutdownGrace))...),
		withSettings(store), Notifications(targets, rules))
	srv := New(append(o, opts...)...)
	srv.cfg.engineLimit = cfg.MemoryLimit
	srv.skipped = skipped
	maps.Copy(srv.ignored, ignored)
	for _, name := range slices.Sorted(maps.Keys(ignored)) {
		srv.cfg.log.Warn("server: saved settings do not apply: the target refuses saved settings (saved_settings: refuse); move them into stream.yaml or reset them",
			"pipeline", name, "file", settingsKey(name))
	}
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

// loadWithSettings loads the SQL project of cfg with the saved settings
// of each pipeline on top of the file. A pipeline whose saved settings the
// config cannot take (a removed pool, a value the SQL cannot parse) is
// added to skipped and loaded with the file's settings alone: it does not
// run, but the pipelines that read its tables still find them. It returns
// the project and each pipeline's spec, in the order of cfg.Pipelines. An
// error that the file's settings alone also give is returned.
func loadWithSettings(cfg *config.Config, open storage.Opener, vault *secrets.Store, store *settingsStore, skipped map[string]string) (*sqlproject.Project, []sqlproject.Spec, error) {
	file, err := sqlproject.SpecsOf(cfg, nil)
	if err != nil {
		return nil, nil, err
	}
	options := sqlproject.Options{Root: cfg.Dir, Storage: cfg.Storage, Checkpoints: cfg.Checkpoints, Opener: open, Secrets: vault}
	specs := slices.Clone(file)
	var saved []int // the pipelines that load with saved settings
	for i, declared := range cfg.Pipelines {
		if _, skip := skipped[declared.Name]; skip {
			continue
		}
		overrides := store.get(declared.Name)
		if overrides.IsZero() {
			continue
		}
		spec, err := sqlproject.SpecOf(cfg, declared, overrides)
		if err != nil {
			skipped[declared.Name] = skipMessage(declared.Name, err)
			continue
		}
		specs[i] = spec
		saved = append(saved, i)
	}
	project, err := sqlproject.Load(options, specs)
	if err != nil && len(saved) > 0 {
		// Find the saved settings that break the load: each on top of the
		// file's settings alone.
		if _, fileErr := sqlproject.Load(options, file); fileErr != nil {
			return nil, nil, err
		}
		for _, index := range saved {
			trial := slices.Clone(file)
			trial[index] = specs[index]
			if _, trialErr := sqlproject.Load(options, trial); trialErr != nil {
				name := cfg.Pipelines[index].Name
				skipped[name] = skipMessage(name, trialErr)
				specs[index] = file[index]
			}
		}
		project, err = sqlproject.Load(options, specs)
	}
	if err != nil {
		return nil, nil, err
	}
	for name := range skipped {
		store.forget(name)
	}
	return project, specs, nil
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
	vault, err := secrets.FromEnvironment(cfg.Secrets.File)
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
		SettingsHistory(cfg.History.SettingsVersions),
		Retention(cfg.History.Retention),
		EngineOptions(engine.MemoryLimit(cfg.MemoryLimit)),
		Logger(logger),
		Secrets(vault),
		Target(cfg.Target, cfg.SavedSettings),
	}
	for _, named := range cfg.Server.Tokens {
		o = append(o, RoleToken(named.Name, string(named.Token), named.Role, named.Pipelines...))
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
	o = append(o, ServiceOptions(schedule.FreshnessCheck(cfg.Freshness.Check)))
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

// PolicyOf converts the timeout, retries, priority and run-as identity of
// a pipeline's settings to a scheduler policy.
func PolicyOf(settings config.Settings) schedule.Policy {
	retries := schedule.Retries{Backoff: settings.Retries.Backoff, MaxBackoff: settings.Retries.MaxBackoff,
		Kinds: slices.Clone(settings.Retries.Kinds)}
	if settings.Retries.Count != nil {
		retries.Limited, retries.Count = true, *settings.Retries.Count
	}
	return schedule.Policy{Timeout: settings.Timeout, Retries: retries, Priority: settings.Priority, RunAs: settings.RunAs}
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

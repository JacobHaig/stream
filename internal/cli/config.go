package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/server"
	"github.com/uhstray-io/stream/storage"
)

// A missing flag inherits memory_limit. An explicit zero turns it off.
type memoryLimitFlag struct {
	bytes int64
	set   bool
}

func (limit *memoryLimitFlag) register(flags *flag.FlagSet) {
	const usage = "shared engine target in `bytes` (e.g. 256MiB). Overrides memory_limit in stream.yaml. " +
		"Zero turns it off (default). Process RSS can exceed the target."
	flags.Func("memory-limit", usage, func(value string) error {
		size, err := nodemem.ParseBytes(value)
		if err != nil {
			return err
		}
		limit.bytes, limit.set = size, true
		return nil
	})
}

func (limit memoryLimitFlag) resolve(configured int64) int64 {
	if limit.set {
		return limit.bytes
	}
	return configured
}

// targetFlag is --target: the target of stream.yaml a command applies.
// Without it, config reads STREAM_TARGET.
type targetFlag struct {
	name string
	set  bool
}

func (target *targetFlag) register(flags *flag.FlagSet) {
	flags.Func("target", "apply target `NAME` of stream.yaml (default $"+config.TargetEnv+"); an empty name applies the file with no target",
		func(value string) error {
			target.name, target.set = strings.TrimSpace(value), true
			return nil
		})
}

// options are the config options of the flag.
func (target targetFlag) options() []config.Option {
	if !target.set {
		return nil
	}
	return []config.Option{config.WithTarget(target.name)}
}

// chosen is the target the flag or STREAM_TARGET names; "" for none.
func (target targetFlag) chosen() string {
	if target.set {
		return target.name
	}
	return strings.TrimSpace(os.Getenv(config.TargetEnv))
}

// noConfigTarget is the error for a target chosen for a project that has
// no config file, so no targets.
func (target targetFlag) noConfigTarget(arg string) error {
	if name := target.chosen(); name != "" {
		return fmt.Errorf("target %q: %s has no stream.yaml, so it has no targets; add one with a targets key, or unset %s and --target", name, arg, config.TargetEnv)
	}
	return nil
}

// configFile returns the config file that a command argument names: the
// argument itself when it is a file, or the config file in the folder (see
// config.FileNames). It returns "" when there is none.
func configFile(arg string) (string, error) {
	fi, err := os.Stat(arg)
	if err != nil {
		return "", err
	}
	if !fi.IsDir() {
		return arg, nil
	}
	var found []string
	for _, name := range config.FileNames {
		p := filepath.Join(arg, name)
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
			found = append(found, p)
		} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
	}
	switch len(found) {
	case 0:
		return "", nil
	case 1:
		return found[0], nil
	}
	return "", fmt.Errorf("%s has both %s and %s; keep one", arg, filepath.Base(found[0]), filepath.Base(found[1]))
}

// loadProjectConfig is loadProject for `stream run` and `stream validate`
// that also reads stream.yaml: arg is a folder or a config file. Without a
// config file it is loadProject. With one, the pipelines and memory
// target come from the config. The flags in o override its storage,
// checkpoints and parallelism. As without a config, --storage alone
// also moves the checkpoints to <storage>/_checkpoints.
func loadProjectConfig(arg string, o loadOptions) (*project, error) {
	file, err := configFile(arg)
	if err != nil {
		return nil, err
	}
	if file == "" {
		if err := o.target.noConfigTarget(arg); err != nil {
			return nil, err
		}
		return loadProject(arg, o)
	}
	cfg, err := config.Load(file, o.target.options()...)
	if err != nil {
		return nil, err
	}
	lake, checkpoints := cfg.Storage, cfg.Checkpoints
	if o.storage != "" {
		if lake, err = absURL(o.storage); err != nil {
			return nil, err
		}
		checkpoints = joinURL(lake, checkpointsDir)
	}
	if o.checkpoints != "" {
		if checkpoints, err = absURL(o.checkpoints); err != nil {
			return nil, err
		}
	}
	layers := map[string]config.Overrides{}
	if err := cfg.CheckOverrides(o.overrides); err != nil {
		return nil, fmt.Errorf("flags: %w", err)
	}
	var saved map[string]config.Overrides
	// With saved_settings: refuse, only stream.yaml counts.
	if o.saved && cfg.SavedSettings != config.SavedSettingsRefuse {
		names := make([]string, len(cfg.Pipelines))
		for i, pipeline := range cfg.Pipelines {
			names[i] = pipeline.Name
		}
		ctx := context.Background()
		if open := server.S3Opener(cfg); open != nil {
			ctx = storage.WithOpener(ctx, open)
		}
		if saved, err = server.SavedSettings(ctx, checkpoints, names); err != nil {
			return nil, err
		}
	}
	for _, pipeline := range cfg.Pipelines {
		layers[pipeline.Name] = saved[pipeline.Name].On(o.overrides)
	}
	specs, err := sqlproject.SpecsOf(cfg, layers)
	if err != nil {
		return nil, err
	}
	dirs := make([]string, len(cfg.Pipelines))
	for i, p := range cfg.Pipelines {
		if o.parallelism > 0 {
			specs[i].Parallelism = o.parallelism
		}
		dirs[i] = cfg.Dir
		if len(p.Files) > 0 {
			dirs[i] = filepath.Dir(p.Files[0])
		}
	}
	vault, err := o.secretsOf(cfg.Secrets.File)
	if err != nil {
		return nil, err
	}
	sp, err := sqlproject.Load(sqlproject.Options{Root: cfg.Dir, Storage: lake, Checkpoints: checkpoints,
		Opener: server.S3Opener(cfg), Configure: o.configure, Secrets: vault}, specs)
	if err != nil {
		return nil, err
	}
	// Relative paths in the SQL are relative to the project folder.
	if err := os.Chdir(cfg.Dir); err != nil {
		return nil, err
	}
	out := fromSQLProject(sp, dirs)
	out.secrets = vault
	out.retention = cfg.History.Retention
	for i, pipeline := range out.pipelines {
		effective, err := cfg.Effective(cfg.Pipelines[i], layers[cfg.Pipelines[i].Name])
		if err != nil {
			return nil, err
		}
		pipeline.trigger, pipeline.fresh, pipeline.timeout = effective.Trigger, cfg.Pipelines[i].Freshness, effective.Timeout
	}
	out.memoryLimit = cfg.MemoryLimit
	return out, nil
}

package cli

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/server"
)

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

// loadConfig returns the config of a command argument (a folder or a config
// file): the config file when there is one, else the folder layout.
func loadConfig(arg string) (*config.Config, error) {
	file, err := configFile(arg)
	if err != nil {
		return nil, err
	}
	if file == "" {
		return config.Discover(arg)
	}
	return config.Load(file)
}

// loadProjectConfig is loadProject for `stream run` and `stream validate`
// that also reads stream.yaml: arg is a folder or a config file. Without a
// config file it is loadProject. With one, the pipelines, storage,
// checkpoints and parallelism come from the config; the flags in o
// override them (--storage alone also moves the checkpoints to
// <storage>/_checkpoints, as without a config).
func loadProjectConfig(arg string, o loadOptions) (*project, error) {
	file, err := configFile(arg)
	if err != nil {
		return nil, err
	}
	if file == "" {
		return loadProject(arg, o)
	}
	cfg, err := config.Load(file)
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
	specs := make([]sqlproject.Spec, len(cfg.Pipelines))
	dirs := make([]string, len(cfg.Pipelines))
	for i, p := range cfg.Pipelines {
		specs[i] = sqlproject.Spec{Name: p.Name, Files: p.Files, Parallelism: p.Parallelism, Lineage: p.Lineage,
			Defaults: sqlproject.Defaults{RefreshPolicy: p.RefreshPolicy, OnViolation: p.Expectations.OnViolation,
				SchemaEvolution: p.SchemaEvolution}}
		if o.parallelism > 0 {
			specs[i].Parallelism = o.parallelism
		}
		dirs[i] = cfg.Dir
		if len(p.Files) > 0 {
			dirs[i] = filepath.Dir(p.Files[0])
		}
	}
	sp, err := sqlproject.Load(sqlproject.Options{Root: cfg.Dir, Storage: lake, Checkpoints: checkpoints,
		Opener: server.S3Opener(cfg), Configure: o.configure}, specs)
	if err != nil {
		return nil, err
	}
	// Relative paths in the SQL are relative to the project folder.
	if err := os.Chdir(cfg.Dir); err != nil {
		return nil, err
	}
	out := fromSQLProject(sp, dirs)
	for i, pipeline := range out.pipelines {
		pipeline.trigger, pipeline.fresh = cfg.Pipelines[i].Trigger, cfg.Pipelines[i].Freshness
	}
	return out, nil
}

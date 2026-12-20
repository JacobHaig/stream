package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// FileNames are the config file names Discover looks for, in order.
var FileNames = []string{"stream.yaml", "stream.yml", "stream.json"}

// Load reads, parses and validates the config file at path, then resolves
// it against the file's folder (see Resolve). A .json file is read as JSON,
// which the YAML subset includes. The target is the one WithTarget names,
// or else STREAM_TARGET's.
func Load(path string, options ...Option) (*Config, error) {
	return loadFile(path, false, optionsOf(options))
}

func loadFile(path string, allowEmpty bool, options loadOptions) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := parse(data, path, os.LookupEnv, options.targetName(os.LookupEnv, true))
	if err != nil {
		return nil, err
	}
	if err := c.resolve(filepath.Dir(path), path, allowEmpty); err != nil {
		return nil, err
	}
	return c, nil
}

// Discover returns the config of the project folder dir: its config file
// (one of FileNames) if it has one, or else the defaults, with one pipeline
// for dir and for each folder below it that holds .sql files. Folders whose
// names start with "_" or "." are skipped. The target is the one
// WithTarget names, or else STREAM_TARGET's; a folder with no config file
// has no targets.
func Discover(dir string, options ...Option) (*Config, error) {
	return discoverDir(dir, false, optionsOf(options))
}

// ForService accepts a folder or a config file. Folder discovery can start
// empty so the editor can create the first pipeline.
func ForService(path string, options ...Option) (*Config, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return loadFile(path, true, optionsOf(options))
	}
	return discoverDir(path, true, optionsOf(options))
}

func discoverDir(dir string, allowEmpty bool, options loadOptions) (*Config, error) {
	var found []string
	for _, name := range FileNames {
		p := filepath.Join(dir, name)
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
			found = append(found, p)
		} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	switch len(found) {
	case 0:
	case 1:
		return loadFile(found[0], allowEmpty, options)
	default:
		return nil, fmt.Errorf("%s has both %s and %s; keep one", dir, filepath.Base(found[0]), filepath.Base(found[1]))
	}
	if target := options.targetName(os.LookupEnv, true); target != "" {
		return nil, fmt.Errorf("target %q: %s has no stream.yaml, so it has no targets; add one with a targets key, or unset %s and --target", target, dir, TargetEnv)
	}
	c := defaults()
	c.discover = true
	if v, ok := os.LookupEnv(AuthTokenEnv); ok {
		c.Server.AuthToken = Secret(v)
	}
	c.Storage = DefaultStorage
	c.Checkpoints = joinLocation(DefaultStorage, CheckpointsDir)
	if err := c.resolve(dir, "", allowEmpty); err != nil {
		return nil, err
	}
	return c, nil
}

// Resolve ties a parsed config to its project folder dir: it sets Dir,
// defaults Name to the folder's name, makes local storage and checkpoint
// paths absolute, finds the pipelines from the folder layout when the
// config has no pipelines key, and sets each pipeline's Files. Every sql
// entry must name at least one file, and no file may belong to two
// pipelines.
func (cfg *Config) Resolve(dir string) error { return cfg.resolve(dir, "", false) }

func (cfg *Config) resolve(dir, file string, allowEmpty bool) error {
	root, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	if fi, err := os.Stat(root); err != nil {
		return err
	} else if !fi.IsDir() {
		return fmt.Errorf("%s is not a folder", dir)
	}
	cfg.Dir = root
	if cfg.Name == "" {
		cfg.Name = filepath.Base(root)
	}
	cfg.Storage = absLocation(root, cfg.Storage)
	cfg.Checkpoints = absLocation(root, cfg.Checkpoints)
	if cfg.Secrets.File != "" && !filepath.IsAbs(cfg.Secrets.File) {
		cfg.Secrets.File = filepath.Join(root, cfg.Secrets.File)
	}
	cfg.resolveNotifications(root)
	cfg.resolveIdentities(root)

	if cfg.discover {
		if err := cfg.discoverPipelines(allowEmpty); err != nil {
			return err
		}
		cfg.fromFolders = true
		cfg.discover = false
		return nil
	}

	var errs []error
	owner := map[string]*Pipeline{}
	for _, p := range cfg.Pipelines {
		p.Files = nil
		for _, entry := range p.SQL {
			files, err := sqlFiles(root, entry)
			if err != nil {
				errs = append(errs, &Error{File: file, Line: p.Line, Col: 1, Msg: fmt.Sprintf("pipeline %s: %v", p.Name, err)})
				continue
			}
			for _, f := range files {
				if other, ok := owner[f]; ok {
					if other != p {
						errs = append(errs, &Error{File: file, Line: p.Line, Col: 1,
							Msg: fmt.Sprintf("pipeline %s: %s also belongs to pipeline %s", p.Name, rel(root, f), other.Name)})
					}
					continue
				}
				owner[f] = p
				p.Files = append(p.Files, f)
			}
		}
	}
	return errors.Join(errs...)
}

// discoverPipelines sets Pipelines from the folder layout under c.Dir.
func (cfg *Config) discoverPipelines(allowEmpty bool) error {
	var skip []string // local storage and checkpoints are not pipelines
	for _, loc := range []string{cfg.Storage, cfg.Checkpoints} {
		if !isURL(loc) {
			skip = append(skip, filepath.Clean(loc))
		}
	}
	dirs, err := sqlDirs(cfg.Dir, skip)
	if err != nil {
		return err
	}
	if len(dirs) == 0 && !allowEmpty {
		return fmt.Errorf("no .sql files in %s or its folders", cfg.Dir)
	}
	var errs []error
	byName := map[string]*Pipeline{}
	cfg.Pipelines = nil
	for _, d := range dirs {
		p := &Pipeline{
			Name:     filepath.Base(d.dir),
			SQL:      []string{filepath.ToSlash(rel(cfg.Dir, d.dir))},
			Files:    d.files,
			Settings: cfg.Defaults.inherit(),
		}
		if prev, ok := byName[p.Name]; ok {
			errs = append(errs, fmt.Errorf("two pipelines are named %s: %s and %s; rename one folder",
				p.Name, prev.SQL[0], p.SQL[0]))
			continue
		}
		byName[p.Name] = p
		cfg.Pipelines = append(cfg.Pipelines, p)
	}
	if len(errs) == 0 {
		return cfg.applyOverlay()
	}
	return errors.Join(errs...)
}

// absLocation makes a local path absolute against root; URLs are kept.
func absLocation(root, loc string) string {
	if isURL(loc) || filepath.IsAbs(loc) {
		return loc
	}
	return filepath.Join(root, filepath.FromSlash(loc))
}

// sqlFiles returns the files an sql entry names: a folder (its .sql
// files), a glob (the .sql files it matches) or a file.
func sqlFiles(root, entry string) ([]string, error) {
	path := absLocation(root, entry)
	if strings.ContainsAny(entry, "*?[") {
		matches, err := filepath.Glob(path)
		if err != nil {
			return nil, fmt.Errorf("sql %q: %v", entry, err)
		}
		var files []string
		for _, m := range matches {
			if fi, err := os.Stat(m); err == nil && !fi.IsDir() && isSQL(m) {
				files = append(files, m)
			}
		}
		if len(files) == 0 {
			return nil, fmt.Errorf("sql %q matches no .sql files", entry)
		}
		slices.Sort(files)
		return files, nil
	}
	fi, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("sql %q: no such file or folder", entry)
	} else if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return []string{path}, nil
	}
	files, err := sqlIn(path)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("sql %q: the folder has no .sql files", entry)
	}
	return files, nil
}

func isSQL(name string) bool { return strings.EqualFold(filepath.Ext(name), ".sql") }

// sqlIn returns the .sql files directly in dir, sorted.
func sqlIn(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && isSQL(e.Name()) {
			files = append(files, filepath.Join(dir, e.Name()))
		}
	}
	slices.Sort(files)
	return files, nil
}

type sqlDir struct {
	dir   string
	files []string
}

// sqlDirs returns root and every folder under it that has .sql files, in
// path order, skipping folders whose names start with "_" or "." (the
// rules of the CLI's project loader) and the folders in skip.
func sqlDirs(root string, skip []string) ([]sqlDir, error) {
	var out []sqlDir
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if path != root && (strings.HasPrefix(d.Name(), "_") || strings.HasPrefix(d.Name(), ".") || slices.Contains(skip, path)) {
			return filepath.SkipDir
		}
		files, err := sqlIn(path)
		if err != nil {
			return err
		}
		if len(files) > 0 {
			out = append(out, sqlDir{dir: path, files: files})
		}
		return nil
	})
	return out, err
}

// rel returns path relative to root when it is below it, with forward
// slashes on every system because users see it; else path unchanged.
func rel(root, path string) string {
	if r, err := filepath.Rel(root, path); err == nil && !strings.HasPrefix(r, "..") {
		return filepath.ToSlash(r)
	}
	return path
}

// FolderDiscovery reports whether new SQL folders will run after restart.
func (cfg *Config) FolderDiscovery() bool { return cfg.fromFolders }

// DiscoverPipeline checks a saved folder against the same layout rules
// and defaults as startup, without changing the running configuration.
func (cfg Config) DiscoverPipeline(name string) (*Pipeline, error) {
	if !cfg.fromFolders {
		return nil, errors.New("add the pipeline to the project configuration and restart the server")
	}
	if err := cfg.discoverPipelines(false); err != nil {
		return nil, err
	}
	pipeline := cfg.Pipeline(name)
	if pipeline == nil || len(pipeline.Files) != 1 || pipeline.Files[0] != filepath.Join(cfg.Dir, name, name+".sql") {
		return nil, fmt.Errorf("save the pipeline in its own project folder as %s/%s.sql before deploying", name, name)
	}
	return pipeline, nil
}

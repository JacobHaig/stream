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
// which the YAML subset includes.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := parse(data, path, os.LookupEnv)
	if err != nil {
		return nil, err
	}
	if err := c.resolve(filepath.Dir(path), path); err != nil {
		return nil, err
	}
	return c, nil
}

// Discover returns the config of the project folder dir: its config file
// (one of FileNames) if it has one, or else the defaults, with one pipeline
// for dir and for each folder below it that holds .sql files. Folders whose
// names start with "_" or "." are skipped.
func Discover(dir string) (*Config, error) {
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
		return Load(found[0])
	default:
		return nil, fmt.Errorf("%s has both %s and %s; keep one", dir, filepath.Base(found[0]), filepath.Base(found[1]))
	}
	c := defaults()
	c.discover = true
	if v, ok := os.LookupEnv(AuthTokenEnv); ok {
		c.Server.AuthToken = Secret(v)
	}
	c.Storage = DefaultStorage
	c.Checkpoints = joinLocation(DefaultStorage, CheckpointsDir)
	if err := c.Resolve(dir); err != nil {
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
func (c *Config) Resolve(dir string) error { return c.resolve(dir, "") }

func (c *Config) resolve(dir, file string) error {
	root, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	if fi, err := os.Stat(root); err != nil {
		return err
	} else if !fi.IsDir() {
		return fmt.Errorf("%s is not a folder", dir)
	}
	c.Dir = root
	if c.Name == "" {
		c.Name = filepath.Base(root)
	}
	c.Storage = absLocation(root, c.Storage)
	c.Checkpoints = absLocation(root, c.Checkpoints)

	if c.discover {
		if err := c.discoverPipelines(); err != nil {
			return err
		}
		c.discover = false
		return nil
	}

	var errs []error
	owner := map[string]*Pipeline{}
	for _, p := range c.Pipelines {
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
func (c *Config) discoverPipelines() error {
	var skip []string // local storage and checkpoints are not pipelines
	for _, loc := range []string{c.Storage, c.Checkpoints} {
		if !isURL(loc) {
			skip = append(skip, filepath.Clean(loc))
		}
	}
	dirs, err := sqlDirs(c.Dir, skip)
	if err != nil {
		return err
	}
	if len(dirs) == 0 {
		return fmt.Errorf("no .sql files in %s or its folders", c.Dir)
	}
	var errs []error
	byName := map[string]*Pipeline{}
	c.Pipelines = nil
	for _, d := range dirs {
		p := &Pipeline{
			Name:     filepath.Base(d.dir),
			SQL:      []string{filepath.ToSlash(rel(c.Dir, d.dir))},
			Files:    d.files,
			Settings: c.Defaults.inherit(),
		}
		if prev, ok := byName[p.Name]; ok {
			errs = append(errs, fmt.Errorf("two pipelines are named %s: %s and %s; rename one folder",
				p.Name, prev.SQL[0], p.SQL[0]))
			continue
		}
		byName[p.Name] = p
		c.Pipelines = append(c.Pipelines, p)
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

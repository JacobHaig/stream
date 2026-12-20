package cli

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/internal/secrets"
	"github.com/uhstray-io/stream/internal/sqlproject"
	"github.com/uhstray-io/stream/storage"
)

// Defaults for the lake under a pipeline folder.
const (
	lakeDir        = "_lake"
	checkpointsDir = "_checkpoints"
)

// project is a folder of SQL pipelines: DIR and every folder below it
// that holds .sql files. Each such folder is one pipeline, named after the
// folder. Folders whose names start with "_" or "." are skipped (the
// default lake, _lake, lives in DIR). The pipelines are built by package
// internal/sqlproject; project adds what the commands print.
type project struct {
	root        string // absolute DIR
	storage     string // tables are at storage/<table>
	checkpoints string
	memoryLimit int64 // shared engine target in bytes, zero when off
	pipelines   []*sqlPipeline
	locations   map[string]string // table -> its own location, when it has one
	opener      storage.Opener    // from the config's s3 section; nil: the default
	retention   time.Duration     // history.retention: how long the event log keeps events
	// secrets resolve the SQL's {{secret:name}} references; the commands
	// mask their values in what they print.
	secrets *secrets.Store
}

// sqlPipeline is one folder of .sql files.
type sqlPipeline struct {
	name   string
	dir    string            // absolute
	files  []string          // absolute, in name order
	src    []string          // the text of each file, with each secret as <secret:name>
	tables []string          // tables its files define, in order
	at     map[string]string // table -> "file.sql:line"
	p      *sqlproject.Pipeline
	// trigger says when the pipeline runs, and fresh is its freshness
	// declaration; both come from stream.yaml, and a folder project uses
	// the defaults.
	trigger config.Trigger
	fresh   freshness.Declaration
	// timeout bounds one update of `stream run --once` (the timeout
	// setting); 0 is no limit.
	timeout time.Duration
}

// loadOptions say where tables and checkpoints go.
type loadOptions struct {
	storage     string // default <root>/_lake
	checkpoints string // default <storage>/_checkpoints when storage is the default
	parallelism int
	// overrides are settings given for this run (--param, --compute), on
	// top of stream.yaml and the settings `stream serve` saved.
	overrides config.Overrides
	// saved makes the run read the settings `stream serve` saved.
	saved bool
	// configure, when set, is called on each pipeline before its SQL files
	// are added, so Go code can add tables, functions and sources (a hook
	// for programs that embed the CLI, and for tests).
	configure func(*stream.Pipeline)
	// placeholders lets a secret that is not set stand for a placeholder
	// (secrets.Placeholder), for the commands that check or show the SQL
	// and do not run it.
	placeholders bool
	// target is the target of stream.yaml to apply (--target).
	target targetFlag
}

// masked returns env with output that masks the secrets the project's SQL
// uses: whatever a command prints (a plan, a row, an error) shows
// <secret:name> in place of a value.
func (loaded *project) masked(env *Env) *Env {
	if loaded.secrets.Empty() {
		return env
	}
	return &Env{Stdout: loaded.secrets.Writer(env.Stdout), Stderr: loaded.secrets.Writer(env.Stderr), Color: env.Color, ErrColor: env.ErrColor}
}

// mask masks the values of the project's secrets in a text, or is nil
// when the project uses none. The engine's event log and the lineage
// records go through it before they are written.
func (loaded *project) mask() func(string) string {
	if loaded.secrets.Empty() {
		return nil
	}
	return loaded.secrets.Redact
}

// secretsOf returns the secrets of the environment and of the secrets
// file (empty: none).
func (options loadOptions) secretsOf(file string) (*secrets.Store, error) {
	store, err := secrets.FromEnvironment(file)
	if err != nil {
		return nil, err
	}
	if options.placeholders {
		store = store.WithPlaceholders()
	}
	return store, nil
}

// defaultLake returns the default storage and checkpoint locations of a
// pipeline folder.
func defaultLake(root string) (storage, checkpoints string) {
	storage = filepath.Join(root, lakeDir)
	return storage, filepath.Join(storage, checkpointsDir)
}

// absURL makes a relative local path absolute; URLs are kept.
func absURL(u string) (string, error) {
	if u == "" || strings.Contains(u, "://") {
		return u, nil
	}
	return filepath.Abs(u)
}

// loadProject finds the pipelines under dir, parses every file and builds
// one pipeline per folder (see sqlproject.Load). A table may read a table
// of another pipeline by its name: it reads that table's change feed, and
// the engine runs the pipelines in dependency order.
//
// It changes the working folder to dir, so that relative paths in the SQL
// are relative to dir.
//
// Syntax errors in every file, and tables defined twice, are reported
// together. Binding errors are reported by Plan and Compile.
func loadProject(dir string, o loadOptions) (*project, error) {
	root, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if fi, err := os.Stat(root); errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("no project folder at %s", dir)
	} else if err != nil {
		return nil, err
	} else if !fi.IsDir() {
		return nil, fmt.Errorf("%s is not a folder", dir)
	}
	storage, checkpoints := o.storage, o.checkpoints
	defStorage, defCkpt := defaultLake(root)
	if storage == "" {
		storage = defStorage
		if checkpoints == "" {
			checkpoints = defCkpt
		}
	}
	if checkpoints == "" {
		checkpoints = joinURL(storage, checkpointsDir)
	}
	if storage, err = absURL(storage); err != nil {
		return nil, err
	}
	if checkpoints, err = absURL(checkpoints); err != nil {
		return nil, err
	}

	dirs, err := sqlDirs(root)
	if err != nil {
		return nil, err
	}
	if len(dirs) == 0 {
		return nil, fmt.Errorf("no .sql files in %s or its folders", dir)
	}
	var errs []error
	byName := map[string]sqlDir{}
	var specs []sqlproject.Spec
	var folders []string
	for _, d := range dirs {
		name := filepath.Base(d.dir)
		if prev, ok := byName[name]; ok {
			errs = append(errs, fmt.Errorf("two pipelines are named %s: %s and %s; rename one folder", name, rel(root, prev.dir), rel(root, d.dir)))
			continue
		}
		byName[name] = d
		specs = append(specs, sqlproject.Spec{Name: name, Files: d.files, Parameters: o.overrides.Parameters})
		folders = append(folders, d.dir)
	}
	if o.overrides.Compute != nil && *o.overrides.Compute != config.DefaultPool {
		errs = append(errs, fmt.Errorf("--compute %s: compute pools are declared in stream.yaml, and %s has none", *o.overrides.Compute, dir))
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	vault, err := o.secretsOf("")
	if err != nil {
		return nil, err
	}
	sp, err := sqlproject.Load(sqlproject.Options{Root: root, Storage: storage, Checkpoints: checkpoints,
		Parallelism: o.parallelism, Configure: o.configure, Secrets: vault}, specs)
	if err != nil {
		return nil, err
	}
	// Relative paths in the SQL (read_files('landing/views/', ...)) are
	// relative to DIR, wherever stream is started from.
	if err := os.Chdir(root); err != nil {
		return nil, err
	}
	out := fromSQLProject(sp, folders)
	out.secrets = vault
	return out, nil
}

// fromSQLProject wraps a loaded project; dirs are the pipelines' folders,
// in order.
func fromSQLProject(sp *sqlproject.Project, dirs []string) *project {
	pr := &project{root: sp.Root, storage: sp.Storage, checkpoints: sp.Checkpoints, locations: sp.Locations,
		opener: sp.Opener(), retention: config.DefaultRetention}
	for i, p := range sp.Pipelines {
		pr.pipelines = append(pr.pipelines, &sqlPipeline{name: p.Name(), dir: dirs[i], files: p.Files, src: p.Shown,
			tables: p.Tables, at: p.At, p: p,
			trigger: config.Trigger{Kind: config.TriggerEvery, Every: config.DefaultEvery}})
	}
	return pr
}

// tableLocation returns where a table is stored: its own location if it
// has one, else <storage>/<name>.
func (pr *project) tableLocation(name string) string {
	if loc := pr.locations[name]; loc != "" {
		return loc
	}
	return joinURL(pr.storage, name)
}

// joinURL joins a storage URL or path with a name.
func joinURL(base, name string) string {
	if strings.Contains(base, "://") {
		return stream.TableLocation(base, name) // keeps a query at the end
	}
	return filepath.Join(base, name)
}

// pipelineOf returns the pipeline that defines a table, or nil.
func (pr *project) pipelineOf(table string) *sqlPipeline {
	for _, sp := range pr.pipelines {
		if slices.Contains(sp.tables, table) {
			return sp
		}
	}
	return nil
}

type sqlDir struct {
	dir   string
	files []string
}

// sqlDirs returns every folder under root (root included) with .sql
// files, in path order.
func sqlDirs(root string) ([]sqlDir, error) {
	var out []sqlDir
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if path != root && (strings.HasPrefix(d.Name(), "_") || strings.HasPrefix(d.Name(), ".")) {
			return filepath.SkipDir
		}
		entries, err := os.ReadDir(path)
		if err != nil {
			return err
		}
		var files []string
		for _, e := range entries {
			if !e.IsDir() && strings.EqualFold(filepath.Ext(e.Name()), ".sql") {
				files = append(files, filepath.Join(path, e.Name()))
			}
		}
		if len(files) > 0 {
			slices.Sort(files)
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

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

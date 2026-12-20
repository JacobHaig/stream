// Package sqlproject loads the SQL pipelines of a project folder, so that
// a program can run them itself with the engine.
//
// One pipeline is one folder of .sql files, as for `stream run`. Pipelines
// in the same project store their tables in one lake and may read each
// other's tables by name; LoadDir does the wiring that this needs.
//
// For a single pipeline, use stream.NewPipeline and its LoadSQLDir. Use
// server.FromConfig, or the `stream serve` command, to run a project as a
// service with triggers.
package sqlproject

import (
	"path/filepath"
	"slices"

	// The internal package of the same name does the work. It is shared
	// with server.FromConfig and the stream command, so that every front
	// end wires cross-pipeline table references the same way.
	project "github.com/uhstray-io/stream/internal/sqlproject"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/config"
)

// LoadDir returns one pipeline per folder of .sql files under dir (dir
// included), each named after its folder. Folders whose names start with
// "_" or "." are skipped, so the lake under dir is not one. A stream.yaml
// in dir, when there is one, says which folders are pipelines and what
// they are called. Its budget, parallelism, schema_evolution and lineage
// settings are kept on the pipelines. Its triggers and freshness bounds are
// for `stream serve` and are ignored here, and so are refresh_policy and
// expectations.on_violation: write those in the SQL, as a table property and
// as an ON VIOLATION clause.
//
// opts apply to every pipeline, as they do in stream.NewPipeline.
//
// Tables are stored at <storage>/<table>, so a table name is unique across
// the project. Without stream.Storage, the storage is the project's own:
// that of its stream.yaml, else dir/_lake. A query may read a table of another
// pipeline by its name: it reads that table's change feed, so each run
// reads only what is new, and the engine runs the pipelines in dependency
// order. Add them to one engine in any order.
//
// Relative paths in the SQL, such as read_files('landing/'), are relative
// to the working folder when the pipelines run, not to dir.
//
// Syntax errors in every file, and tables defined twice, are reported
// together. Binding errors are reported when a pipeline is planned.
func LoadDir(dir string, opts ...stream.PipelineOption) ([]*stream.Pipeline, error) {
	cfg, err := config.Discover(dir)
	if err != nil {
		return nil, err
	}
	// The project needs the storage and the opener itself, to wire the
	// pipelines together: read them off a pipeline that has the options.
	given := stream.NewPipeline(filepath.Base(cfg.Dir), opts...)
	storage := given.Storage()
	if storage == "" {
		storage = cfg.Storage
		opts = append(slices.Clone(opts), stream.Storage(storage))
	}
	specs, err := project.SpecsOf(cfg, nil)
	if err != nil {
		return nil, err
	}
	pr, err := project.Load(project.Options{Root: cfg.Dir, Storage: storage,
		Opener: given.Opener(), PipelineOptions: opts}, specs)
	if err != nil {
		return nil, err
	}
	out := make([]*stream.Pipeline, len(pr.Pipelines))
	for i, p := range pr.Pipelines {
		out[i] = p.P
	}
	return out, nil
}

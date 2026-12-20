// Package sqlproject builds the pipelines of a SQL project: a set of
// pipelines, each a list of .sql files, whose tables may read each other's
// tables by name. It is shared by server.FromConfig and `stream serve`.
//
// The logic is the same as the CLI's folder loader (internal/cli, load.go
// and feed.go), generalised to an explicit list of pipelines; the CLI is to
// switch to this package once its review is done, so that the logic lives
// in one place.
package sqlproject

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/config"
	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/secrets"
	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Options say where tables live and how pipelines are built.
type Options struct {
	// Root is the project folder. File names in errors are relative to it.
	Root string
	// Storage is where tables are stored: <Storage>/<table>.
	Storage string
	// Checkpoints is where checkpoints are kept. The loader does not use
	// it; it is kept on the Project for the callers that run it.
	Checkpoints string
	// Parallelism is the default of Spec.Parallelism.
	Parallelism int
	// Opener, when set, opens every pipeline's storage (tables, files and
	// the feeds of other pipelines' tables), as stream.Opener does; build it
	// with s3.Opener. Nil means the context's opener or the default.
	Opener storage.Opener
	// PipelineOptions are applied to every pipeline, after the options
	// made from the other fields.
	PipelineOptions []stream.PipelineOption
	// Configure, when set, is called on each pipeline before its SQL files
	// are added, so Go code can add tables, functions and sources.
	Configure func(*stream.Pipeline)
	// Secrets resolve the {{secret:name}} references of the SQL, and mask
	// their values in errors and in the definitions the engine stores.
	// Nil: a secret reference is an error.
	Secrets *secrets.Store
}

// Spec is one pipeline to load.
type Spec struct {
	Name        string
	Files       []string // absolute paths, in order
	Parallelism int      // 0: Options.Parallelism, else the engine's default
	Defaults    Defaults
	// Budget is what the pipeline may spend (stream.Budget). The zero
	// budget declares nothing.
	Budget budget.Budget
	// Lineage says whether the pipeline's epochs record which files they
	// read (stream.CaptureLineage). The zero value leaves it to the engine.
	Lineage config.Lineage
	// Parameters are the values of the {{name}} references in the SQL
	// (see Expand). {{pipeline.name}} is always set.
	Parameters map[string]string
	// ParameterTypes are the declared types of the parameters; a
	// parameter with none is a string.
	ParameterTypes map[string]config.ParameterType
	// Compute names the compute pool the pipeline runs in. The loader does
	// not use it; it is kept for the service that schedules the pipeline.
	Compute string
	// Options are applied to this pipeline after every other option, such
	// as stream.Backfill for the definition of a backfill.
	Options []stream.PipelineOption
	// Identity is the identity the pipeline runs as (ADR-0039): its SQL
	// may read only the secrets the identity allows, and its sources may
	// open only the locations the identity allows, besides the project's
	// own tables. Nil, or an open identity, restricts nothing.
	Identity *config.Identity
}

// Defaults are pipeline-wide defaults for the tables that do not set their
// own. The zero value changes nothing.
type Defaults struct {
	// RefreshPolicy is the refresh_policy property of tables that have
	// none.
	RefreshPolicy plan.RefreshPolicy
	// OnViolation is the action ("warn", "drop" or "fail") of the
	// expectations of SQL tables that have no ON VIOLATION clause.
	OnViolation string
	// SchemaEvolution is the schemaEvolutionMode ("addNewColumns",
	// "rescue", "failOnNewColumns" or "none") of file sources that set
	// none (stream.DefaultReadOptions).
	SchemaEvolution string
	// Ingestion applies to each read_files option the source leaves unset.
	Ingestion config.Ingestion
}

// ReadOptions returns the file source defaults shared by loaded SQL and editor drafts.
func (defaults Defaults) ReadOptions() ([]stream.ReadOption, error) {
	var options []stream.ReadOption
	if defaults.SchemaEvolution != "" {
		mode, err := row.ParseEvolution(defaults.SchemaEvolution)
		if err != nil {
			return nil, fmt.Errorf("schema evolution: %w", err)
		}
		options = append(options, stream.Evolve(mode))
	}
	ingestion := defaults.Ingestion
	if ingestion.Mode != "" {
		options = append(options, stream.FileOption("ingestMode", ingestion.Mode))
	}
	if ingestion.SkipMode != "" {
		options = append(options, stream.FileOption("skipMode", ingestion.SkipMode))
	}
	if ingestion.ChunkRetries != nil {
		options = append(options, stream.ChunkRetries(*ingestion.ChunkRetries))
	}
	if ingestion.SchemaPolicy != "" {
		options = append(options, stream.FileOption("schemaPolicy", ingestion.SchemaPolicy))
	}
	if ingestion.MemoryBound != 0 {
		options = append(options, stream.MemoryBound(ingestion.MemoryBound))
	}
	return options, nil
}

// Project is a loaded SQL project.
type Project struct {
	Root        string
	Storage     string
	Checkpoints string
	Pipelines   []*Pipeline
	// Locations maps a table to its own location, when it has one (set
	// with LOCATION); other tables are at <Storage>/<table>.
	Locations map[string]string
	// Watermarks maps a streaming table that declares a watermark to the
	// column of its WATERMARK FOR. A pipeline that reads the table bounds
	// its state with it (ADR-0041).
	Watermarks map[string]string
	opener     storage.Opener
}

// Opener returns the storage opener of the project's pipelines, or nil.
// Callers that read the project's storage themselves (table previews,
// checkpoints) put it in their context with storage.WithOpener.
func (pr *Project) Opener() storage.Opener { return pr.opener }

// Pipeline is one loaded pipeline. It is an engine pipeline: Name and Plan
// are the ones of P, with Defaults applied to the plan, so give the
// Pipeline (not P) to the engine, the scheduler or the server.
type Pipeline struct {
	Files []string // absolute, in order
	Src   []string // the text of each file, with its parameters bound
	// Shown is the text of each file as Src has it, with each secret as
	// <secret:name>: the text to show people.
	Shown []string
	// Parameters are the parameters the files refer to, each once, in
	// the order of their first reference.
	Parameters []string
	// Values holds the value each name in Parameters was bound with, as
	// text. A secret's value is not in it: a parameter that refers to a
	// secret holds the reference.
	Values map[string]string
	// Literals holds what each name in Parameters stands for in the SQL:
	// a literal of its type, such as 'us' or 10.50BD, or an identifier.
	// A secret shows as <secret:name>.
	Literals map[string]string
	// Types holds the type of each name in Parameters.
	Types map[string]config.ParameterType
	// Secrets are the secrets the files use, by name, each once.
	Secrets  []string
	Tables   []string          // tables it defines, in order
	At       map[string]string // SQL table -> "file.sql:line"
	P        *stream.Pipeline
	Defaults Defaults
	name     string
	store    *secrets.Store
}

// FromConfig loads the pipelines of a resolved config (see
// config.Config.Resolve).
func FromConfig(c *config.Config, open storage.Opener, configure func(*stream.Pipeline)) (*Project, error) {
	if c.Dir == "" {
		return nil, errors.New("sqlproject: the config is not resolved: use config.Load or config.Discover")
	}
	specs, err := SpecsOf(c, nil)
	if err != nil {
		return nil, err
	}
	return Load(Options{Root: c.Dir, Storage: c.Storage, Checkpoints: c.Checkpoints, Opener: open, Configure: configure}, specs)
}

// SpecsOf returns one spec per pipeline of a config, with every setting a
// pipeline is loaded with. Every front end builds its specs here: one that
// copied the settings by itself would drop the next one that is added, and
// nothing would say so. The trigger and the freshness bound are not here,
// because the service applies them and not the pipeline.
//
// overrides, when given, maps a pipeline name to the overrides applied on
// top of the file for it (see config.Config.Effective).
func SpecsOf(cfg *config.Config, overrides map[string]config.Overrides) ([]Spec, error) {
	specs := make([]Spec, len(cfg.Pipelines))
	var errs []error
	for i, declared := range cfg.Pipelines {
		spec, err := SpecOf(cfg, declared, overrides[declared.Name])
		if err != nil {
			errs = append(errs, err)
			continue
		}
		specs[i] = spec
	}
	return specs, errors.Join(errs...)
}

// SpecOf returns the spec of one pipeline of a config with the layers of
// overrides applied in order.
func SpecOf(cfg *config.Config, declared *config.Pipeline, layers ...config.Overrides) (Spec, error) {
	effective, err := cfg.Effective(declared, layers...)
	if err != nil {
		return Spec{}, err
	}
	return Spec{Name: effective.Name, Files: effective.Files, Parallelism: effective.Parallelism,
		Budget: effective.Budget, Lineage: effective.Lineage, Parameters: effective.Parameters,
		ParameterTypes: effective.ParameterTypes, Compute: effective.Compute, Identity: cfg.Identity(effective.RunAs),
		Defaults: Defaults{RefreshPolicy: effective.RefreshPolicy, OnViolation: effective.Expectations.OnViolation,
			SchemaEvolution: effective.SchemaEvolution, Ingestion: effective.Ingestion}}, nil
}

// Load parses every file and builds one stream.Pipeline per spec. A table
// may read a table of another pipeline by its name: the name becomes that
// table's change feed (append-only for a streaming table that is not an
// AUTO CDC target, so that STREAM(t) works), and the scheduler runs the
// pipelines in dependency order.
//
// Relative paths in the SQL, such as read_files('landing/'), are relative
// to the working folder when the pipelines run; callers that want them
// relative to Root change to it (as `stream serve` does).
//
// Syntax errors in every file, and tables defined twice, are reported
// together. Binding errors are reported when the pipelines are planned.
func Load(o Options, specs []Spec) (*Project, error) {
	pr := &Project{Root: o.Root, Storage: o.Storage, Checkpoints: o.Checkpoints, Locations: map[string]string{}, Watermarks: map[string]string{}}
	var errs []error
	byName := map[string]bool{}
	owner := map[string]*Pipeline{} // table -> pipeline that defines it
	changing := map[string]bool{}   // tables whose rows can be updated or deleted
	for _, s := range specs {
		sp := &Pipeline{name: s.Name, Files: s.Files, At: map[string]string{}, Defaults: s.Defaults, store: o.Secrets}
		if byName[s.Name] {
			errs = append(errs, fmt.Errorf("two pipelines are named %s", s.Name))
			continue
		}
		byName[s.Name] = true
		bindings := BindingsOf(s, o.Secrets)
		values := bindings.Values
		for _, path := range sp.Files {
			raw, err := os.ReadFile(path)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			for _, name := range References(string(raw)) {
				if !slices.Contains(sp.Parameters, name) {
					sp.Parameters = append(sp.Parameters, name)
				}
			}
			expanded, err := Expand(pr.rel(path), string(raw), bindings)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			src := expanded.SQL
			sp.Src = append(sp.Src, src)
			sp.Shown = append(sp.Shown, expanded.Shown)
			for _, name := range expanded.Secrets {
				if !slices.Contains(sp.Secrets, name) {
					sp.Secrets = append(sp.Secrets, name)
				}
			}
			for name, literal := range expanded.Literals {
				if sp.Values == nil {
					sp.Values, sp.Literals, sp.Types = map[string]string{}, map[string]string{}, map[string]config.ParameterType{}
				}
				sp.Values[name], sp.Literals[name] = values[name], literal
				sp.Types[name] = config.TypeString
				if declared := s.ParameterTypes[name]; declared != "" {
					sp.Types[name] = declared
				}
			}
			f, err := parser.ParseFile(pr.rel(path), src)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			for _, st := range f.Statements {
				if fl, ok := st.(*ast.CreateFlow); ok {
					if cdc, ok := fl.Body.(*ast.AutoCDC); ok && len(cdc.Target) > 0 {
						changing[cdc.Target.Last()] = true
					}
				}
				ct, ok := st.(*ast.CreateTable)
				if !ok || len(ct.Name) == 0 {
					continue
				}
				if ct.Kind != ast.StreamingTable {
					changing[ct.Name.Last()] = true
				}
				name := ct.Name.Last()
				if other, ok := owner[name]; ok && other != sp {
					errs = append(errs, fmt.Errorf("table %s is defined in pipeline %s and in pipeline %s; table names must be unique across pipelines", name, other.name, sp.name))
					continue
				}
				owner[name] = sp
				sp.Tables = append(sp.Tables, name)
				sp.At[name] = fmt.Sprintf("%s:%d", pr.rel(path), ct.Create.Line)
			}
		}
		pr.Pipelines = append(pr.Pipelines, sp)
	}
	if len(errs) > 0 {
		return nil, redactErrors(o.Secrets, errs)
	}

	parallelism := map[string]int{}
	identities := map[string]*config.Identity{}
	budgets := map[string]budget.Budget{}
	capture := map[string]config.Lineage{}
	extra := map[string][]stream.PipelineOption{}
	for _, s := range specs {
		parallelism[s.Name] = s.Parallelism
		identities[s.Name] = s.Identity
		capture[s.Name] = s.Lineage
		extra[s.Name] = s.Options
		if !s.Budget.IsZero() {
			budgets[s.Name] = s.Budget
		}
	}
	reads := map[string][]stream.ReadOption{}
	for _, spec := range specs {
		options, err := spec.Defaults.ReadOptions()
		if err != nil {
			return nil, fmt.Errorf("pipeline %s: %w", spec.Name, err)
		}
		reads[spec.Name] = options
	}
	pr.opener = o.Opener
	opts := func(sp *Pipeline) []stream.PipelineOption {
		out := []stream.PipelineOption{stream.Storage(pr.Storage)}
		if identity := identities[sp.name]; identity != nil && !identity.Open {
			out = append(out, stream.Opener(pr.guard(o.Opener, sp.name, identity)))
		} else if o.Opener != nil {
			out = append(out, stream.Opener(o.Opener))
		}
		if options := reads[sp.name]; len(options) > 0 {
			out = append(out, stream.DefaultReadOptions(options...))
		}
		n := parallelism[sp.name]
		if n == 0 {
			n = o.Parallelism
		}
		if n > 0 {
			out = append(out, stream.Parallelism(n))
		}
		if declared, ok := budgets[sp.name]; ok {
			out = append(out, stream.Budget(declared.Limits...))
		}
		if declared := capture[sp.name]; declared.Set {
			out = append(out, stream.CaptureLineage(declared.Capture))
		}
		out = append(out, o.PipelineOptions...)
		return append(out, extra[sp.name]...)
	}
	// Pass 1: plan each pipeline once, reading the other pipelines' tables
	// at their default locations, to learn every table's own location and
	// kind (and the tables that Go code adds). The plans of this pass are
	// thrown away; errors show up when the pipelines of pass 2 are planned.
	for _, sp := range pr.Pipelines {
		pl, err := pr.build(sp, opts(sp), o.Configure, changing).Plan()
		if err != nil {
			continue
		}
		for _, t := range pl.Tables {
			if other, ok := owner[t.Name]; ok && other != sp {
				continue
			}
			if !slices.Contains(sp.Tables, t.Name) {
				owner[t.Name] = sp
				sp.Tables = append(sp.Tables, t.Name)
			}
			if t.Location != "" {
				pr.Locations[t.Name] = t.Location
			}
			if t.Kind != plan.StreamingTable {
				changing[t.Name] = true
			} else if t.Watermark != nil {
				pr.Watermarks[t.Name] = t.Watermark.Column
			}
		}
	}
	// Pass 2: the pipelines that run, reading each other's tables where
	// they really are.
	for _, sp := range pr.Pipelines {
		sp.P = pr.build(sp, opts(sp), o.Configure, changing)
	}
	return pr, nil
}

// Name returns the pipeline's name.
func (sp *Pipeline) Name() string { return sp.name }

// Opener returns the storage opener the pipeline runs with (P's), or nil.
func (sp *Pipeline) Opener() storage.Opener { return sp.P.Opener() }

// Budget returns the budget P declares. The engine and the service are given
// the Pipeline and not P, so without this a budget of stream.yaml would be
// read, checked and then never enforced.
func (pipeline *Pipeline) Budget() budget.Budget { return pipeline.P.Budget() }

// LineageCapture returns P's own setting. The engine is given the Pipeline
// and not P, so without this it would never see the setting.
func (pipeline *Pipeline) LineageCapture() (capture, declared bool) {
	return pipeline.P.LineageCapture()
}

// Plan returns the logical plan of P with the defaults applied: tables
// with no refresh_policy property get Defaults.RefreshPolicy, and the
// expectations of SQL tables with no ON VIOLATION clause (plan.Warn, as
// SQL cannot say WARN) get Defaults.OnViolation.
func (sp *Pipeline) Plan() (*plan.Pipeline, error) {
	pl, err := sp.P.Plan()
	if err != nil || pl == nil {
		if err != nil && !sp.store.Empty() {
			err = redactErrors(sp.store, []error{err})
		}
		return pl, err
	}
	sp.redactDefinitions(pl)
	d := sp.Defaults
	violation, hasViolation := map[string]plan.Policy{"drop": plan.Drop, "fail": plan.Fail}[d.OnViolation]
	for i, t := range pl.Tables {
		_, fromSQL := sp.At[t.Name]
		setPolicy := d.RefreshPolicy != "" && t.Properties[plan.RefreshPolicyProperty] == ""
		setViolation := hasViolation && fromSQL && slices.ContainsFunc(t.Expectations, func(e plan.Expectation) bool { return e.Policy == plan.Warn })
		if !setPolicy && !setViolation {
			continue
		}
		// Plan's tables may share their maps and slices with the
		// definitions: change copies.
		c := *t
		if setPolicy {
			c.Properties = maps.Clone(t.Properties)
			if c.Properties == nil {
				c.Properties = map[string]string{}
			}
			c.Properties[plan.RefreshPolicyProperty] = string(d.RefreshPolicy)
		}
		if setViolation {
			c.Expectations = slices.Clone(t.Expectations)
			for j := range c.Expectations {
				if c.Expectations[j].Policy == plan.Warn {
					c.Expectations[j].Policy = violation
				}
			}
		}
		pl.Tables[i] = &c
	}
	return pl, nil
}

// build returns the stream.Pipeline of one spec. Tables of the other
// pipelines, read by name, are their change feeds.
func (pr *Project) build(sp *Pipeline, opts []stream.PipelineOption, configure func(*stream.Pipeline), changing map[string]bool) *stream.Pipeline {
	p := stream.NewPipeline(sp.name, opts...)
	for _, other := range pr.Pipelines {
		if other == sp {
			continue
		}
		for _, t := range other.Tables {
			if slices.Contains(sp.Tables, t) {
				continue
			}
			loc := pr.TableLocation(t)
			var topts []table.SourceOption
			if pr.opener != nil {
				topts = append(topts, table.Opener(pr.opener))
			}
			var src plan.Source = table.Rows(stream.FeedName(loc), loc, topts...)
			if !changing[t] {
				if column, marked := pr.Watermarks[t]; marked {
					topts = append(topts, table.DeclaredWatermark(other.name, t, column))
				}
				src = &appendOnlyFeed{RowsSource: table.Rows(stream.FeedName(loc), loc, topts...), table: t, pipeline: other.name,
					location: loc, reader: sp.name, opener: pr.opener}
			}
			// The same feed under the table's plain name and under its
			// name in the catalog, so that a query may say orders,
			// ingest.orders or main.ingest.orders. One source, read once:
			// the compiler keys sources by name.
			feed := p.FromSource(src)
			p.View(t, feed)
			p.View(other.name+"."+t, feed)
			p.View(catalog.DefaultCatalog+"."+other.name+"."+t, feed)
		}
	}
	if configure != nil {
		configure(p)
	}
	for i, f := range sp.Files {
		p.SQLFile(pr.rel(f), sp.Src[i])
	}
	return p
}

// TableLocation returns where a table is stored: its own location if it
// has one, else <storage>/<name>.
func (pr *Project) TableLocation(name string) string {
	if loc := pr.Locations[name]; loc != "" {
		return loc
	}
	if strings.Contains(pr.Storage, "://") {
		return stream.TableLocation(pr.Storage, name)
	}
	return filepath.Join(pr.Storage, name)
}

// PipelineOf returns the pipeline that defines a table, or nil.
func (pr *Project) PipelineOf(table string) *Pipeline {
	for _, sp := range pr.Pipelines {
		if slices.Contains(sp.Tables, table) {
			return sp
		}
	}
	return nil
}

// rel returns path relative to the root when it is below it, with forward
// slashes on every system because users see it; else path unchanged.
func (pr *Project) rel(path string) string {
	if pr.Root == "" {
		return path
	}
	if r, err := filepath.Rel(pr.Root, path); err == nil && !strings.HasPrefix(r, "..") {
		return filepath.ToSlash(r)
	}
	return path
}

// redactDefinitions masks the secrets in the definition text of each
// table, which the engine stores in its checkpoints and the dashboard
// shows (see plan.Pipeline.Mask).
func (sp *Pipeline) redactDefinitions(pl *plan.Pipeline) {
	if sp.store.Empty() || len(sp.Secrets) == 0 {
		return
	}
	pl.Mask = sp.store.Redact
}

// redactErrors joins errs with every secret value masked. An error whose
// text holds no secret is kept as it is.
func redactErrors(store *secrets.Store, errs []error) error {
	if store.Empty() {
		return errors.Join(errs...)
	}
	out := make([]error, len(errs))
	for i, err := range errs {
		out[i] = err
		if masked := store.Redact(err.Error()); masked != err.Error() {
			out[i] = errors.New(masked)
		}
	}
	return errors.Join(out...)
}

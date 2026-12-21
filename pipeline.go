package stream

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/internal/catalog"
	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// Pipeline is a set of tables that read sources and each other. Build one
// with NewPipeline, add tables, then call Plan or Compile. Nothing is read
// until the pipeline runs.
//
// A Pipeline is not safe for concurrent use while it is being built.
type Pipeline struct {
	name        string
	storage     string
	parallelism int
	opener      storage.Opener
	// readDefaults are read_files options for every file source of the
	// pipeline that does not set them itself.
	readDefaults map[string]string
	// budget is what the pipeline may spend (stream.Budget). The zero
	// budget declares nothing.
	budget budget.Budget
	// captureLineage turns file lineage on or off for the pipeline, and
	// lineageSet says that it was given (stream.CaptureLineage).
	captureLineage bool
	lineageSet     bool
	// backfill and backfillSources are set by the Backfill option.
	backfill        *plan.Backfill
	backfillSources map[string]string

	tables []*tableDef
	byName map[string]*tableDef
	flows  []appendFlow
	sql    []*ast.File // SQL files, bound by Plan
	funcs  map[string]*plan.Func
	views  map[string]plan.Node
	errs   []error
	// mu guards at and inputs: Plan sets them, and the engine and the
	// service may plan the same pipeline from several goroutines at once.
	mu     sync.Mutex
	at     map[string]string   // table -> where it is defined, for errors
	inputs map[string][]string // table -> its by-name union inputs, for errors
}

type tableDef struct {
	t   *plan.Table
	err error
}

type appendFlow struct {
	target string
	df     *DataFrame
	at     string // where AppendFlow was called
}

// PipelineOption configures a pipeline.
type PipelineOption func(*Pipeline)

// Storage sets where tables are stored: a table is at url/name. url is a
// storage URL, such as s3://bucket/lake, file:///data or mem://test.
func Storage(url string) PipelineOption { return func(p *Pipeline) { p.storage = url } }

// Parallelism sets how many operators run at once (0: GOMAXPROCS).
func Parallelism(n int) PipelineOption { return func(p *Pipeline) { p.parallelism = n } }

// Opener makes the pipeline open storage (its tables, files and table
// feeds) with o instead of the process default, so that pipelines in one
// process can use different S3 endpoints and credentials. Build o with
// s3.Opener. The engine runs the pipeline with it too.
func Opener(o storage.Opener) PipelineOption { return func(p *Pipeline) { p.opener = o } }

// DefaultReadOptions sets read_files options for every file source of the
// pipeline, in Go (ReadFiles) and in SQL (read_files). An option that a
// source sets itself wins.
//
//	p := stream.NewPipeline("shop", stream.DefaultReadOptions(stream.Evolve(stream.Rescue)))
func DefaultReadOptions(opts ...ReadOption) PipelineOption {
	return func(p *Pipeline) {
		if p.readDefaults == nil {
			p.readDefaults = map[string]string{}
		}
		for _, o := range opts {
			o(p.readDefaults)
		}
	}
}

// Budget declares what the pipeline may spend and what happens when it
// spends more. The engine measures each committed epoch, compares the
// window total with the declaration, and warns, throttles, pauses or fails
// between epochs.
//
//	p := stream.NewPipeline("shop", stream.Budget(
//		budget.CPULimit(10*time.Minute, budget.Pause, budget.In(budget.Day)),
//		budget.StorageLimit(50<<30, budget.Warn),
//	))
//
// Limits on the same dimension replace each other, so a later Budget adds
// to an earlier one rather than throwing it away. A pipeline that declares
// none behaves exactly as it did before budgets existed.
func Budget(limits ...budget.Limit) PipelineOption {
	return func(pipeline *Pipeline) {
		for _, limit := range limits {
			pipeline.budget.Set(limit)
		}
	}
}

// Budget returns the pipeline's declared budget. The engine reads it when
// the pipeline is added.
func (pipeline *Pipeline) Budget() budget.Budget { return pipeline.budget }

// Storage returns where the pipeline stores its tables (the Storage
// option), or "" when none was given.
func (p *Pipeline) Storage() string { return p.storage }

// CaptureLineage turns the recording of file lineage on or off for this
// pipeline: which files each epoch read, beside each table it read them
// for. lineage.Versions and `stream lineage TABLE --version N` read it back.
//
// It wins over the engine's default (engine.CaptureLineage), so false keeps
// one pipeline out of an engine that captures. It covers the epochs that
// run while it is on: a version already written cannot be given its files
// later. Column lineage needs no switch.
func CaptureLineage(capture bool) PipelineOption {
	return func(pipeline *Pipeline) { pipeline.captureLineage, pipeline.lineageSet = capture, true }
}

// LineageCapture returns what CaptureLineage set, and whether it was given.
// The engine reads it when the pipeline is added.
func (pipeline *Pipeline) LineageCapture() (capture, declared bool) {
	return pipeline.captureLineage, pipeline.lineageSet
}

// Backfill makes the pipeline a backfill of the pipeline of the same name
// (ADR-0031): one update that adds the input of other parameter values to
// that pipeline's tables, with its state, and leaves the tables defined
// as they are. sources maps the name of each source of the pipeline's SQL
// that reads the backfill's input to the name it reads it under, which
// must differ from every name the pipeline's own definition uses: the
// engine keeps a source's progress under its name. Every other source
// reads nothing new. key names the backfill and its value.
func Backfill(key string, sources map[string]string) PipelineOption {
	return func(pipeline *Pipeline) {
		pipeline.backfill = &plan.Backfill{Key: key, Reads: slices.Sorted(maps.Values(sources))}
		pipeline.backfillSources = maps.Clone(sources)
	}
}

// Opener returns the pipeline's storage opener, or nil when it uses the
// default (or the one its context carries).
func (p *Pipeline) Opener() storage.Opener { return p.opener }

// NewPipeline returns an empty pipeline.
func NewPipeline(name string, opts ...PipelineOption) *Pipeline {
	p := &Pipeline{name: name, byName: map[string]*tableDef{}, funcs: map[string]*plan.Func{},
		views: map[string]plan.Node{}, at: map[string]string{}}
	p.inputs = map[string][]string{}
	for _, o := range opts {
		o(p)
	}
	return p
}

// Name returns the pipeline name.
func (p *Pipeline) Name() string { return p.name }

// TableLocation returns where a pipeline stores the table name by default:
// the storage URL joined with the name, with any query parameters kept at
// the end. It is the rule the compiler and the engine use.
//
//	stream.TableLocation("s3://lake/shop?region=eu", "users") // "s3://lake/shop/users?region=eu"
func TableLocation(storage, name string) string { return plan.TableLocation(storage, name) }

// TableLocation returns where this pipeline stores the table name: the
// table's Location option if it has one, else TableLocation(storage, name).
func (p *Pipeline) TableLocation(name string) string {
	if d, ok := p.byName[name]; ok && d.t.Location != "" {
		return d.t.Location
	}
	return TableLocation(p.storage, name)
}

// ---------------------------------------------------------------------------
// Sources

// Format is the format of source files.
type Format string

// The file formats.
const (
	JSON Format = "json" // one JSON object per line
	CSV  Format = "csv"  // a header line, then rows
)

// ReadOption configures ReadFiles.
type ReadOption func(map[string]string)

// Evolve sets what happens when the files have fields the schema lacks
// (default AddNewColumns).
func Evolve(mode Evolution) ReadOption {
	return func(o map[string]string) { o["schemaevolutionmode"] = mode.String() }
}

// Glob reads only the files whose name matches the pattern (path.Match).
func Glob(pattern string) ReadOption {
	return func(o map[string]string) { o["pathglobfilter"] = pattern }
}

// MaxFilesPerEpoch limits how many new files one epoch reads (default
// 1000; 0 means no limit). In SQL: maxFilesPerEpoch => 100.
func MaxFilesPerEpoch(n int) ReadOption {
	return func(o map[string]string) { o["maxfilesperepoch"] = strconv.Itoa(n) }
}

// MaxBytesPerEpoch limits the total size of the new files one epoch reads,
// so that a large backlog is processed in several epochs (default 128 MiB;
// 0 means no limit). An epoch always reads at least one file. In SQL:
// maxBytesPerEpoch => '64m' (bytes, or a number with k, m, g or t).
func MaxBytesPerEpoch(n int64) ReadOption {
	return func(o map[string]string) { o["maxbytesperepoch"] = strconv.FormatInt(n, 10) }
}

// SettleFor leaves a file alone until it has not been modified for d, for a
// writer that appends to a file under its final name instead of renaming a
// finished file into place. The default, 0, reads a file as soon as it is
// listed. In SQL: settleFor => '5s'.
func SettleFor(duration time.Duration) ReadOption {
	return func(options map[string]string) { options["settlefor"] = duration.String() }
}

// SchemaHints gives the type of some columns instead of the type their
// values would infer, as Spark's schemaHints do, such as
// "amount DECIMAL(12, 2), id BIGINT". A DECIMAL column is read from the
// digits in the file, so a value of up to 38 digits is exact; through a
// DOUBLE it would keep about 15. In SQL: schemaHints => 'amount DECIMAL(12, 2)'.
func SchemaHints(hints string) ReadOption {
	return func(options map[string]string) { options["schemahints"] = hints }
}

// FileOption sets a read_files option by name, as in SQL: FileOption("sep", ";").
func FileOption(name, value string) ReadOption {
	return func(o map[string]string) { o[strings.ToLower(name)] = value }
}

// ReadFiles reads the files under url as a stream of rows. name keys the
// source's progress and must be stable across runs. The schema is inferred
// from the files and evolves as new fields appear.
//
//	raw := p.ReadFiles("page_view_files", "s3://landing/page_views/", stream.JSON)
func (p *Pipeline) ReadFiles(name, url string, format Format, opts ...ReadOption) *DataFrame {
	o := map[string]string{"format": string(format)}
	for _, f := range opts {
		f(o)
	}
	d := &DataFrame{p: p}
	if name == "" {
		d.err = errors.New("ReadFiles: empty source name")
		return d
	}
	src, err := p.sources().ReadFiles(name, url, o)
	if err != nil {
		d.err = fmt.Errorf("ReadFiles(%q): %w", name, err)
		return d
	}
	d.node = plan.Scan{Source: src}
	return d
}

// ReadTable reads a table. A plain name is a table of this pipeline (which
// may be defined later); a location (a URL or a path) is a table stored
// there by another pipeline, read as its change feed, with the source name
// FeedName(location). Use ReadTableFeed to choose the source name. The
// options apply to a change feed only.
func (p *Pipeline) ReadTable(nameOrLocation string, opts ...FeedOption) *DataFrame {
	d := &DataFrame{p: p}
	if nameOrLocation == "" {
		d.err = errors.New("ReadTable: empty name")
		return d
	}
	if !isLocation(nameOrLocation) {
		if len(opts) > 0 {
			d.err = fmt.Errorf("ReadTable(%q): a table of this pipeline takes no feed options; they are for a table that another pipeline stores at a location", nameOrLocation)
			return d
		}
		d.node = plan.Scan{Table: nameOrLocation}
		return d
	}
	return p.ReadTableFeed(FeedName(nameOrLocation), nameOrLocation, opts...)
}

// ReadTableFeed reads the change feed of the table stored at location
// under the source name name, which keys its progress and must be stable.
func (p *Pipeline) ReadTableFeed(name, location string, opts ...FeedOption) *DataFrame {
	d := &DataFrame{p: p}
	if name == "" || location == "" {
		d.err = errors.New("ReadTableFeed: empty name or location")
		return d
	}
	var config feedConfig
	for _, option := range opts {
		if option == nil {
			d.err = fmt.Errorf("ReadTableFeed(%q): nil option", name)
			return d
		}
		option(&config)
	}
	if config.err != nil {
		d.err = fmt.Errorf("ReadTableFeed(%q): %w", name, config.err)
		return d
	}
	d.node = plan.Scan{Source: pipelineSources{open: p.opener}.tableFeed(name, location, config.options...)}
	return d
}

// FeedOption configures the change feed of a table that another pipeline
// stores (ReadTable with a location, and ReadTableFeed).
type FeedOption func(*feedConfig)

type feedConfig struct {
	options []table.SourceOption
	err     error
}

// WriterWatermark says that the table is a streaming table of pipeline
// pipelineName that declares a watermark on column, as a SQL project
// knows of the tables of its other pipelines (ADR-0041). The pipeline
// that reads the feed then bounds its joins, aggregates, DISTINCT and
// state time to live with the watermark that each version of the table
// records. The value always comes from the table's commits, so a version
// committed without one bounds nothing new. Give the names as the writer
// declares them; they name the watermark in validate and the API.
//
//	clicks := p.ReadTableFeed("clicks", "s3://lake/ingest/clicks",
//		stream.WriterWatermark("ingest", "clicks", "event_time"))
func WriterWatermark(pipelineName, tableName, column string) FeedOption {
	return func(config *feedConfig) {
		if pipelineName == "" || tableName == "" || column == "" {
			config.err = errors.New("WriterWatermark needs the pipeline, the table and the column")
			return
		}
		config.options = append(config.options, table.DeclaredWatermark(pipelineName, tableName, column))
	}
}

// isLocation reports whether s is a location (a URL or a path) rather than
// a table name. Keep it the same as isLocation in package sql/bind.
func isLocation(s string) bool {
	return strings.Contains(s, "://") || strings.HasPrefix(s, "/") || strings.HasPrefix(s, "./") ||
		isOSPath(s)
}

// isOSPath reports whether s is a path in the form of this system that
// the checks above miss. On Windows that is C:\x, C:/x, \\server\share,
// \x and .\x. On Unix it adds nothing: the checks above cover it.
func isOSPath(s string) bool {
	sep := string(filepath.Separator)
	return filepath.IsAbs(s) || strings.HasPrefix(s, sep) || strings.HasPrefix(s, "."+sep)
}

// FromSource reads any plan.Source, such as a custom source written in Go.
func (p *Pipeline) FromSource(src plan.Source) *DataFrame {
	d := &DataFrame{p: p}
	if src == nil {
		d.err = errors.New("FromSource: nil source")
		return d
	}
	d.node = plan.Scan{Source: src}
	return d
}

// ---------------------------------------------------------------------------
// Tables

// TableOption configures a table: Expect, Gate, Comment, Property,
// Location, and for AutoCDC Keys, SequenceBy, DeleteWhen, Except, Columns,
// OnUpdate, IgnoreNullUpdates and SCD2.
type TableOption func(*tableConfig)

type tableConfig struct {
	p            *Pipeline
	expectations []plan.Expectation
	gates        []plan.Gate
	comment      string
	props        map[string]string
	location     string
	cdc          plan.CDC
	cdcSet       []string // names of CDC options used
	scd2         bool
	contract     *plan.Contract
	watermark    *plan.Watermark
	errs         []error
}

func (c *tableConfig) cdcOpt(name string) { c.cdcSet = append(c.cdcSet, name) }

// Policy is what a table does with a row that fails an expectation.
type Policy = plan.Policy

// The expectation policies.
const (
	Warn = plan.Warn // keep the row and count it
	Drop = plan.Drop // drop the row and count it
	// Quarantine keeps the row out of the table and writes it to the
	// table's quarantine table, with the names of the rules it broke. The
	// quarantine table is committed with the epoch, so a reader sees the
	// kept-out rows exactly when it sees the rows that were let through.
	Quarantine = plan.Quarantine
	Fail       = plan.Fail // stop the update
)

// Expect adds a named rule that rows entering the table must meet. cond is
// an Expr or SQL text.
//
//	stream.Expect("has_user", stream.Col("user_id").IsNotNull(), stream.Drop)
//	stream.Expect("has_user", "user_id IS NOT NULL", stream.Drop)
func Expect(name string, cond any, policy Policy) TableOption {
	return func(c *tableConfig) {
		e, err := c.p.condition("Expect("+name+")", cond)
		c.errs = append(c.errs, err)
		c.expectations = append(c.expectations, plan.Expectation{Name: name, Cond: e, Policy: policy})
	}
}

// Gate adds a named rule about the table's resulting contents, checked
// after the epoch is computed and before anything of it is committed.
//
// rule is an Expr or SQL text, and must be one of the gate rules:
//
//	stream.Gate("one_per_order", "unique(order_id)", stream.FailUpdate)
//	stream.Gate("not_empty", "row_count() >= 1", stream.FailUpdate)
//	stream.Gate("sizes", "row_count() BETWEEN 1 AND 1000")
//	stream.Gate("amounts", "range(amount, 0, 10000)",
//	    stream.WarnAt(1), stream.ErrorAt(0.01).Then(stream.QuarantineRows),
//	    stream.CriticalAt(0.1).Then(stream.FailUpdate))
//	stream.Gate("spikes", "outliers_iqr(amount, 3)", stream.WarnAt(1))
//	stream.Gate("shape", "schema_matches(contract)", stream.FailUpdate)
//	stream.Gate("totals", "reconcile(sum(amount), orders_raw, sum(amount), tolerance => 0.001)",
//	    stream.NonBlocking(), stream.ErrorAt(1).Then(stream.PausePipeline))
//
// With no options a failure is a warning, logged. An Action alone, such
// as stream.FailUpdate, is the action of an error at the first failure.
// WarnAt, ErrorAt and CriticalAt grade the failures instead: a threshold
// of 1 or more is a count of failing units (rows, or keys for unique), and
// one between 0 and 1 is a fraction of them. The highest level reached
// decides the action.
func Gate(name string, rule any, options ...GateOption) TableOption {
	return func(config *tableConfig) {
		bound, err := config.p.gateRule("Gate("+name+")", rule)
		config.errs = append(config.errs, err)
		var grading plan.Grading
		for _, option := range options {
			option.grade(&grading)
		}
		config.gates = append(config.gates, plan.Gate{Name: name, Cond: bound, Grading: grading})
	}
}

// GateOption grades a gate: an Action, a level (WarnAt, ErrorAt,
// CriticalAt), NonBlocking or Retries.
type GateOption interface {
	grade(grading *plan.Grading)
}

// Action is what the engine does when a gate reaches a level.
type Action struct{ action plan.GateAction }

// The actions of a gate's levels.
var (
	// LogOnly records the level and does nothing else.
	LogOnly = Action{plan.ActionLog}
	// FailUpdate refuses the epoch: no table version and no commit record
	// are written, and the offsets stay where they were.
	FailUpdate = Action{plan.ActionFailUpdate}
	// QuarantineRows keeps the epoch's rows that break the rule out of the
	// table and writes them to its quarantine table. It is for range() and
	// outliers_iqr() on a streaming table.
	QuarantineRows = Action{plan.ActionQuarantine}
	// PausePipeline commits the epoch and then pauses the pipeline until
	// it is resumed.
	PausePipeline = Action{plan.ActionPausePipeline}
)

func (action Action) grade(grading *plan.Grading) {
	grading.Levels = append(grading.Levels, plan.Level{Severity: plan.SeverityError, Count: 1, Action: action.action})
}

// GateLevel is one graded threshold of a gate. Build one with WarnAt,
// ErrorAt or CriticalAt.
type GateLevel struct{ level plan.Level }

// WarnAt is the warn level of a gate: reached at threshold failing units,
// a count when it is 1 or more and a fraction when it is below 1. Its
// action is to log, unless Then says otherwise.
func WarnAt(threshold float64) GateLevel { return levelAt(plan.SeverityWarn, threshold) }

// ErrorAt is the error level of a gate. See WarnAt.
func ErrorAt(threshold float64) GateLevel { return levelAt(plan.SeverityError, threshold) }

// CriticalAt is the critical level of a gate. See WarnAt.
func CriticalAt(threshold float64) GateLevel { return levelAt(plan.SeverityCritical, threshold) }

func levelAt(severity plan.Severity, threshold float64) GateLevel {
	level := plan.Level{Severity: severity, Action: plan.ActionLog}
	if threshold > 0 && threshold < 1 {
		level.Fraction = threshold
	} else {
		level.Count = int64(threshold)
		if float64(level.Count) != threshold {
			level.Count = 0 // refused when the gate binds
		}
	}
	return GateLevel{level}
}

// Then sets the action of the level.
func (level GateLevel) Then(action Action) GateLevel {
	level.level.Action = action.action
	return level
}

func (level GateLevel) grade(grading *plan.Grading) {
	grading.Levels = append(grading.Levels, level.level)
}

// gateFlag is a GateOption that sets something other than a level.
type gateFlag func(grading *plan.Grading)

func (flag gateFlag) grade(grading *plan.Grading) { flag(grading) }

// NonBlocking makes a gate that never stops an epoch: its levels may only
// log or pause the pipeline, and a reconcile() is measured after the
// epoch has committed.
func NonBlocking() GateOption {
	return gateFlag(func(grading *plan.Grading) { grading.NonBlocking = true })
}

// Retries is how many more times a gate that reads another table tries a
// read that failed before it reports the gate as not measured.
func Retries(count int) GateOption {
	return gateFlag(func(grading *plan.Grading) { grading.Retries = count })
}

// Watermark declares a table's watermark on a TIMESTAMP or DATE column: the
// newest time the table has accepted, less delay. A row before the
// watermark is late, and the table drops it and counts it (or quarantines
// it with pipelines.watermark.late = quarantine). It is SQL's WATERMARK FOR
// column AS column - INTERVAL.
//
// On a streaming table, aggregates, inner joins and DISTINCT downstream
// drop the state that only late rows could change. On an AUTO CDC table
// the column must be the SequenceBy column, and the table lets go of the
// state only events below the watermark could need (ADR-0051, ADR-0056):
// with merge rules (OnUpdate) it folds each key's events below it into one
// row, a plain SCD type 1 table drops the deleted keys below it, and an
// SCD type 2 table keeps only each key's version open at the watermark
// and its events since. Other tables refuse it. For an integer sequence,
// use IntWatermark.
//
//	stream.Watermark("event_time", 10*time.Minute)
func Watermark(column string, delay time.Duration) TableOption {
	return func(c *tableConfig) { c.watermark = &plan.Watermark{Column: column, Delay: delay} }
}

// IntWatermark declares the watermark of an AUTO CDC table on an integer
// SequenceBy column: the largest sequence the table has accepted, less
// lag, in the sequence's own units. An event below it is late, as for
// Watermark, and the table bounds its state in the same way. It is SQL's
// WATERMARK FOR column AS column - lag.
//
//	stream.IntWatermark("version", 1000)
func IntWatermark(column string, lag int64) TableOption {
	return func(c *tableConfig) { c.watermark = &plan.Watermark{Column: column, Lag: lag} }
}

// Comment sets the table's description.
func Comment(text string) TableOption { return func(c *tableConfig) { c.comment = text } }

// Property sets a table property.
func Property(key, value string) TableOption {
	return func(c *tableConfig) {
		if c.props == nil {
			c.props = map[string]string{}
		}
		c.props[key] = value
	}
}

// RefreshPolicy sets what happens when a streaming table's query is
// edited: RefreshRecompute (the default) or RefreshNewDataOnly. It is the
// table property refresh_policy, as in SQL TBLPROPERTIES.
func RefreshPolicy(policy plan.RefreshPolicy) TableOption {
	return Property(plan.RefreshPolicyProperty, string(policy))
}

// The policies RefreshPolicy takes.
const (
	// RefreshRecompute recomputes the table from its inputs and stores
	// only the difference.
	RefreshRecompute = plan.RefreshRecompute
	// RefreshNewDataOnly applies the new query to new data only.
	RefreshNewDataOnly = plan.RefreshNewDataOnly
)

// Freshness declares the table's freshness service level: how far behind
// its sources it may fall before the service warns or calls it a breach,
// and how the engine keeps it current. It writes the freshness.* table
// properties, the same ones SQL TBLPROPERTIES sets, so a bound written in
// Go, in SQL and in stream.yaml says the same thing.
//
//	stream.Freshness(freshness.Declaration{WarnAfter: 2 * time.Minute, ErrorAfter: 5 * time.Minute})
//
// A table with no declaration is never checked and costs nothing.
func Freshness(declaration freshness.Declaration) TableOption {
	return func(cfg *tableConfig) {
		if err := declaration.Validate(); err != nil {
			cfg.errs = append(cfg.errs, err)
			return
		}
		for key, value := range declaration.Properties() {
			Property(key, value)(cfg)
		}
	}
}

// Location stores the table at url instead of under the pipeline's Storage.
func Location(url string) TableOption { return func(c *tableConfig) { c.location = url } }

// Keys are the key columns of an AutoCDC table. Required.
func Keys(cols ...string) TableOption {
	return func(c *tableConfig) { c.cdcOpt("Keys"); c.cdc.Keys = append(c.cdc.Keys, cols...) }
}

// SequenceBy orders the change events of each key (a column name, SQL text
// or an Expr). Required for AutoCDC.
func SequenceBy(col any) TableOption {
	return func(c *tableConfig) {
		c.cdcOpt("SequenceBy")
		e, err := c.p.condition("SequenceBy", col)
		c.errs = append(c.errs, err)
		c.cdc.Sequence = e
	}
}

// DeleteWhen marks the change events that delete their key (an Expr or SQL
// text).
func DeleteWhen(cond any) TableOption {
	return func(c *tableConfig) {
		c.cdcOpt("DeleteWhen")
		e, err := c.p.condition("DeleteWhen", cond)
		c.errs = append(c.errs, err)
		c.cdc.DeleteWhen = e
	}
}

// Except leaves event columns out of an AutoCDC table (COLUMNS * EXCEPT).
// New event columns are still added.
func Except(cols ...string) TableOption {
	return func(c *tableConfig) { c.cdcOpt("Except"); c.cdc.Except = append(c.cdc.Except, cols...) }
}

// Columns stores only these event columns in an AutoCDC table.
func Columns(cols ...string) TableOption {
	return func(c *tableConfig) { c.cdcOpt("Columns"); c.cdc.Columns = append(c.cdc.Columns, cols...) }
}

// OnUpdate gives a stored column of an AutoCDC table a merge rule (SQL ON
// UPDATE SET): the value it takes when an event updates a key that has a
// row. value is an Expr or SQL text that reads the row before the event
// as target.c and the event as source.c:
//
//	stream.OnUpdate("joined", "target.joined")                   // keep
//	stream.OnUpdate("best", "GREATEST(target.best, source.score)")
//	stream.OnUpdate("email", "COALESCE(source.email, target.email)")
//
// The first event of a key's row is stored as it is. The rules run in
// the order of the events' sequence values, so a late event gives the
// same table as one in order. See ADR-0037.
func OnUpdate(column string, value any) TableOption {
	return func(config *tableConfig) {
		config.cdcOpt("OnUpdate")
		rule, err := config.p.condition("OnUpdate("+column+")", value)
		config.errs = append(config.errs, err)
		config.cdc.OnUpdate = append(config.cdc.OnUpdate, plan.MergeRule{Column: column, Value: rule})
	}
}

// IgnoreNullUpdates keeps the value a column has when an update event
// has NULL in it (SQL IGNORE NULL UPDATES): the rule
// COALESCE(source.c, target.c) on each stored column that is not a key and
// has no OnUpdate rule.
func IgnoreNullUpdates() TableOption {
	return func(config *tableConfig) {
		config.cdcOpt("IgnoreNullUpdates")
		config.cdc.IgnoreNullUpdates = true
	}
}

// SCD2 keeps the history of every key in an AutoCDC table (SCD type 2),
// with __START_AT and __END_AT columns. The default is SCD type 1: the
// latest row per key.
func SCD2() TableOption { return func(c *tableConfig) { c.cdcOpt("SCD2"); c.scd2 = true } }

// StreamingTable defines a table that processes each input row once, in
// order of arrival. It returns the table, for other tables to read.
func (p *Pipeline) StreamingTable(name string, df *DataFrame, opts ...TableOption) *DataFrame {
	return p.define(name, plan.StreamingTable, df, opts)
}

// MaterializedView defines a table that always equals the result of its
// query; it is kept up to date incrementally.
func (p *Pipeline) MaterializedView(name string, df *DataFrame, opts ...TableOption) *DataFrame {
	return p.define(name, plan.MaterializedView, df, opts)
}

// AutoCDC defines a table kept up to date from a stream of change events:
// the latest row per key (or its history, with SCD2).
//
//	users := p.AutoCDC("users", events,
//		stream.Keys("id"), stream.SequenceBy("seq"),
//		stream.DeleteWhen(stream.Col("op").Eq("delete")), stream.Except("op", "seq"))
func (p *Pipeline) AutoCDC(name string, events *DataFrame, opts ...TableOption) *DataFrame {
	return p.define(name, plan.AutoCDC, events, opts)
}

func (p *Pipeline) define(name string, kind plan.TableKind, df *DataFrame, opts []TableOption) *DataFrame {
	out := &DataFrame{p: p, node: plan.Scan{Table: name}}
	t := &plan.Table{Name: name, Kind: kind}
	var errs []error
	if name == "" {
		errs = append(errs, errors.New("empty table name"))
	}
	if df == nil {
		errs = append(errs, errors.New("nil DataFrame"))
	} else {
		t.Query = df.node
		errs = append(errs, df.err)
		if df.p != p {
			errs = append(errs, errors.New("the query reads a different pipeline"))
		}
	}
	c := &tableConfig{p: p}
	for _, o := range opts {
		o(c)
	}
	errs = append(errs, c.errs...)
	t.Expectations, t.Gates = c.expectations, c.gates
	t.Comment, t.Properties, t.Location = c.comment, c.props, c.location
	t.Contract = c.contract
	t.Watermark = c.watermark
	if kind == plan.AutoCDC {
		cdc := c.cdc
		t.CDC = &cdc
		if c.scd2 {
			t.Kind = plan.AutoCDCHistory
		}
		if len(cdc.Keys) == 0 {
			errs = append(errs, errors.New("AutoCDC needs Keys(...)"))
		}
		if cdc.Sequence == nil {
			errs = append(errs, errors.New("AutoCDC needs SequenceBy(...)"))
		}
		if len(cdc.Except) > 0 && len(cdc.Columns) > 0 {
			errs = append(errs, errors.New("use Except or Columns, not both"))
		}
	} else if len(c.cdcSet) > 0 {
		errs = append(errs, fmt.Errorf("%s is an AutoCDC option; this is a %s", strings.Join(c.cdcSet, ", "), kindName(kind)))
	}
	def := &tableDef{t: t}
	if _, file, line, ok := runtime.Caller(2); ok {
		p.mu.Lock()
		if p.at[name] == "" {
			p.at[name] = filepath.Base(file) + ":" + strconv.Itoa(line)
		}
		p.mu.Unlock()
	}
	if err := errors.Join(errs...); err != nil {
		def.err = fmt.Errorf("table %s: %w", name, err)
	}
	if _, dup := p.byName[name]; dup && name != "" {
		def.err = errors.Join(def.err, fmt.Errorf("table %s is defined twice", name))
	} else {
		p.byName[name] = def
	}
	p.tables = append(p.tables, def)
	return out
}

func kindName(k plan.TableKind) string {
	switch k {
	case plan.MaterializedView:
		return "materialized view"
	case plan.StreamingTable:
		return "streaming table"
	}
	return "AutoCDC table"
}

// AppendFlow adds df as another input of the streaming table target: its
// rows are appended to the table (CREATE FLOW ... AS INSERT INTO in SQL).
func (p *Pipeline) AppendFlow(target string, df *DataFrame) {
	f := appendFlow{target: target, df: df}
	if _, file, line, ok := runtime.Caller(1); ok {
		f.at = filepath.Base(file) + ":" + strconv.Itoa(line)
	}
	p.flows = append(p.flows, f)
}

// View names a query so that SQL (p.SQL, SQL files) can read it like a
// table. It is not stored; it is inlined where it is read. It returns the
// query, aliased as name.
func (p *Pipeline) View(name string, df *DataFrame) *DataFrame {
	p.views[name] = df.node
	if df.err != nil {
		p.errs = append(p.errs, fmt.Errorf("view %s: %w", name, df.err))
	}
	return df.Alias(name)
}

// Register makes Go functions callable by name from SQL text (p.SQL,
// Where("is_vip(country, views)"), SQL files).
func (p *Pipeline) Register(fns ...*UDF) {
	for _, f := range fns {
		if f.err != nil {
			p.errs = append(p.errs, f.err)
			continue
		}
		p.funcs[f.fn.Name] = f.fn
	}
}

// ---------------------------------------------------------------------------
// SQL

// SQL returns the query written in SQL, reading this pipeline's tables and
// views by name:
//
//	vips := p.SQL("vips", "SELECT country, views FROM per_country WHERE views > 100")
//
// name is used in error messages and names read_files sources (name_files).
func (p *Pipeline) SQL(name, query string) *DataFrame {
	n, err := bind.Query(p.bindConfig(), name, query)
	return &DataFrame{p: p, node: n, err: err}
}

// SQLFile adds the statements of a SQL file (CREATE STREAMING TABLE,
// CREATE MATERIALIZED VIEW, CREATE FLOW) to the pipeline. name is used in
// error messages. The statements are bound when the pipeline is built, so
// they may read tables defined in Go, before or after this call.
func (p *Pipeline) SQLFile(name, src string) {
	f, err := parser.ParseFile(name, src)
	if err != nil {
		p.errs = append(p.errs, err)
		return
	}
	p.sql = append(p.sql, f)
}

// LoadSQLDir adds every .sql file directly in dir, in name order. The
// pipeline's own options and Go tables apply as they do to any other. To
// load a project of several pipelines, use sqlproject.LoadDir.
func (p *Pipeline) LoadSQLDir(dir string) error {
	paths, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return fmt.Errorf("stream: no .sql files in %s", dir)
	}
	files, err := bind.ParseFiles(paths...)
	if err != nil {
		return err
	}
	p.sql = append(p.sql, files...)
	return nil
}

func (p *Pipeline) bindConfig() *bind.Config {
	// The pipeline is one schema of the lake's catalog, so its SQL may
	// name its own tables in full: main.<pipeline>.<table>.
	return &bind.Config{Sources: p.sources(), Funcs: p.funcs, Views: p.views,
		Catalog: catalog.DefaultCatalog, Schema: p.name, SourceNames: p.backfillSources}
}

// condition converts a condition argument: an Expr, or SQL text.
// gateRule reads the rule of a table-level gate: SQL text bound in gate
// mode, or an Expr built in Go.
func (pipeline *Pipeline) gateRule(what string, rule any) (plan.Expr, error) {
	if text, ok := rule.(string); ok {
		bound, err := bind.GateRule(pipeline.bindConfig(), what, text)
		if err != nil {
			return nil, err
		}
		return bound, nil
	}
	return pipeline.condition(what, rule)
}

func (p *Pipeline) condition(what string, v any) (plan.Expr, error) {
	switch v := v.(type) {
	case string:
		e, err := bind.Expr(p.bindConfig(), what, v)
		if err != nil {
			return nil, err
		}
		return e, nil
	case Expr:
		e, err := v.Plan()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", what, err)
		}
		return e, nil
	case nil:
		return nil, fmt.Errorf("%s: nil condition", what)
	}
	return nil, fmt.Errorf("%s: %T is not a condition; use an Expr or SQL text", what, v)
}

// ---------------------------------------------------------------------------
// Building

// Plan returns the pipeline's logical plan. It reports every mistake made
// while the pipeline was built: bad arguments, bad SQL, duplicate tables.
// Column names are checked by Compile, which reads the source schemas.
func (p *Pipeline) Plan() (*plan.Pipeline, error) {
	errs := append([]error{}, p.errs...)
	out := &plan.Pipeline{Name: p.name, Storage: p.storage, Parallelism: p.parallelism, Backfill: p.backfill}
	for _, d := range p.tables {
		errs = append(errs, d.err)
		t := *d.t
		out.Tables = append(out.Tables, &t)
	}
	// Plan may run on several goroutines at once, so it collects where SQL
	// tables are defined and the union inputs here, and publishes them
	// under p.mu at the end. inputs is built anew each time, so planning
	// again does not add an AppendFlow twice.
	at := map[string]string{}
	inputs := map[string][]string{}
	defer func() {
		p.mu.Lock()
		maps.Copy(p.at, at)
		p.inputs = inputs
		p.mu.Unlock()
	}()
	if len(p.sql) > 0 {
		cfg := p.bindConfig()
		cfg.Defined = func(table, where string) { at[table] = where }
		cfg.Inputs = func(table string, in []string) { inputs[table] = in }
		for _, d := range p.tables {
			cfg.Tables = append(cfg.Tables, d.t.Name)
		}
		tables, err := bind.Files(cfg, p.sql...)
		errs = append(errs, err)
		for _, t := range tables {
			if _, dup := p.byName[t.Name]; dup {
				errs = append(errs, fmt.Errorf("table %s is defined both in Go and in SQL", t.Name))
				continue
			}
			out.Tables = append(out.Tables, t)
		}
	}
	for _, f := range p.flows {
		var target *plan.Table
		for _, t := range out.Tables {
			if t.Name == f.target {
				target = t
			}
		}
		switch {
		case target == nil:
			errs = append(errs, fmt.Errorf("AppendFlow: unknown table %s", f.target))
		case target.Kind != plan.StreamingTable:
			errs = append(errs, fmt.Errorf("AppendFlow: %s is not a streaming table", f.target))
		case f.df.err != nil:
			errs = append(errs, fmt.Errorf("AppendFlow(%s): %w", f.target, f.df.err))
		default:
			if inputs[f.target] == nil {
				inputs[f.target] = []string{"the table's query"}
			}
			inputs[f.target] = append(inputs[f.target], "AppendFlow at "+f.at)
			target.Query = appendByName(target.Query, f.df.node)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("pipeline %s: %w", p.name, err)
	}
	return out, nil
}

// Compile builds the pipeline: it checks every column name and type
// against the source schemas (reading them, but no data) and returns a
// runnable program. Every problem is reported, with the table it is in.
func (p *Pipeline) Compile(ctx context.Context) (*plan.Program, error) {
	pl, err := p.Plan()
	if err != nil {
		return nil, err
	}
	if p.opener != nil {
		ctx = storage.WithOpener(ctx, p.opener)
	}
	prog, err := plan.Compile(ctx, pl)
	if err != nil {
		return nil, fmt.Errorf("pipeline %s: %w", p.name, p.locate(err))
	}
	return prog, nil
}

// appendByName adds flow as another input of a table's query, matching
// columns by name (INSERT INTO ... BY NAME). A query that is already a
// by-name union, possibly under the casts of a declared schema, gains an
// input; any other query becomes the first input of a new one.
func appendByName(q, flow plan.Node) plan.Node {
	if p, ok := q.(plan.Project); ok {
		if u, ok := p.Input.(plan.Union); ok && u.ByName {
			p.Input = appendByName(u, flow)
			return p
		}
	}
	if u, ok := q.(plan.Union); ok && u.ByName {
		u.Inputs = append(append([]plan.Node{}, u.Inputs...), flow)
		return u
	}
	return plan.Union{Inputs: []plan.Node{q, flow}, ByName: true}
}

// locate adds where a table is defined to each compile error about it.
func (p *Pipeline) locate(err error) error {
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		errs := j.Unwrap()
		out := make([]error, len(errs))
		for i, e := range errs {
			out[i] = p.locate(e)
		}
		return errors.Join(out...)
	}
	var be *plan.BindError
	if !errors.As(err, &be) {
		return err
	}
	p.mu.Lock()
	in := p.inputs[be.Table]
	le := &locatedError{err: err, at: p.at[be.Table]}
	p.mu.Unlock()
	if m := unionInput.FindStringSubmatch(be.Msg); m != nil {
		if i, _ := strconv.Atoi(m[1]); i >= 1 && i <= len(in) {
			le.input = "input " + m[1] + " is " + in[i-1]
		}
	}
	if le.at == "" && le.input == "" {
		return err
	}
	return le
}

// unionInput finds the 1-based input number in a by-name union error.
var unionInput = regexp.MustCompile(`BY NAME: input (\d+) `)

// locatedError is a compile error with where its table is defined and, for
// a by-name union, which flow the failing input is.
type locatedError struct {
	err   error
	at    string
	input string
}

func (e *locatedError) Error() string {
	var notes []string
	if e.input != "" {
		notes = append(notes, e.input)
	}
	if e.at != "" {
		notes = append(notes, "table defined at "+e.at)
	}
	return e.err.Error() + " (" + strings.Join(notes, "; ") + ")"
}
func (e *locatedError) Unwrap() error { return e.err }

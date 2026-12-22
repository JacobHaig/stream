package plan

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sort"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/deltacopy"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/row"
)

// Program is a compiled pipeline. NewGraph returns a runnable graph with
// fresh operator state; the table descriptions do not change.
type Program struct {
	name    string
	storage string
	tables  []*TableInfo
	build   func() *dataflow.Graph
}

// TableInfo describes one compiled table.
type TableInfo struct {
	Name     string
	Kind     TableKind
	Location string
	// Schema is the table's schema when the pipeline was compiled. A table
	// whose query has a live star grows at run time; each delta carries its
	// current schema.
	Schema *row.Schema
	// Fingerprint is a hex digest of the table's normalized definition and
	// the fingerprints of the tables and sources it reads.
	Fingerprint string
	// Definition is the normalized text the fingerprint is computed from.
	Definition string
	// Explain is the compiled operator tree, with expression text.
	Explain *Explain
	// Inputs are the names of the pipeline tables and sources it reads.
	Inputs []string
	// Properties are the table's properties (a copy).
	Properties map[string]string
	// Contract is the table's data contract, or nil.
	Contract *Contract
	// State lists the operators that keep state, as StateOf does, with
	// what bounds each one.
	State []State
	// Lineage is where every output column comes from, derived from the
	// bound plan. It needs no data, so it is here before the table has
	// ever run. See the lineage package.
	Lineage *lineage.Table
	// Watermarks are the watermarks that reach the table, from its own
	// pipeline or another: the clock of its time to live, and what its
	// State may be bounded by.
	Watermarks []WatermarkSource
	// Shape splits the definition into the part that decides which rows
	// the table has and the parts that only add columns or checks, so a
	// plan can tell a change that keeps every stored row from one that
	// does not.
	Shape *Shape
	// Gates are the table's compiled gates, the same ones its node runs.
	Gates []dataflow.Gate[row.Row]
}

// Explain is one operator of a compiled table, as the dashboard shows it.
type Explain struct {
	Op     string // operator: scan, filter, project, aggregate, join, union, distinct, table
	Detail string // expression text, such as the filter condition
	Schema string // output columns, such as "a int, b string"
	// Columns are the same columns as Schema, typed. A front end that
	// offers the columns reaching an operator reads these instead of
	// parsing Schema. It is nil only when the operator has no schema.
	Columns  *row.Schema
	NodeID   int        // dataflow node that runs it (-1 when fused into its parent)
	Children []*Explain // inputs

	// checks are the conditions this operator applies to each row; see
	// Checks. They are not part of the JSON an API serves: they are
	// closures, for a preview that runs them.
	checks []Check
}

// Name returns the pipeline name.
func (p *Program) Name() string { return p.name }

// Storage returns the pipeline's default table location, the lake the
// catalog lives in.
func (program *Program) Storage() string { return program.storage }

// Tables returns the tables in topological order.
func (p *Program) Tables() []*TableInfo { return p.tables }

// Table returns the named table, or nil.
func (p *Program) Table(name string) *TableInfo {
	for _, t := range p.tables {
		if t.Name == name {
			return t
		}
	}
	return nil
}

// NewGraph returns a new runnable graph with fresh operator state. Graphs
// of programs compiled from the same pipeline definition have the same
// nodes, IDs and labels, whatever the source schemas, so a snapshot of one
// restores into another (Graph.Snapshot, Graph.Restore). Each source node
// has the plan.Source as its Origin. A table whose contract drops or
// quarantines rows does so in the graph.
func (p *Program) NewGraph() *dataflow.Graph {
	graph := p.build()
	p.admitRows(graph)
	return graph
}

// Compile binds, optimizes and compiles a pipeline. It calls Schema on every
// source once. All problems are reported together (errors.Join); binding
// problems are *BindError values. A table that reads a table with errors is
// not compiled and adds no error of its own.
func Compile(ctx context.Context, p *Pipeline, opts ...CompileOption) (*Program, error) {
	if p == nil {
		return nil, errors.New("plan: nil pipeline")
	}
	c := &compiler{ctx: ctx, p: p, sources: map[string]*sourceInfo{}, tables: map[string]*tableState{},
		schemaOf: func(ctx context.Context, s Source) (*row.Schema, error) { return s.Schema(ctx) }}
	for _, o := range opts {
		o(c)
	}
	order, err := c.order()
	if err != nil {
		return nil, err
	}
	var errs []error
	if p.Parallelism < 0 {
		errs = append(errs, fmt.Errorf("plan: pipeline %s: parallelism %d is negative", p.Name, p.Parallelism))
	}
	for _, t := range order {
		ts := c.tables[t.Name]
		if err := c.table(ts); err != nil {
			ts.failed = true
			if !errors.Is(err, errUpstream) {
				var be *BindError
				if errors.As(err, &be) && be.Table == "" {
					be.Table = t.Name
				} else if be == nil {
					err = fmt.Errorf("plan: table %s: %w", t.Name, err)
				}
				errs = append(errs, err)
			}
		}
	}
	// Contracts are checked once every table has compiled, because an edge
	// check needs both ends. A table that failed to compile is skipped: its
	// own error is the one worth reading.
	if len(errs) == 0 {
		errs = append(errs, c.checkContracts()...)
	}
	if len(errs) > 0 {
		markMixed(errs)
		maskErrors(errs, p.Mask)
		return nil, errors.Join(errs...)
	}
	prog := &Program{name: p.Name, storage: p.Storage}
	var built []*tableState
	for _, t := range order {
		ts := c.tables[t.Name]
		prog.tables = append(prog.tables, ts.info)
		built = append(built, ts)
	}
	name, par := p.Name, p.Parallelism
	if par == 0 {
		par = runtime.GOMAXPROCS(0)
	}
	build := func(record bool) *dataflow.Graph {
		g := &gctx{g: dataflow.NewGraph(name, par), sources: map[string]dataflow.NodeID{},
			tables: map[string]dataflow.NodeID{}, record: record}
		for _, ts := range built {
			g.tables[ts.def.Name] = ts.root.build(g)
		}
		return g.g
	}
	build(true)
	prog.build = func() *dataflow.Graph { return build(false) }
	return prog, nil
}

// CompileOption changes how Compile works.
type CompileOption func(*compiler)

// SourceSchema makes Compile get the schema of each source from f instead
// of calling Source.Schema. An engine that restarts from a checkpoint uses
// it to bind against the schema at the committed offset. f is called once
// per source name.
func SourceSchema(f func(ctx context.Context, src Source) (*row.Schema, error)) CompileOption {
	return func(c *compiler) {
		if f != nil {
			c.schemaOf = f
		}
	}
}

// TableSchema gives Compile the stored schema of each table (nil when the
// table has none yet). Compile uses it where the output column order is
// decided at run time, so that a recompiled pipeline keeps the positions
// of the stored rows: a table whose query is a UNION ALL BY NAME without a
// column list starts with the stored columns, in stored order, then adds
// the columns the stored schema lacks (first input first, then each
// input's column order, the rule the running union also follows).
func TableSchema(f func(table string) *row.Schema) CompileOption {
	return func(c *compiler) { c.storedOf = f }
}

// markMixed makes waiting errors stop matching ErrNoColumnsYet when the
// compile has other errors too.
func markMixed(errs []error) {
	for _, err := range errs {
		if be := (*BindError)(nil); !errors.As(err, &be) || !be.InputEmpty {
			for _, e := range errs {
				if errors.As(e, &be) && be.InputEmpty {
					be.mixed = true
				}
			}
			return
		}
	}
}

// maskErrors applies the pipeline's Mask to the text of each error, so an
// error that quotes a literal does not show a secret's value. A BindError
// keeps its type, with its message masked.
func maskErrors(errs []error, mask func(string) string) {
	if mask == nil {
		return
	}
	for index, err := range errs {
		if bindError := (*BindError)(nil); errors.As(err, &bindError) {
			bindError.Msg = mask(bindError.Msg)
		}
		if text := err.Error(); mask(text) != text {
			errs[index] = maskedError{text: mask(text), err: err}
		}
	}
}

// maskedError is an error whose text is masked. Unwrap still reaches the
// error below, for errors.Is and errors.As, whose own text may not be
// masked.
type maskedError struct {
	text string
	err  error
}

func (masked maskedError) Error() string { return masked.text }
func (masked maskedError) Unwrap() error { return masked.err }

// errUpstream marks a table that reads a table with errors.
var errUpstream = errors.New("plan: an input table has errors")

type compiler struct {
	ctx     context.Context
	p       *Pipeline
	sources map[string]*sourceInfo
	tables  map[string]*tableState
	cur     *tableState // table being compiled
	// storedOf returns the stored schema of a table, or nil.
	storedOf func(table string) *row.Schema
	// schemaOf returns the schema a source is bound against.
	schemaOf func(ctx context.Context, src Source) (*row.Schema, error)
}

type sourceInfo struct {
	src    Source
	schema *row.Schema
	err    error
	// mark is the watermark the source carries from a table of another
	// pipeline, nil when it carries none.
	mark *sourceMark
}

type tableState struct {
	def    *Table
	failed bool
	root   *op // table node
	out    rel // the table as a scan sees it
	info   *TableInfo
	reads  []string // inputs, in order of first use
	// clock is the event time of the table: the watermarks of the table
	// and of the tables it reads. ttl is the time to live of its state.
	clock *timeFloor
	ttl   *stateTTL
}

// order validates table names and returns the tables in topological order
// (each after the tables it reads), keeping definition order otherwise.
func (c *compiler) order() ([]*Table, error) {
	var errs []error
	for i, t := range c.p.Tables {
		if t == nil {
			errs = append(errs, fmt.Errorf("plan: table %d is nil", i+1))
			continue
		}
		if err := checkName(t.Name); err != nil {
			errs = append(errs, fmt.Errorf("plan: table %q: %v", t.Name, err))
			continue
		}
		if c.tables[t.Name] != nil {
			errs = append(errs, fmt.Errorf("plan: table %s is defined twice", t.Name))
			continue
		}
		c.tables[t.Name] = &tableState{def: t}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	const (
		unvisited = iota
		visiting
		done
	)
	state := map[string]int{}
	var order []*Table
	var path []string
	var visit func(t *Table) error
	visit = func(t *Table) error {
		switch state[t.Name] {
		case done:
			return nil
		case visiting:
			i := slices.Index(path, t.Name)
			return fmt.Errorf("plan: tables read each other in a cycle: %s", strings.Join(append(path[i:], t.Name), " -> "))
		}
		state[t.Name] = visiting
		path = append(path, t.Name)
		for _, name := range tableRefs(t.Query) {
			if u := c.tables[name]; u != nil {
				if err := visit(u.def); err != nil {
					return err
				}
			}
		}
		path = path[:len(path)-1]
		state[t.Name] = done
		order = append(order, t)
		return nil
	}
	for _, t := range c.p.Tables {
		if err := visit(t); err != nil {
			return nil, err
		}
	}
	return order, nil
}

// tableRefs returns the pipeline tables a query scans.
func tableRefs(n Node) []string {
	var out []string
	walkNodes(n, func(n Node) {
		if s, ok := n.(Scan); ok && s.Source == nil && s.Table != "" {
			out = append(out, s.Table)
		}
	})
	return out
}

// walkNodes calls f for n and every node below it, with pointers
// dereferenced.
func walkNodes(n Node, f func(Node)) {
	n = deref(n)
	if n == nil {
		return
	}
	f(n)
	switch n := n.(type) {
	case Filter:
		walkNodes(n.Input, f)
	case Project:
		walkNodes(n.Input, f)
	case Aggregate:
		walkNodes(n.Input, f)
	case Join:
		walkNodes(n.Left, f)
		walkNodes(n.Right, f)
	case Union:
		for _, in := range n.Inputs {
			walkNodes(in, f)
		}
	case Distinct:
		walkNodes(n.Input, f)
	case OffsetWindow:
		walkNodes(n.Input, f)
	case Scalar:
		walkNodes(n.Input, f)
	case RowNumber:
		walkNodes(n.Input, f)
	}
}

// deref turns a pointer node into its value.
func deref(n Node) Node {
	switch n := n.(type) {
	case *Scan:
		return *n
	case *Filter:
		return *n
	case *Project:
		return *n
	case *Aggregate:
		return *n
	case *Join:
		return *n
	case *Union:
		return *n
	case *Distinct:
		return *n
	case *OffsetWindow:
		return *n
	case *Scalar:
		return *n
	case *RowNumber:
		return *n
	}
	return n
}

// checkName validates a table name: it becomes part of a storage path.
func checkName(name string) error {
	switch {
	case name == "":
		return errors.New("empty name")
	case name == "." || name == "..":
		return fmt.Errorf("invalid name %q", name)
	case strings.ContainsAny(name, "/\\?#%*:\"<>| \t\r\n"):
		return fmt.Errorf("invalid name %q: use letters, digits, '-', '_' and '.'", name)
	}
	return nil
}

// TableLocation returns where a pipeline with Storage storageURL stores the
// table name, when the table sets no Location: the URL path joined with the
// name, with any query parameters kept at the end.
// TableLocation("s3://b/lake?region=x", "orders") is
// "s3://b/lake/orders?region=x". It returns "" when storageURL is "".
//
// A storage URL without a scheme is a local path (storage.OpenDefault reads
// it that way). Its separators become '/', so that the result never mixes
// the two forms on Windows: TableLocation(`C:\lake`, "orders") is
// "C:/lake/orders", not `C:\lake/orders`. Both name the same directory, and
// '/' is the form the rest of the system uses, including
// table.NormalizeLocation.
func TableLocation(storageURL, name string) string { return dataflow.TableLocation(storageURL, name) }

// compile binds and compiles a query node.
func (c *compiler) compile(n Node) (*op, error) {
	switch n := deref(n).(type) {
	case nil:
		return nil, bindErr("missing query")
	case Scan:
		return c.scan(n)
	case Filter:
		if j, ok := deref(n.Input).(Join); ok {
			return c.joinOp(j, conjuncts(n.Cond))
		}
		if projection, ok := deref(n.Input).(Project); ok && mergeStages {
			input, err := c.compile(projection.Input)
			if err != nil {
				return nil, err
			}
			return filterOverProject(n.Cond, projection, input)
		}
		in, err := c.compile(n.Input)
		if err != nil {
			return nil, err
		}
		return filterOp(in, n.Cond)
	case Project:
		in, err := c.compile(n.Input)
		if err != nil {
			return nil, err
		}
		return projectOp(n, in)
	case Aggregate:
		in, err := c.compile(n.Input)
		if err != nil {
			return nil, err
		}
		return aggregateOp(n, in)
	case Join:
		return c.joinOp(n, nil)
	case Union:
		ins := make([]*op, len(n.Inputs))
		for i, x := range n.Inputs {
			in, err := c.compile(x)
			if err != nil {
				return nil, err
			}
			ins[i] = in
		}
		if n.ByName {
			return unionByNameOp(ins, n.Columns, nil)
		}
		if len(n.Columns) > 0 {
			return nil, bindErr("UNION ALL: Columns needs ByName")
		}
		return unionOp(ins)
	case Distinct:
		in, err := c.compile(n.Input)
		if err != nil {
			return nil, err
		}
		return distinctOp(in, c.cur.ttl), nil
	case OffsetWindow:
		input, err := c.compile(n.Input)
		if err != nil {
			return nil, err
		}
		return offsetOp(n, input, c.cur.ttl)
	case Scalar:
		input, err := c.compile(n.Input)
		if err != nil {
			return nil, err
		}
		return scalarOp(n, input)
	case RowNumber:
		input, err := c.compile(n.Input)
		if err != nil {
			return nil, err
		}
		return rowNumberOp(n, input, c.cur.ttl)
	default:
		return nil, bindErr("unsupported plan node %T", n)
	}
}

func (c *compiler) read(name string) {
	if !slices.Contains(c.cur.reads, name) {
		c.cur.reads = append(c.cur.reads, name)
	}
}

// scan compiles a Scan of a source or a pipeline table.
func (c *compiler) scan(s Scan) (*op, error) {
	switch {
	case s.Source != nil && s.Table != "":
		return nil, bindErr("scan of %s: set Table or Source, not both", s.Table)
	case s.Source != nil:
		name := s.Source.Name()
		si, err := c.source(s.Source)
		if err != nil {
			return nil, err
		}
		c.read(name)
		alias := cmp(s.Alias, name)
		o := &op{rel: relOf(si.schema, alias), schema: si.schema, reads: refTo(lineage.SourceRef(name))}
		o.rel.live = true
		o.rel.inputs = []string{name}
		if si.schema.Len() == 0 {
			o.rel.empty = []string{name}
		}
		if a, ok := si.src.(AppendOnlySource); ok && !a.AppendOnly() {
			o.rel.retracts = "source " + name + " can contain retractions"
		}
		detail := "source " + quoteIdent(name)
		if s.Alias != "" {
			detail += " AS " + quoteIdent(s.Alias)
		}
		if mark := si.mark; mark != nil {
			o.rel.cols[mark.position].floor = &timeFloor{parts: []floorPart{mark.part}}
			detail += " WATERMARK FOR " + quoteIdent(mark.declared.Column) + " FROM PIPELINE " + quoteIdent(mark.declared.Pipeline)
		}
		o.explain = newExplain("scan", detail, si.schema)
		src := si.src
		o.add = func(g *gctx, _ []dataflow.NodeID) dataflow.NodeID {
			if id, ok := g.sources[name]; ok {
				if g.record {
					o.explain.NodeID = int(id)
				}
				return id
			}
			n := dataflow.NewRowSource(name, si.schema, src, src.Latest, src.Read)
			if chunked, ok := src.(ChunkedSource); ok {
				n = n.WithChunks(chunked.ReadsInPieces, chunked.ReadChunked)
			}
			if mark := si.mark; mark != nil {
				n = n.WithWatermark(mark.declared.Column, mark.position, g.watermark(mark.part.table))
			}
			id := g.node(o.explain, n)
			g.sources[name] = id
			return id
		}
		return o, nil
	case s.Table == "":
		return nil, bindErr("scan has neither a table nor a source")
	}
	ts := c.tables[s.Table]
	if ts == nil {
		var names []string
		for n := range c.tables {
			names = append(names, n)
		}
		sort.Strings(names)
		msg := fmt.Sprintf("table %s does not exist", quoteIdent(s.Table))
		if m := closest(s.Table, names); m != "" {
			msg += fmt.Sprintf("; did you mean %s?", quoteIdent(m))
		}
		return nil, bindErr("%s", msg)
	}
	if ts.failed || ts.info == nil {
		return nil, errUpstream
	}
	c.read(s.Table)
	alias := cmp(s.Alias, s.Table)
	o := &op{rel: ts.out, schema: ts.info.Schema, reads: refTo(lineage.TableRef(c.p.Name, s.Table))}
	o.rel.cols = slices.Clone(ts.out.cols)
	o.rel.inputs = []string{s.Table}
	for i := range o.rel.cols {
		o.rel.cols[i].table = alias
	}
	detail := "table " + quoteIdent(s.Table)
	if s.Alias != "" {
		detail += " AS " + quoteIdent(s.Alias)
	}
	o.explain = newExplain("scan", detail, ts.info.Schema)
	name := s.Table
	o.add = func(g *gctx, _ []dataflow.NodeID) dataflow.NodeID {
		id := g.tables[name]
		if g.record {
			o.explain.NodeID = int(id)
		}
		return id
	}
	return o, nil
}

func cmp(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// source returns the schema of a source, once per name.
func (c *compiler) source(src Source) (*sourceInfo, error) {
	name := src.Name()
	if err := checkName(name); err != nil {
		return nil, fmt.Errorf("source %q: %v", name, err)
	}
	if si := c.sources[name]; si != nil {
		if si.src != src {
			return nil, fmt.Errorf("two different sources are named %s; give each source a unique name", name)
		}
		return si, si.err
	}
	si := &sourceInfo{src: src}
	si.schema, si.err = c.schemaOf(c.ctx, src)
	if si.err == nil && si.schema == nil {
		si.err = errors.New("Schema returned nil")
	}
	if si.err != nil {
		si.err = fmt.Errorf("source %s: %w", name, si.err)
	} else {
		si.mark = markOf(name, src, si.schema)
	}
	c.sources[name] = si
	return si, si.err
}

// table compiles one table definition.
func (c *compiler) table(ts *tableState) error {
	t := ts.def
	c.cur = ts
	switch t.Kind {
	case StreamingTable, MaterializedView:
		if t.CDC != nil {
			return bindErr("CDC is only valid for AUTO CDC tables, not for a %s", t.Kind)
		}
	case AutoCDC, AutoCDCHistory:
		if t.CDC == nil {
			return bindErr("an AUTO CDC table needs CDC (keys and sequence)")
		}
	default:
		return bindErr("unknown table kind %d", t.Kind)
	}
	ts.clock = c.clockOf(t)
	ttl, err := c.tableTTL(t, ts.clock)
	if err != nil {
		return err
	}
	ts.ttl = ttl
	q, err := c.query(t)
	if err != nil {
		return err
	}
	if t.Watermark != nil {
		if q, err = c.watermarkOp(t, q); err != nil {
			return err
		}
	} else if quarantine, _ := QuarantineLate(t.Properties); quarantine {
		return bindErr("%s = quarantine needs a WATERMARK FOR on the table: without one no row is late", LateRowsProperty)
	}
	if (t.Kind == AutoCDC || t.Kind == AutoCDCHistory) && q.rel.retracts != "" {
		return bindErr("AUTO CDC reads a stream of change events, which must be append-only, but %s", q.rel.retracts)
	}
	if t.Kind == StreamingTable && q.rel.retracts != "" {
		return bindErr("a streaming table needs an append-only input, but %s; use a materialized view, or a lookup join for a stream-static join", q.rel.retracts)
	}
	named := map[string]bool{}
	if quarantine, _ := QuarantineLate(t.Properties); quarantine {
		for _, rule := range t.Expectations {
			if rule.Name == dataflow.LateRule {
				return bindErr("expectation %s: the name is the rule late rows are quarantined under (%s = quarantine); choose another", rule.Name, LateRowsProperty)
			}
		}
		named[dataflow.LateRule] = true
	}
	expects, texts, checks, err := bindExpectations(t.Expectations, q.rel, named)
	if err != nil {
		return err
	}
	cfg := dataflow.TableConfig{Name: t.Name, Location: cmp(t.Location, TableLocation(c.p.Storage, t.Name))}
	sinks, err := TableSinks(c.p, t)
	if err != nil {
		return bindErr("%v", err)
	}
	for _, s := range sinks {
		if s == nil {
			return bindErr("sink is nil")
		}
		cfg.Sinks = append(cfg.Sinks, dataflow.EraseRowSink(s))
	}
	// The gates are bound after the root op, because they are rules about
	// the table's stored rows: for an AUTO CDC table those are the rows
	// the stage leaves behind, not the change events the expectations see.
	// The compiled gates reach the node through gates, which is filled
	// before the graph is built.
	gates := new([]dataflow.Gate[row.Row])
	var root *op
	if t.CDC != nil {
		root, err = cdcOp(t, q, cfg, expects, gates, ts.ttl)
	} else {
		root = plainTableOp(t, q, cfg, expects, gates)
	}
	if err != nil {
		return err
	}
	bound, gateTexts, err := bindGates(t, root.rel, named, c.locate)
	if err != nil {
		return err
	}
	*gates = bound
	if len(texts) > 0 {
		root.explain.Detail += " EXPECT " + strings.Join(texts, ", ")
	}
	if len(gateTexts) > 0 {
		root.explain.Detail += " GATE " + strings.Join(gateTexts, ", ")
	}
	if t.CDC == nil { // the rows an AUTO CDC table checks are not those it reads
		checks = append(checks, contractChecks(t.Contract, q.schema)...)
	}
	root.explain.checks = checks
	if copySettings, _ := DeltaCopyOf(t.Properties, cfg.Location); copySettings.On() {
		if err := deltacopy.CheckSchema(root.schema, copySettings.Weights); err != nil {
			return bindErr("%s: %v", DeltaCopyProperty, err)
		}
	}
	root.narrow(nil)
	ts.root = root
	ts.out = root.rel
	ts.info = &TableInfo{
		Name:     t.Name,
		Kind:     t.Kind,
		Location: cfg.Location,
		Schema:   root.schema,
		Explain:  root.explain,
		Inputs:   ts.reads,
		Contract: t.Contract,
		Gates:    bound,
	}
	if len(t.Properties) > 0 {
		ts.info.Properties = maps.Clone(t.Properties)
	}
	ts.info.State = boundState(StateOf(t), root)
	ts.info.Watermarks = watermarksOf(ts.clock)
	ts.info.Definition = definition(t)
	if c.p.Mask != nil {
		ts.info.Definition = c.p.Mask(ts.info.Definition)
	}
	ts.info.Fingerprint = c.fingerprint(ts)
	ts.info.Shape = c.shape(ts)
	ts.info.Lineage = tableLineage(c.p.Name, ts.info, root)
	return nil
}

// refTo returns a pointer to ref, for the scan ops that carry one.
func refTo(ref lineage.Ref) *lineage.Ref { return &ref }

// query compiles the query of t, using the stored schema of t for a
// by-name union at its root.
func (c *compiler) query(t *Table) (*op, error) {
	u, ok := deref(t.Query).(Union)
	if !ok || !u.ByName || len(u.Columns) > 0 || c.storedOf == nil {
		return c.compile(t.Query)
	}
	stored := c.storedOf(t.Name)
	if stored == nil {
		return c.compile(t.Query)
	}
	ins := make([]*op, len(u.Inputs))
	for i, x := range u.Inputs {
		in, err := c.compile(x)
		if err != nil {
			return nil, err
		}
		ins[i] = in
	}
	return unionByNameOp(ins, nil, stored)
}

// bindExpectations compiles the expectations of a table. It also returns one
// Check per rule, so that a preview can say which rule kept a row out. The
// names it takes are shared with the table's gates, which may not reuse
// one.
func bindExpectations(es []Expectation, r rel, seen map[string]bool) ([]dataflow.Expectation[row.Row], []string, []Check, error) {
	var out []dataflow.Expectation[row.Row]
	var texts []string
	var checks []Check
	for _, e := range es {
		if e.Name == "" {
			return nil, nil, nil, bindErr("expectation %s has no name", str(e.Cond))
		}
		if seen[e.Name] {
			return nil, nil, nil, bindErr("expectation %s is defined twice", e.Name)
		}
		seen[e.Name] = true
		b, err := bindExpr(e.Cond, r)
		if err != nil {
			return nil, nil, nil, prefixed("expectation "+e.Name, err)
		}
		if b.kind != row.KindBool && b.kind != row.KindNull {
			return nil, nil, nil, bindErr("expectation %s: %s is %s, want boolean", e.Name, e.Cond, sqlType(b.kind))
		}
		pred := b.pred()
		out = append(out, dataflow.Expectation[row.Row]{Name: e.Name, Check: pred, Policy: e.Policy})
		texts = append(texts, fmt.Sprintf("%s: %s ON VIOLATION %s", e.Name, str(e.Cond), e.Policy))
		checks = append(checks, Check{Text: str(e.Cond), Expectation: e.Name, Policy: e.Policy, holds: pred})
	}
	return out, texts, checks, nil
}

// plainTableOp is the node of a streaming table or materialized view.
func plainTableOp(t *Table, q *op, cfg dataflow.TableConfig, expects []dataflow.Expectation[row.Row], gates *[]dataflow.Gate[row.Row]) *op {
	o := &op{rel: q.rel, schema: q.schema, inputs: []*op{q}, indirect: expectationDeps(t.Expectations, q.rel)}
	if t.Kind == MaterializedView {
		o.rel.retracts = "materialized view " + t.Name + " updates its rows"
	}
	detail := t.Kind.String() + " " + quoteIdent(t.Name)
	o.explain = newExplain("table", detail, q.schema, q)
	kind := t.Kind
	o.add = func(g *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		var n *dataflow.TableNode[row.Row, row.Row]
		if kind == MaterializedView {
			n = dataflow.NewMaterializedView(cfg, ids[0], expects)
		} else {
			n = dataflow.NewStreamingTable(cfg, ids[0], expects)
		}
		if late := lateTest(t, q.rel, g); late != nil {
			n.QuarantineLate(late)
		}
		if t.Watermark != nil && kind == StreamingTable {
			n.KeepWatermark(t.Watermark.Column, g.watermark(t.Name))
		}
		n.SetGates(*gates)
		return g.node(o.explain, dataflow.NewRowTable(n, []*row.Schema{q.schema}, o.schema, passThrough, detail))
	}
	return o
}

// definition is the normalized text a table's fingerprint is computed
// from: what decides the table's contents. Comment, location, sinks and
// properties are not part of it.
func definition(table *Table) string {
	return definitionOf(table, nodeString(table.Query), func(Expectation) bool { return true })
}

// definitionOf writes the definition of t with query as the text of its
// query, and only the expectations that keep says to write.
func definitionOf(t *Table, query string, keep func(Expectation) bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s\nAS %s\n", t.Kind, quoteIdent(t.Name), query)
	if t.Watermark != nil {
		fmt.Fprintf(&b, "%s\n", t.Watermark)
	}
	// A time to live decides which rows a DISTINCT lets through again and
	// which deleted keys come back, so it is part of what the table holds.
	if ttl, set := t.Properties[StateTTLProperty]; set {
		fmt.Fprintf(&b, "%s = %s\n", StateTTLProperty, ttl)
	}
	for _, e := range t.Expectations {
		if keep(e) {
			fmt.Fprintf(&b, "EXPECT %s: %s ON VIOLATION %s\n", quoteIdent(e.Name), str(e.Cond), e.Policy)
		}
	}
	// A gate decides what the table may hold, so it belongs in the
	// definition and so in the fingerprint: change a gate and the table is
	// recomputed and measured again.
	for _, gate := range t.Gates {
		fmt.Fprintf(&b, "GATE %s: %s %s\n", quoteIdent(gate.Name), str(gate.Cond), GradingText(gate.Grading))
	}
	if d := t.CDC; d != nil {
		keys := make([]string, len(d.Keys))
		for i, k := range d.Keys {
			keys[i] = quoteIdent(k)
		}
		fmt.Fprintf(&b, "KEYS (%s) SEQUENCE BY %s", strings.Join(keys, ", "), str(d.Sequence))
		if d.DeleteWhen != nil {
			fmt.Fprintf(&b, " APPLY AS DELETE WHEN %s", str(d.DeleteWhen))
		}
		if len(d.Columns) > 0 {
			fmt.Fprintf(&b, " COLUMNS %s", identList(d.Columns))
		}
		if len(d.Except) > 0 {
			fmt.Fprintf(&b, " COLUMNS * EXCEPT (%s)", identList(d.Except))
		}
		if text := mergeText(d); text != "" {
			fmt.Fprintf(&b, " %s", text)
		}
		b.WriteString("\n")
	}
	// A contract decides what the table may hold, so the part of it that can
	// change the table's contents is a definition change: edit a promised
	// column and the table is recomputed by difference, the same way an
	// edited query is. The parts that only refuse or report - the version,
	// the declared keys, the input requirements - are left out, so editing
	// one of those rewrites nothing. See Contract.definitionText.
	if text := t.Contract.definitionText(); text != "" {
		fmt.Fprintf(&b, "CONTRACT %s\n", text)
	}
	return b.String()
}

func identList(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = quoteIdent(n)
	}
	return strings.Join(q, ", ")
}

// fingerprint hashes the table's definition with the fingerprints of the
// tables and the names of the sources it reads.
func (c *compiler) fingerprint(ts *tableState) string {
	h := sha256.New()
	h.Write([]byte(ts.info.Definition))
	reads := slices.Clone(ts.reads)
	sort.Strings(reads)
	for _, name := range reads {
		if u := c.tables[name]; u != nil && u.info != nil {
			fmt.Fprintf(h, "\ntable %s %s", name, u.info.Fingerprint)
		} else {
			fmt.Fprintf(h, "\nsource %s", name)
			// A source that describes itself (a URL and format, say) is
			// part of the definition.
			if si := c.sources[name]; si != nil {
				if s, ok := si.src.(fmt.Stringer); ok {
					fmt.Fprintf(h, " %s", s.String())
				}
				// So is the watermark of another pipeline's table: the
				// source drops what comes below it, and the operators
				// drop state with it. When the other pipeline adds,
				// moves or drops it, the table is planned anew and
				// recomputed under its refresh policy.
				if si.mark != nil {
					fmt.Fprintf(h, " watermark %s", si.mark.part.column)
				}
			}
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// locate returns where the table of the given name is stored: where this
// pipeline put it, or in the pipeline's storage for a table of another
// pipeline.
func (compiling *compiler) locate(name string) string {
	for _, table := range compiling.p.Tables {
		if table != nil && strings.EqualFold(table.Name, name) {
			return cmp(table.Location, TableLocation(compiling.p.Storage, table.Name))
		}
	}
	return TableLocation(compiling.p.Storage, name)
}

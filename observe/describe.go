package observe

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// PipelineInfo is the static description of a pipeline: its tables, their
// compiled plans and its sources. Describe builds it from a definition.
type PipelineInfo struct {
	Name string
	// Origin is "dataframe" or "typed" (Describe cannot tell SQL from the
	// DataFrame API; the caller may set "sql" and Path).
	Origin string
	Path   string
	// Tables are in topological order.
	Tables  []*TableInfo
	Sources []*SourceInfo
	// CompileError is set when the plan could not be compiled (often:
	// waiting for input); the tables then have no Explain or Schema.
	CompileError string
}

// TableInfo describes one table of a pipeline.
type TableInfo struct {
	Name     string
	Kind     string // a table kind constant
	Location string
	// Inputs are what it reads: tables of its pipeline by name, sources as
	// "source:<name>".
	Inputs      []string
	Layer       string // bronze, silver, gold
	Depth       int    // longest path from a plain source, from 0
	Definition  string
	Fingerprint string
	Explain     *plan.Explain
	Schema      *row.Schema
	Properties  map[string]string
	// Expectations are the table's expectations with their condition
	// text (planned pipelines), before any row is checked.
	Expectations []Expectation
	// Freshness is the bound the table's data contract declares, zero when
	// it declares none. It is kept apart from Properties because the two
	// are different promises: a freshness.* property is the operator's
	// setting for this deployment, while a contract's bound is what the
	// table promises its consumers, and so wins over it. A typed pipeline
	// has no contracts, so this is always zero there.
	Freshness freshness.Declaration
	// Lineage is where every column of the table comes from, derived from
	// the bound plan. It is nil when the pipeline did not compile.
	Lineage *lineage.Table
	// Key is the key a diff of two versions uses by default, and
	// KeySource where it comes from (see inspect.TableKey).
	Key       []string
	KeySource string
	// Watermarks are the watermarks that reach the table, from its own
	// pipeline or another (plan.TableInfo.Watermarks).
	Watermarks []plan.WatermarkSource
}

// trimParens drops one pair of parentheses around a whole expression:
// "(a IS NOT NULL)" becomes "a IS NOT NULL", "(a) OR (b)" stays.
func trimParens(s string) string {
	if len(s) < 2 || s[0] != '(' || s[len(s)-1] != ')' {
		return s
	}
	depth := 0
	for i, c := range s {
		switch c {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i != len(s)-1 {
				return s
			}
		}
	}
	return s[1 : len(s)-1]
}

// rule returns the condition text of the table's expectation name.
func (t *TableInfo) rule(name string) string {
	if t == nil {
		return ""
	}
	for _, e := range t.Expectations {
		if e.Name == name {
			return e.Rule
		}
	}
	return ""
}

// SourceInfo describes one source of a pipeline.
type SourceInfo struct {
	Name string
	Kind string // files, table, other
	// Path is the folder of a files source, or the location of a table
	// source.
	Path string
	// TableLocation is the location of the table a table source reads.
	TableLocation string
	// Latest is the source's Latest, for polling; nil when unknown.
	Latest func(ctx context.Context, from []byte) ([]byte, error)
	// Backlog counts the files (or, for a table source, the versions)
	// waiting after the committed offset from, their size, and when the
	// oldest of them landed: a file's modification time, or the time of
	// the oldest table commit not yet read. It does not read them. It is
	// nil when the source cannot count at all.
	//
	// oldest is the landing time a freshness backlog age counts from. It
	// is the zero time when nothing waits, and also when the source can
	// count what waits but cannot date it. Those two are told apart by
	// the count, and they mean opposite things: a count of 0 says the
	// source is current, while a count above 0 with no time says how
	// stale it is cannot be known.
	Backlog func(ctx context.Context, from []byte) (count int, bytes int64, oldest time.Time, err error)
}

// Table returns the named table, or nil.
func (p *PipelineInfo) Table(name string) *TableInfo {
	if p == nil {
		return nil
	}
	for _, t := range p.Tables {
		if t.Name == name {
			return t
		}
	}
	return nil
}

// Source returns the named source, or nil.
func (p *PipelineInfo) Source(name string) *SourceInfo {
	if p == nil {
		return nil
	}
	for _, s := range p.Sources {
		if s.Name == name {
			return s
		}
	}
	return nil
}

// planned is a dynamic pipeline (engine.Pipeline with Plan).
type planned interface {
	Name() string
	Plan() (*plan.Pipeline, error)
}

// typed is a typed pipeline (engine.Pipeline with Build).
type typed interface {
	Name() string
	Build() (*dataflow.Graph, error)
}

// Describe returns the description of a pipeline definition: a dynamic one
// (with Plan) is compiled with each source's current schema, a typed one
// (with Build) is built. A compile error is kept in CompileError; the
// tables and sources are still described from the uncompiled plan.
func Describe(ctx context.Context, p interface{ Name() string }) (*PipelineInfo, error) {
	switch d := p.(type) {
	case planned:
		pp, err := d.Plan()
		if err != nil {
			return nil, err
		}
		if pp == nil {
			return nil, fmt.Errorf("observe: pipeline %s: Plan returned nil", p.Name())
		}
		return describePlan(ctx, pp), nil
	case typed:
		g, err := d.Build()
		if err != nil {
			return nil, err
		}
		return describeGraph(g), nil
	}
	return nil, fmt.Errorf("observe: pipeline %s: %T has neither Plan nor Build", p.Name(), p)
}

func describePlan(ctx context.Context, pp *plan.Pipeline) *PipelineInfo {
	info := &PipelineInfo{Name: pp.Name, Origin: "dataframe"}
	seen := map[string]bool{}
	for _, t := range pp.Tables {
		ti := &TableInfo{Name: t.Name, Kind: kindOf(t.Kind), Location: t.Location, Properties: t.Properties}
		ti.Key, ti.KeySource = inspect.TableKey(t)
		if t.Contract != nil {
			ti.Freshness = t.Contract.ServiceLevel.Freshness
		}
		for _, e := range t.Expectations {
			x := Expectation{Name: e.Name, Policy: strings.ToLower(fmt.Sprint(e.Policy))}
			if e.Cond != nil {
				x.Rule = trimParens(e.Cond.String())
			}
			ti.Expectations = append(ti.Expectations, x)
		}
		if ti.Location == "" {
			ti.Location = joinLocation(pp.Storage, t.Name)
		}
		walk(t.Query, func(n plan.Node) {
			s, ok := n.(plan.Scan)
			if !ok {
				return
			}
			switch {
			case s.Source != nil:
				name := s.Source.Name()
				ti.Inputs = appendNew(ti.Inputs, "source:"+name)
				if !seen[name] {
					seen[name] = true
					info.Sources = append(info.Sources, sourceInfo(name, s.Source, s.Source.Latest))
				}
			case s.Table != "":
				ti.Inputs = appendNew(ti.Inputs, s.Table)
			}
		})
		info.Tables = append(info.Tables, ti)
	}
	prog, err := plan.Compile(ctx, pp)
	if err != nil {
		info.CompileError = err.Error()
	} else {
		var ordered []*TableInfo
		for _, ct := range prog.Tables() {
			ti := info.Table(ct.Name)
			if ti == nil {
				continue
			}
			ti.Schema, ti.Fingerprint, ti.Definition, ti.Explain = ct.Schema, ct.Fingerprint, ct.Definition, ct.Explain
			ti.Lineage = ct.Lineage
			ti.Watermarks = ct.Watermarks
			if ct.Location != "" {
				ti.Location = ct.Location
			}
			ordered = append(ordered, ti)
		}
		if len(ordered) == len(info.Tables) {
			info.Tables = ordered
		}
	}
	setLayers(info)
	return info
}

func describeGraph(g *dataflow.Graph) *PipelineInfo {
	info := &PipelineInfo{Name: g.Name(), Origin: "typed"}
	for _, s := range g.Sources() {
		info.Sources = append(info.Sources, sourceInfo(s.Name(), s.Origin(), s.Latest))
	}
	// A table's inputs: walk node inputs back to sources and tables.
	byID := map[dataflow.NodeID]string{}
	for _, s := range g.Sources() {
		byID[s.(dataflow.Node).ID()] = "source:" + s.Name()
	}
	for _, t := range g.Tables() {
		byID[t.(dataflow.Node).ID()] = t.Name()
	}
	for _, t := range g.Tables() {
		ti := &TableInfo{Name: t.Name(), Kind: kindOf(t.TableKind()), Location: t.Location()}
		var visit func(id dataflow.NodeID)
		seen := map[dataflow.NodeID]bool{}
		visit = func(id dataflow.NodeID) {
			if seen[id] {
				return
			}
			seen[id] = true
			for _, in := range g.Node(id).Inputs() {
				if name, ok := byID[in]; ok {
					ti.Inputs = appendNew(ti.Inputs, name)
					continue
				}
				visit(in)
			}
		}
		visit(t.(dataflow.Node).ID())
		info.Tables = append(info.Tables, ti)
	}
	setLayers(info)
	return info
}

// tableLocationer is implemented by sources that read a stored table.
type tableLocationer interface{ TableLocation() string }

// pather is implemented by sources that list a folder: the URL with its
// glob.
type pather interface{ Path() string }

// kinder is implemented by sources that say what they read: "files" or
// "table".
type kinder interface{ Kind() string }

// backlogger is implemented by sources that can count what waits — files,
// or table versions — and say when the oldest of it landed: a file source
// from the modification times, a table source from the commit times.
type backlogger interface {
	Backlog(ctx context.Context, from []byte) (count int, bytes int64, oldest time.Time, err error)
}

func sourceInfo(name string, origin any, latest func(context.Context, []byte) ([]byte, error)) *SourceInfo {
	si := &SourceInfo{Name: name, Kind: "other", Latest: latest}
	if k, ok := origin.(kinder); ok && k.Kind() != "" {
		si.Kind = k.Kind()
	} else if _, ok := origin.(pather); ok {
		si.Kind = "files"
	} else if strings.Contains(strings.ToLower(fmt.Sprintf("%T", origin)), "file") {
		si.Kind = "files"
	}
	if t, ok := origin.(tableLocationer); ok && t.TableLocation() != "" {
		si.Kind, si.TableLocation, si.Path = "table", t.TableLocation(), t.TableLocation()
	} else if p, ok := origin.(pather); ok {
		si.Path = p.Path()
	}
	if b, ok := origin.(backlogger); ok {
		si.Backlog = b.Backlog
	}
	return si
}

// setLayers gives each table a layer by its depth in the pipeline's DAG:
// tables that read only sources are bronze, the next level silver, deeper
// ones gold.
func setLayers(info *PipelineInfo) { SetLayers(info, nil) }

// SetLayers sets each table's Depth and Layer. sourceDepth, when not nil,
// gives the depth of the table a source reads in another pipeline (-1 for
// a plain source), so that a pipeline reading a silver table starts at
// gold.
func SetLayers(info *PipelineInfo, sourceDepth func(source string) int) {
	depth := map[string]int{}
	var d func(name string, stack []string) int
	d = func(name string, stack []string) int {
		if v, ok := depth[name]; ok {
			return v
		}
		t := info.Table(name)
		if t == nil || slices.Contains(stack, name) {
			return 0
		}
		best := 0
		for _, in := range t.Inputs {
			if src, ok := strings.CutPrefix(in, "source:"); ok {
				if sourceDepth != nil {
					best = max(best, sourceDepth(src)+1)
				}
				continue
			}
			best = max(best, d(in, append(stack, name))+1)
		}
		depth[name] = best
		return best
	}
	for _, t := range info.Tables {
		t.Depth = d(t.Name, nil)
		t.Layer = layerName(t.Depth)
	}
}

// TableKinds counts the pipeline's tables by kind, such as
// {"streaming_table": 2, "auto_cdc": 1}. It is never nil, so the API
// always sends an object.
func (info *PipelineInfo) TableKinds() map[string]int {
	kinds := map[string]int{}
	if info == nil {
		return kinds
	}
	for _, table := range info.Tables {
		kinds[table.Kind]++
	}
	return kinds
}

// Clone returns a copy of info whose tables can be changed (SetLayers)
// without touching info, which others may be reading. The rest (sources,
// the tables' slices) is shared: treat it as read-only.
func (info *PipelineInfo) Clone() *PipelineInfo {
	c := *info
	c.Tables = make([]*TableInfo, len(info.Tables))
	for i, t := range info.Tables {
		tc := *t
		c.Tables[i] = &tc
	}
	return &c
}

// layerName returns bronze, silver or gold for a depth from 0.
func layerName(depth int) string {
	switch depth {
	case 0:
		return "bronze"
	case 1:
		return "silver"
	}
	return "gold"
}

func kindOf(k dataflow.TableKind) string {
	switch k {
	case plan.MaterializedView:
		return KindMaterializedView
	case plan.AutoCDC:
		return KindAutoCDC
	case plan.AutoCDCHistory:
		return KindAutoCDCHistory
	}
	return KindStreamingTable
}

// walk calls f for n and every node below it.
func walk(n plan.Node, f func(plan.Node)) {
	switch v := n.(type) {
	case *plan.Scan:
		n = *v
	case *plan.Filter:
		n = *v
	case *plan.Project:
		n = *v
	case *plan.Aggregate:
		n = *v
	case *plan.Join:
		n = *v
	case *plan.Union:
		n = *v
	case *plan.Distinct:
		n = *v
	case *plan.RowNumber:
		n = *v
	case *plan.OffsetWindow:
		n = *v
	case *plan.Scalar:
		n = *v
	}
	if n == nil {
		return
	}
	f(n)
	switch v := n.(type) {
	case plan.Filter:
		walk(v.Input, f)
	case plan.Project:
		walk(v.Input, f)
	case plan.Aggregate:
		walk(v.Input, f)
	case plan.Distinct:
		walk(v.Input, f)
	case plan.RowNumber:
		walk(v.Input, f)
	case plan.OffsetWindow:
		walk(v.Input, f)
	case plan.Scalar:
		walk(v.Input, f)
	case plan.Join:
		walk(v.Left, f)
		walk(v.Right, f)
	case plan.Union:
		for _, in := range v.Inputs {
			walk(in, f)
		}
	}
}

func appendNew(list []string, s string) []string {
	if slices.Contains(list, s) {
		return list
	}
	return append(list, s)
}

// joinLocation joins a storage URL with a table name. It is
// plan.TableLocation, the rule the compiler and the engine use, so that the
// location the dashboard shows is the one the pipeline writes to.
func joinLocation(storage, name string) string { return plan.TableLocation(storage, name) }

// Operators flattens a compiled plan into operators, root first, with ids
// from 1 and inputs as ids.
func Operators(e *plan.Explain) []Operator {
	var out []Operator
	var add func(e *plan.Explain) int
	add = func(e *plan.Explain) int {
		i := len(out)
		out = append(out, Operator{ID: i + 1, Kind: e.Op, Label: e.Op, Expr: e.Detail, Schema: e.Schema,
			Inputs: []int{}, State: e.Op == "aggregate" || e.Op == "join" || e.Op == "distinct"})
		if e.NodeID >= 0 {
			n := e.NodeID
			out[i].Node = &n
		}
		for _, c := range e.Children {
			id := add(c)
			out[i].Inputs = append(out[i].Inputs, id)
		}
		return i + 1
	}
	if e != nil {
		add(e)
	}
	return out
}

// PlanText renders a compiled plan as an indented tree, one operator per
// line: "op  [detail]".
func PlanText(e *plan.Explain) string {
	if e == nil {
		return ""
	}
	var b strings.Builder
	var line func(e *plan.Explain, prefix string, last, root bool)
	line = func(e *plan.Explain, prefix string, last, root bool) {
		b.WriteString(prefix)
		next := prefix
		if !root {
			if last {
				b.WriteString("└─ ")
				next += "   "
			} else {
				b.WriteString("├─ ")
				next += "│  "
			}
		}
		b.WriteString(e.Op)
		if e.Detail != "" {
			b.WriteString("  [")
			b.WriteString(e.Detail)
			b.WriteString("]")
		}
		b.WriteByte('\n')
		for i, c := range e.Children {
			line(c, next, i == len(e.Children)-1, false)
		}
	}
	line(e, "", true, true)
	return strings.TrimSuffix(b.String(), "\n")
}

// Columns converts a schema to API columns.
func Columns(s *row.Schema) []Column {
	out := []Column{}
	for _, c := range s.Columns() {
		out = append(out, Column{Name: c.Name, Type: c.TypeName(), Nullable: c.Nullable})
	}
	return out
}

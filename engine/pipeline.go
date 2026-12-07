package engine

import (
	"context"
	"fmt"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// Pipeline is a pipeline definition that Engine.Add runs. Two kinds are
// accepted:
//
//   - a typed pipeline, with Build() (*dataflow.Graph, error), such as
//     *stream.Pipeline of package stream/stream;
//   - a dynamic pipeline, with Plan() (*plan.Pipeline, error), such as the
//     DataFrame pipelines of the root stream package and pipelines loaded
//     from SQL. Use FromPlan for a bare *plan.Pipeline.
//
// The engine compiles a dynamic pipeline each time it starts, because the
// schemas of its sources can change between runs, and compares each table's
// definition and schema with the ones stored in the checkpoints (see the
// package documentation, "Schema and definition changes").
type Pipeline interface {
	Name() string
}

// typedPipeline is a pipeline that builds its graph itself.
type typedPipeline interface {
	Build() (*dataflow.Graph, error)
}

// planPipeline is a pipeline given as a logical plan.
type planPipeline interface {
	Plan() (*plan.Pipeline, error)
}

// FromPlan returns a Pipeline for a logical plan.
func FromPlan(p *plan.Pipeline) Pipeline { return planned{p} }

type planned struct{ p *plan.Pipeline }

func (p planned) Name() string                  { return p.p.Name }
func (p planned) Plan() (*plan.Pipeline, error) { return p.p, nil }

// RefreshPolicy is the key of the plan.Table property (SQL TBLPROPERTIES)
// that says what happens when the table's definition changes:
// "recompute" (the default) recomputes the table by difference;
// "new_data_only" applies the new definition to new data only.
const RefreshPolicy = "refresh_policy"

// The values of the RefreshPolicy property.
const (
	PolicyRecompute   = "recompute"
	PolicyNewDataOnly = "new_data_only"
)

// program is one compiled form of a pipeline: what a runner runs.
type program struct {
	build func() (*dataflow.Graph, error)
	// The fields below are set for dynamic pipelines only.
	dynamic bool
	tables  []*plan.TableInfo // topological order
	policy  map[string]string // table -> RefreshPolicy value
}

func (p *program) table(name string) *plan.TableInfo {
	for _, t := range p.tables {
		if t.Name == name {
			return t
		}
	}
	return nil
}

// check validates a definition when it is added: typed pipelines are built,
// dynamic ones return their plan (compiling needs the sources, so it waits
// for Run).
func check(p Pipeline) error {
	switch d := p.(type) {
	case typedPipeline:
		_, err := d.Build()
		return err
	case planPipeline:
		pp, err := d.Plan()
		if err != nil {
			return err
		}
		if pp == nil {
			return fmt.Errorf("pipeline %s: Plan returned nil", p.Name())
		}
		for _, t := range pp.Tables {
			if v := t.Properties[RefreshPolicy]; v != "" && v != PolicyRecompute && v != PolicyNewDataOnly {
				return fmt.Errorf("pipeline %s: table %s: %s = %q: want %q or %q", p.Name(), t.Name, RefreshPolicy, v, PolicyRecompute, PolicyNewDataOnly)
			}
		}
		return nil
	}
	return fmt.Errorf("pipeline %s: %T has neither Build() (*dataflow.Graph, error) nor Plan() (*plan.Pipeline, error)", p.Name(), p)
}

// sourceSchemaFunc returns the schema to bind a dynamic source against.
type sourceSchemaFunc func(ctx context.Context, src plan.Source) (*row.Schema, error)

// compile returns the program of a pipeline definition.
//
// stored holds the stored schemas of the tables: a table whose columns
// grow at run time (UNION ALL BY NAME) starts with them, in stored order.
func compile(ctx context.Context, p Pipeline, schemaOf sourceSchemaFunc, stored map[string]tableMeta) (*program, error) {
	switch d := p.(type) {
	case typedPipeline:
		return &program{build: d.Build}, nil
	case planPipeline:
		pp, err := d.Plan()
		if err != nil {
			return nil, err
		}
		prog, err := compilePlan(ctx, pp, schemaOf, stored)
		if err != nil {
			return nil, err
		}
		policy := map[string]string{}
		for _, t := range pp.Tables {
			policy[t.Name] = t.Properties[RefreshPolicy]
		}
		return &program{
			build:   func() (*dataflow.Graph, error) { return prog.NewGraph(), nil },
			dynamic: true,
			tables:  prog.Tables(),
			policy:  policy,
		}, nil
	}
	return nil, check(p)
}

// shape is what Run needs to know about a pipeline before it runs, without
// compiling it: its tables (with their extra sinks) and its sources.
type shape struct {
	tables  []shapeTable
	sources []any // the user's source values (dataflow.Source.Origin)
}

type shapeTable struct {
	name, location string
	sinks          []shapeSink
}

type shapeSink struct {
	name  string
	reset func(ctx context.Context) error // nil if the sink cannot reset
}

// shapeOf returns the shape of a pipeline definition.
func shapeOf(p Pipeline) (shape, error) {
	switch d := p.(type) {
	case typedPipeline:
		g, err := d.Build()
		if err != nil {
			return shape{}, err
		}
		return shapeOfGraph(g), nil
	case planPipeline:
		pp, err := d.Plan()
		if err != nil {
			return shape{}, err
		}
		return shapeOfPlan(pp), nil
	}
	return shape{}, check(p)
}

func shapeOfGraph(g *dataflow.Graph) shape {
	var s shape
	for _, t := range g.Tables() {
		st := shapeTable{name: t.Name(), location: t.Location()}
		for _, k := range t.Sinks() {
			st.sinks = append(st.sinks, sinkOf(k.Name(), k))
		}
		s.tables = append(s.tables, st)
	}
	for _, src := range g.Sources() {
		s.sources = append(s.sources, src.Origin())
	}
	return s
}

func shapeOfPlan(pp *plan.Pipeline) shape {
	var s shape
	for _, t := range pp.Tables {
		loc := t.Location
		if loc == "" {
			loc = joinLocation(pp.Storage, t.Name)
		}
		st := shapeTable{name: t.Name, location: loc}
		for _, k := range t.Sinks {
			st.sinks = append(st.sinks, sinkOf(k.Name(), k))
		}
		s.tables = append(s.tables, st)
		walkSources(t.Query, func(src plan.Source) { s.sources = append(s.sources, src) })
	}
	return s
}

func sinkOf(name string, k any) shapeSink {
	if r, ok := k.(dataflow.Resetter); ok {
		return shapeSink{name, r.Reset}
	}
	return shapeSink{name: name}
}

// walkSources calls f for every external source a query reads.
func walkSources(n plan.Node, f func(plan.Source)) {
	switch n := n.(type) {
	case plan.Scan:
		if n.Source != nil {
			f(n.Source)
		}
	case plan.Filter:
		walkSources(n.Input, f)
	case plan.Project:
		walkSources(n.Input, f)
	case plan.Aggregate:
		walkSources(n.Input, f)
	case plan.Distinct:
		walkSources(n.Input, f)
	case plan.Join:
		walkSources(n.Left, f)
		walkSources(n.Right, f)
	case plan.Union:
		for _, in := range n.Inputs {
			walkSources(in, f)
		}
	}
}

// joinLocation joins a storage URL with a table name, before any query,
// like stream.Storage does.
func joinLocation(storage, name string) string {
	if storage == "" {
		return ""
	}
	path, query, hasQuery := strings.Cut(storage, "?")
	path = strings.TrimRight(path, "/") + "/" + name
	if hasQuery {
		path += "?" + query
	}
	return path
}

// compilePlan compiles a logical plan, binding each source against
// schemaOf and starting each table from its stored schema.
func compilePlan(ctx context.Context, pp *plan.Pipeline, schemaOf sourceSchemaFunc, stored map[string]tableMeta) (*plan.Program, error) {
	return plan.Compile(ctx, pp, plan.SourceSchema(schemaOf),
		plan.TableSchema(func(table string) *row.Schema { return stored[table].Schema }))
}

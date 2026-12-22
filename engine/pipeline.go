package engine

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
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

// program is one compiled form of a pipeline: what a runner runs.
type program struct {
	build func() (*dataflow.Graph, error)
	// The fields below are set for dynamic pipelines only.
	dynamic bool
	storage string            // the lake the tables and the catalog live in
	tables  []*plan.TableInfo // topological order
	// backfill is set for a backfill definition (backfill.go).
	backfill *plan.Backfill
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
			if err := plan.CheckProperties(t); err != nil {
				return fmt.Errorf("pipeline %s: %w", p.Name(), err)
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
		tables := prog.Tables()
		if pp.Backfill != nil {
			// A backfill keeps the stored definition of every table, and
			// runs only when that leaves every table unchanged.
			if err := checkBackfill(pp.Name, backfillChanges(tables, stored), len(stored) > 0); err != nil {
				return nil, err
			}
			tables = keepStoredDefinitions(tables, stored)
		}
		return &program{
			build:    func() (*dataflow.Graph, error) { return prog.NewGraph(), nil },
			dynamic:  true,
			storage:  prog.Storage(),
			tables:   tables,
			backfill: pp.Backfill,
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
	// protected is true when the table sets pipelines.reset.allowed to
	// false: a full refresh must not drop it.
	protected bool
	// history is how much history the table keeps, from its
	// pipelines.retention.* properties; zero when it sets none.
	history table.History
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
			loc = plan.TableLocation(pp.Storage, t.Name)
		}
		allowed, _ := plan.ResetAllowed(t.Properties)    // a bad value fails check
		maintenance, _ := plan.Maintenance(t.Properties) // and so does this one
		st := shapeTable{name: t.Name, location: loc, protected: !allowed, history: maintenance.History}
		sinks, _ := plan.TableSinks(pp, t) // and so does a bad delta.copy
		for _, k := range sinks {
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
	case plan.RowNumber:
		walkSources(n.Input, f)
	case plan.OffsetWindow:
		walkSources(n.Input, f)
	case plan.Scalar:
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

// compilePlan compiles a logical plan, binding each source against
// schemaOf and starting each table from its stored schema.
func compilePlan(ctx context.Context, pp *plan.Pipeline, schemaOf sourceSchemaFunc, stored map[string]tableMeta) (*plan.Program, error) {
	return plan.Compile(ctx, pp, plan.SourceSchema(schemaOf),
		plan.TableSchema(func(table string) *row.Schema { return stored[table].Schema }))
}

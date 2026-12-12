// Package editor holds throwaway prototypes for the workspace editor
// (roadmap track H, unit H1). Nothing here is imported by the engine, the
// server or the CLI. It exists to answer two questions with measurements:
//
//  1. Can the real binder re-check an edited pipeline fast enough to feel
//     instant? See cmd/bindbench.
//  2. Which canvas technology stays responsive with hundreds of nodes?
//     See cmd/canvas and the three prototypes it serves.
//
// Delete this package once the answers are recorded in
// plans/development/2026-12-11-workspace-editor.md and the real editor is
// built.
package editor

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// StubSource is a plan.Source with a fixed schema and no data. The editor
// service binds against schemas it already knows, so it never reads a byte
// of the lake while the user types; this stands in for that.
type StubSource struct {
	SourceName   string
	SourceSchema *row.Schema
	Retracting   bool
}

// Name returns the source name.
func (source *StubSource) Name() string { return source.SourceName }

// Schema returns the fixed schema.
func (source *StubSource) Schema(context.Context) (*row.Schema, error) {
	return source.SourceSchema, nil
}

// Latest reports that there is nothing new.
func (source *StubSource) Latest(context.Context, []byte) ([]byte, error) { return nil, nil }

// Read returns an empty batch: binding never calls it.
func (source *StubSource) Read(context.Context, []byte, []byte) (plan.Batch, error) {
	return plan.Batch{}, nil
}

// AppendOnly reports whether the source can emit retractions.
func (source *StubSource) AppendOnly() bool { return !source.Retracting }

// Shape says how a generated pipeline is laid out.
type Shape struct {
	// Tables is how many table definitions the pipeline has.
	Tables int
	// OpsPerTable is how many logical operators each table's query holds,
	// not counting the scan. An editor node is one operator, so the editor
	// node count is about Tables * (OpsPerTable + 1).
	OpsPerTable int
	// JoinEvery makes every n-th table join the table two before it, so
	// the graph is a real DAG and not a chain. 0 means no joins.
	JoinEvery int
	// Columns is how many columns each source carries.
	Columns int
	// Narrow makes every operator a filter, so the schema stays the width
	// the source has. Without it each projection adds a column, and a long
	// chain of tables ends hundreds of columns wide: that is a measurement
	// of schema width, not of graph size.
	Narrow bool
}

// EditorNodes is roughly how many nodes the same graph has on the canvas:
// one per scan and one per operator.
func (shape Shape) EditorNodes() int { return shape.Tables * (shape.OpsPerTable + 1) }

// Generate builds a pipeline of the given shape. Table i reads table i-1,
// so a change to table 0 invalidates everything: the worst case for an
// incremental re-bind.
func Generate(shape Shape) *plan.Pipeline {
	columns := make([]row.Column, 0, shape.Columns)
	for index := range shape.Columns {
		kind := row.KindInt
		switch index % 4 {
		case 1:
			kind = row.KindString
		case 2:
			kind = row.KindFloat
		case 3:
			kind = row.KindBool
		}
		columns = append(columns, row.Column{Name: fmt.Sprintf("col%d", index), Kind: kind, Nullable: true})
	}
	columns = append(columns,
		row.Column{Name: "id", Kind: row.KindInt, Nullable: true},
		row.Column{Name: "amount", Kind: row.KindFloat, Nullable: true},
		row.Column{Name: "kind", Kind: row.KindString, Nullable: true})
	source := &StubSource{SourceName: "events", SourceSchema: row.MustSchema(columns...)}

	pipeline := &plan.Pipeline{Name: "bindbench", Storage: "mem://bindbench", Parallelism: 1}
	for index := range shape.Tables {
		name := fmt.Sprintf("t%d", index)
		var query plan.Node
		if index == 0 {
			query = plan.Scan{Source: source, Alias: "src"}
		} else {
			query = plan.Scan{Table: fmt.Sprintf("t%d", index-1), Alias: "up"}
		}
		if shape.JoinEvery > 0 && index >= 2 && index%shape.JoinEvery == 0 {
			joined := plan.Join{
				Left:  query,
				Right: plan.Scan{Table: fmt.Sprintf("t%d", index-2), Alias: "far"},
				Kind:  plan.InnerJoin,
				On:    plan.Eq(plan.C("up.id"), plan.C("far.id")),
			}
			// Keep the left side's columns unqualified so the operators
			// stacked above can refer to them by bare name.
			query = plan.Project{Input: joined, Items: []plan.Item{
				{Star: true, Table: "up"},
				{Expr: plan.C("far.amount"), Name: "far_amount"},
			}}
		}
		query = withOps(query, shape.OpsPerTable, index, shape.Narrow)
		// Bronze and silver are streaming tables; gold is materialized
		// views, as a medallion project is laid out. A streaming table
		// may not read a materialized view, so the split is a prefix.
		kind := plan.StreamingTable
		if index*2 >= shape.Tables {
			kind = plan.MaterializedView
		}
		pipeline.Tables = append(pipeline.Tables, &plan.Table{Name: name, Kind: kind, Query: query})
	}
	return pipeline
}

// withOps stacks count operators on top of input: filters, projections and
// an aggregate, the mix a real medallion pipeline has.
func withOps(input plan.Node, count, seed int, narrow bool) plan.Node {
	node := input
	for step := range count {
		mode := (step + seed) % 3
		if narrow {
			mode = 0
		}
		switch mode {
		case 0:
			node = plan.Filter{Input: node, Cond: plan.Gt(plan.C("amount"), plan.V(float64(step)))}
		case 1:
			node = plan.Project{Input: node, Items: []plan.Item{
				{Star: true},
				{Expr: plan.Mul(plan.C("amount"), plan.V(1.21)), Name: fmt.Sprintf("gross%d", step)},
			}}
		default:
			node = plan.Project{Input: node, Items: []plan.Item{
				{Star: true},
				{Expr: plan.Call{Name: "lower", Args: []plan.Expr{plan.C("kind")}}, Name: fmt.Sprintf("low%d", step)},
			}}
		}
	}
	// Every table ends in a projection that keeps a star, so the next table
	// still sees id, amount and kind.
	return plan.Project{Input: node, Items: []plan.Item{{Star: true}}}
}

package inspect

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/plan"
)

// NodeInfo is one node of a pipeline's graph: what it is, what feeds it and
// which table's computation it belongs to.
//
// The ids are the compiled graph's operator ids. They are stable for one
// definition and change when the definition changes, which is why a panel
// that outlives an edit should hold a document id of its own and send it
// back as Rows.Node: the inspector carries that id through and never
// invents one.
type NodeInfo struct {
	Node  int    `json:"node"`
	Label string `json:"label"`
	Kind  string `json:"kind"`
	// Operator is the plan operator that built the node ("filter",
	// "project", "aggregate", ...) and Detail its expression.
	Operator string `json:"op,omitempty"`
	Detail   string `json:"detail,omitempty"`
	// Table is the table whose computation this node is part of.
	Table string `json:"table,omitempty"`
	// Inputs are the nodes whose output this one reads.
	Inputs []int `json:"inputs"`
	// Source names the source a source node reads.
	Source string `json:"source,omitempty"`
}

// Graph describes a pipeline's nodes without running anything: no source is
// read, no table is written. It compiles the definition, which binds the
// sources to learn their columns, and walks the graph it would build.
func Graph(ctx context.Context, pipeline *plan.Pipeline) ([]NodeInfo, error) {
	if pipeline == nil {
		return nil, fmt.Errorf("inspect: no pipeline to describe")
	}
	program, err := plan.Compile(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	graph := program.NewGraph()
	details := explainByNode(program)
	out := make([]NodeInfo, 0, graph.Len())
	for _, node := range graph.Nodes() {
		detail := details[int(node.ID())]
		info := NodeInfo{Node: int(node.ID()), Label: node.Label(), Kind: node.Kind().String(),
			Operator: detail.operator, Detail: detail.detail, Table: detail.table, Inputs: []int{}}
		for _, input := range node.Inputs() {
			info.Inputs = append(info.Inputs, int(input))
		}
		if source, ok := node.(interface{ Name() string }); ok && info.Kind == "source" {
			info.Source = source.Name()
		}
		out = append(out, info)
	}
	return out, nil
}

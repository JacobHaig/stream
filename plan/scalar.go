package plan

import (
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
)

// Scalar checks the one-column, at-most-one-row input of a scalar
// subquery. A left join supplies NULL when the input is empty.
type Scalar struct {
	Input Node
	Name  string
	Pos   Pos
}

func (Scalar) node() {}

func scalarOp(scalar Scalar, child *op) (*op, error) {
	if child.rel.width() != 1 {
		return nil, at(bindErr("a scalar subquery must select one column"), scalar.Pos)
	}
	output := child.rel
	output.live = false
	output.cols = clearFloors(output.cols)
	output.cols[0].name = scalar.Name
	output.cols[0].table = ""
	operator := &op{inputs: []*op{child}, rel: output, schema: output.schema(), keeps: &stateNote{}, provenance: []colFrom{identityFrom(0, 0)}}
	operator.explain = newExplain("scalar subquery", scalar.Name, operator.schema, child)
	operator.needIn = func([]bool) [][]bool { return nil }
	operator.add = func(graph *gctx, ids []dataflow.NodeID) dataflow.NodeID {
		input := ids[0]
		if child.rel.live {
			input = graph.node(nil, rowNode(dataflow.NewMap(input, truncator(1)), operator.inputs, fixed(child.schema), "keep the bound column"))
		}
		return graph.node(operator.explain, dataflow.NewRowNode(dataflow.NewScalar(input), []*row.Schema{child.schema}, fixed(operator.schema), "scalar subquery"))
	}
	return operator, nil
}

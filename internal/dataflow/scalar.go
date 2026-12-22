package dataflow

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/row"
)

// ScalarNode checks cardinality after all changes in the epoch. A replacement
// may add the new value before removing the old one. Equal copies count too.
type ScalarNode struct {
	*DistinctNode[row.Row, row.Row]
}

func NewScalar(input NodeID) *ScalarNode {
	groups := NewDistinct(input, func(row.Row) row.Row { return row.Row{} })
	groups.label = "scalar subquery"
	return &ScalarNode{groups}
}

func (*ScalarNode) split([]splitInput) (splitMode, bool) { return splitWaits, false }

func (node *ScalarNode) Step(ctx context.Context, inputs []any) (any, error) {
	out, err := node.DistinctNode.Step(ctx, inputs)
	if err != nil {
		return nil, err
	}
	if group := node.state[row.Row{}]; group != nil && group.rows.total > 1 {
		return nil, fmt.Errorf("scalar subquery returned more than one row")
	}
	return out, nil
}

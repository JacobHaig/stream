package dataflow

import (
	"context"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// ExpandNode is a flat map for SQL generators. A batch at a time lets
// them reuse a builder and append directly to the output in input order.
type ExpandNode struct {
	nodeBase
	stateless
	expand func(zset.Batch[row.Row]) zset.Batch[row.Row]
}

func NewExpand(input NodeID, expand func(zset.Batch[row.Row]) zset.Batch[row.Row]) *ExpandNode {
	return &ExpandNode{nodeBase: newBase("flat_map", input), expand: expand}
}

func (*ExpandNode) split(inputs []splitInput) (splitMode, bool) {
	return splitPasses, allAppendOnly(inputs)
}

func (node *ExpandNode) Step(_ context.Context, inputs []any) (any, error) {
	batch, err := batchOf[row.Row](inputs[0])
	if err != nil {
		return nil, err
	}
	return node.expand(batch), nil
}

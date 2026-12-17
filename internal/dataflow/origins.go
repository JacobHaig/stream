package dataflow

import (
	"context"
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Where a row was read from.
//
// A row that a table holds back (Quarantine) is kept with the place in the
// source file it was read from. That place is not a column: no expression
// can see it, it is in no operator's state, and two rows that differ only
// in it are equal. It goes beside the rows, in RowBatch.Origins, and only
// on the way from a source to a table that holds rows back (TrackOrigins).
// Every other edge of a graph carries what it always did.
//
// A row keeps its origin as long as it is still one record of one file:
// through a filter, a projection and a union. Anything that makes a row out
// of several (a join, an aggregate, a DISTINCT) gives rows with no origin.
// So does a stored table: what it feeds may be computed again from its
// stored rows, which do not say where they came from, and the answer must
// be the same both times.

// SourceFile is a file of a source.
type SourceFile struct {
	Source string // the source's name
	Key    string // the file's key under the source's location
}

// Origin is the record a row was read from. The zero Origin belongs to a row
// that is not one record of one file.
type Origin struct {
	File   *SourceFile
	Offset int64 // the byte of the file the record starts at
}

// originCarrier is implemented by the nodes whose every output row is one
// input row, kept or changed. carry is Step for a caller that knows the
// origins of the inputs: origins[i] has one Origin for each change of
// inputs[i], or is nil when none of them has one. So has what it returns.
type originCarrier interface {
	carry(ctx context.Context, inputs []any, origins [][]Origin) (output any, from []Origin, err error)
}

// TrackOrigins makes the graph carry origins to the tables that hold rows
// back. Those are the tables with a Quarantine expectation, and the ones
// setsAside names, whose rows a rule outside the graph judges: such a table
// keeps what enters it for TakeEntered, if it can (see there). Call it
// before the graph runs. A graph no table of which holds rows back is left
// as it is.
func (graph *Graph) TrackOrigins(setsAside func(table string) bool) {
	var adds []bool // by node: its output has no negative weights
	for _, table := range graph.tables {
		rowTable, dynamic := table.(*RowTable)
		if !dynamic {
			continue
		}
		rowTable.holds = slices.ContainsFunc(rowTable.RowChecks(), func(rule Expectation[row.Row]) bool { return rule.Policy == Quarantine })
		if setsAside(table.Name()) {
			if adds == nil {
				adds = graph.StartSplit(nil).adds
			}
			inner, ok := rowTable.table.(*TableNode[row.Row, row.Row])
			if ok && !inner.stage.stateful() && adds[table.Inputs()[0]] {
				rowTable.keeps, inner.keepsEntered = inner, true
			}
		}
		if rowTable.holds || rowTable.keeps != nil {
			graph.trackTo(table.Inputs()[0])
		}
	}
}

// trackTo marks the nodes that origins go through on their way to the
// output of a node, and reports whether there are any.
func (graph *Graph) trackTo(nodeID NodeID) bool {
	var tracks *bool
	switch node := graph.nodes[nodeID].(type) {
	case *RowSourceNode:
		node.tracks = true
		return true
	case *RowUnionByName:
		tracks = &node.tracks
	case *RowNode:
		if _, carries := node.inner.(originCarrier); !carries {
			return false
		}
		tracks = &node.tracks
	default:
		return false
	}
	for _, input := range graph.nodes[nodeID].Inputs() {
		if graph.trackTo(input) {
			*tracks = true
		}
	}
	return *tracks
}

// TracksOrigins reports whether the source's batches need Origins.
func (source *RowSourceNode) TracksOrigins() bool { return source.tracks }

// checkOrigins fails if a batch's origins are not those of its rows.
func checkOrigins(batch RowBatch) error {
	if batch.Origins != nil && len(batch.Origins) != len(batch.Rows) {
		return fmt.Errorf("dataflow: a batch of %d changes has %d origins", len(batch.Rows), len(batch.Origins))
	}
	return nil
}

// addOrigins appends the origins of count more changes to those of the
// changes before them. Either may be nil, for changes with none.
func addOrigins(before []Origin, changes int, next []Origin, count int) []Origin {
	if before == nil && next == nil {
		return nil
	}
	if before == nil {
		before = make([]Origin, changes, changes+count)
	}
	if next == nil {
		return append(before, make([]Origin, count)...)
	}
	return append(before, next...)
}

func (node *MapNode[T, U]) carry(ctx context.Context, inputs []any, origins [][]Origin) (any, []Origin, error) {
	output, err := node.Step(ctx, inputs)
	return output, origins[0], err
}

func (node *UnionNode[T]) carry(ctx context.Context, inputs []any, origins [][]Origin) (any, []Origin, error) {
	var from []Origin
	changes := 0
	for index, input := range inputs {
		batch, err := batchOf[T](input)
		if err != nil {
			return nil, nil, err
		}
		from = addOrigins(from, changes, origins[index], len(batch))
		changes += len(batch)
	}
	output, err := node.Step(ctx, inputs)
	return output, from, err
}

// carry tests the rows as Step does, and notes which passed.
func (node *FilterNode[T]) carry(ctx context.Context, inputs []any, origins [][]Origin) (any, []Origin, error) {
	if origins[0] == nil {
		output, err := node.Step(ctx, inputs)
		return output, nil, err
	}
	batch, err := batchOf[T](inputs[0])
	if err != nil {
		return nil, nil, err
	}
	tests := []func(T) bool{node.keep}
	if node.forks != nil {
		tests = node.forks.get(node.keep, chunks(len(batch)))
	}
	passed := make([]bool, len(batch))
	counts := make([]int, len(tests))
	forChunks(len(batch), len(tests), func(part, from, upto int) {
		for index := from; index < upto; index++ {
			if tests[part](batch[index].Row) {
				passed[index] = true
				counts[part]++
			}
		}
	})
	total := 0
	for _, count := range counts {
		total += count
	}
	if total == len(batch) {
		return batch, origins[0], nil
	}
	kept, from := make(zset.Batch[T], 0, total), make([]Origin, 0, total)
	for index, change := range batch {
		if passed[index] {
			kept, from = append(kept, change), append(from, origins[0][index])
		}
	}
	return kept, from, nil
}

// Step implements Node. It also gives the rows the table held back their
// origins, which the rows it let through lose here.
func (rowTable *RowTable) Step(ctx context.Context, inputs []any) (any, error) {
	if !rowTable.holds && rowTable.keeps == nil {
		return rowTable.RowNode.Step(ctx, inputs)
	}
	rowTable.entered = RowBatch{}
	batch, err := rowBatchOf(inputs[0])
	if err == nil {
		err = checkOrigins(batch)
	}
	if err != nil {
		return nil, err
	}
	output, err := rowTable.RowNode.Step(ctx, inputs)
	if err != nil {
		return nil, err
	}
	if batch.Origins != nil {
		held := rowTable.table.Quarantined()
		for index := range held {
			held[index].Origin = batch.Origins[held[index].input]
		}
	}
	if inner := rowTable.keeps; inner != nil {
		rowTable.entered = RowBatch{Schema: rowTable.InputSchema(), Rows: inner.entered, Origins: batch.Origins}
		if batch.Origins != nil && inner.enteredAt != nil {
			rowTable.entered.Origins = make([]Origin, len(inner.enteredAt))
			for index, position := range inner.enteredAt {
				rowTable.entered.Origins[index] = batch.Origins[position]
			}
		}
		inner.entered, inner.enteredAt = nil, nil
	}
	return output, nil
}

// SetsAside reports whether the table keeps its entering rows for
// TakeEntered.
func (rowTable *RowTable) SetsAside() bool { return rowTable.keeps != nil }

// TakeEntered returns the rows that entered the table in its latest Step,
// those its expectations kept out aside, with their origins. It forgets
// them, so a second call returns nothing.
//
// Only a table TrackOrigins was asked for keeps them, and only if its stored
// rows are the entering ones and no later input can take one out. Then a
// rule about single rows can be decided on them once and for all, and what
// the table would have gained is the same rows. Equal ones may be added up
// there, which is why the rule looks here.
func (rowTable *RowTable) TakeEntered() RowBatch {
	entered := rowTable.entered
	rowTable.entered = RowBatch{}
	return entered
}

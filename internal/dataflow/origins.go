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
// back, by a Quarantine expectation or by an Admission. Call it after Admit
// and before the graph runs. A graph no table of which holds rows back is
// left as it is.
func (graph *Graph) TrackOrigins() {
	for _, table := range graph.tables {
		rowTable, dynamic := table.(*RowTable)
		if !dynamic {
			continue
		}
		if slices.ContainsFunc(rowTable.RowChecks(), func(rule Expectation[row.Row]) bool { return rule.Policy == Quarantine }) {
			rowTable.holds = true
		}
		if late, ok := rowTable.table.(interface{ HoldsLate() bool }); ok && late.HoldsLate() {
			rowTable.holds = true
		}
		if rowTable.holds {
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

// Holds reports whether a rule of the table can hold rows back. It is known
// once TrackOrigins was called.
func (rowTable *RowTable) Holds() bool { return rowTable.holds }

// Step implements Node. It also gives the rows the table held back their
// origins, which the rows it let through lose here.
func (rowTable *RowTable) Step(ctx context.Context, inputs []any) (any, error) {
	output, err := rowTable.RowNode.Step(ctx, inputs)
	// Both expectations and admission can leave a sparse set of rows
	// on the table until its next step, even when the step failed.
	held := rowTable.table.Quarantined()
	for index := range held {
		held[index].Row = held[index].Row.(row.Row).Clone()
	}
	if err != nil || !rowTable.holds {
		return output, err
	}
	batch, err := rowBatchOf(inputs[0])
	if err == nil {
		err = checkOrigins(batch)
	}
	if err != nil {
		return nil, err
	}
	if batch.Origins != nil {
		for index := range held {
			held[index].Origin = batch.Origins[held[index].input]
		}
	}
	return output, nil
}

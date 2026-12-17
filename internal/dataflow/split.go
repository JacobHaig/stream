package dataflow

import (
	"context"
	"fmt"
	"reflect"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Running one epoch in rounds.
//
// An epoch whose input is larger than memory goes through the graph a
// piece at a time, one round for each piece, and must end exactly where
// one Step over the whole input would. The state does: an operator folds
// one piece after another as it folds one epoch after another. The output
// takes more care, because an operator fed half an epoch may say things
// the whole epoch does not. A count of a file read in two pieces goes from
// nothing to 5, and then from 5 to 9, and nobody downstream may see the 5:
// an expectation could fail on it, and a table must never hold it.
//
// So each node is given one of these parts to play, from what it is and
// what feeds it:
//
//   - once: nothing above it is read in pieces. It runs in the first round.
//   - splitPasses: what it makes of a piece is part of what it makes of the
//     epoch, and is never taken back later. Its output goes on at once, so
//     a filter or an append-only join over a large file holds one piece.
//   - splitGathers: it takes in every piece, but only the sum of its
//     outputs is true. The sum goes on in the last round.
//   - splitWaits: it has to see its whole input in one Step. Its inputs are
//     held, and it runs in the last round.
//
// The last round has no new input. It is where everything that could only
// be known at the end moves on.

// splitMode is how a node takes part in an epoch that runs in rounds.
type splitMode uint8

const (
	splitWaits splitMode = iota // the safe answer, for a node that does not say
	splitGathers
	splitPasses
)

// splitInput says what is known about one input of a node while its epoch
// runs in rounds.
type splitInput struct {
	once       bool // all of it arrives in the first round
	appendOnly bool // it has no negative weights
}

// splitRunner is implemented by nodes that can do better than wait. split
// returns how the node runs, given its inputs, and whether its output is
// append-only. It must be right for any mix of inputs that are not once.
type splitRunner interface {
	split(inputs []splitInput) (mode splitMode, appendOnly bool)
}

// gathering is implemented by the nodes that can return splitGathers.
type gathering interface {
	gather() Gathered
}

// Gathered adds up the deltas one node or table gives over several rounds.
type Gathered interface {
	// Add takes one more delta.
	Add(delta any) error
	// Take returns the sum: each row once, with its net weight, boxed as
	// the node's own output is.
	Take() any
}

// gathered is the Gathered of a typed node.
type gathered[T comparable] struct {
	rows zset.Batch[T]
	// next is the length at which the rows are consolidated again, so that
	// what is held stays in proportion to what is left after cancelling.
	next int
}

func (held *gathered[T]) Add(delta any) error {
	batch, err := batchOf[T](delta)
	if err != nil {
		return err
	}
	held.rows = append(held.rows, batch...)
	if len(held.rows) > max(held.next, 4096) {
		held.rows = zset.Consolidate(held.rows)
		held.next = 2 * len(held.rows)
	}
	return nil
}

func (held *gathered[T]) Take() any {
	rows := zset.Consolidate(held.rows)
	held.rows, held.next = nil, 0
	return rows
}

// gatheredRows is the Gathered of a dynamic node. The sum has the schema
// of the last delta, which is the widest.
type gatheredRows struct {
	inner Gathered
	last  RowBatch
}

func (held *gatheredRows) Add(delta any) error {
	batch, err := rowBatchOf(delta)
	if err != nil {
		return err
	}
	if batch.Schema != nil {
		held.last.Schema = batch.Schema
	}
	return held.inner.Add(batch.Rows)
}

func (held *gatheredRows) Take() any {
	rows, _ := batchOf[row.Row](held.inner.Take())
	return RowBatch{Schema: held.last.Schema, Rows: rows}
}

// joined returns the batches one after another, as one batch of the same
// type. Nil batches are passed over.
func joined(batches []any) any {
	var rows reflect.Value
	var whole RowBatch
	dynamic := false
	for _, batch := range batches {
		switch piece := batch.(type) {
		case nil:
		case RowBatch:
			dynamic = true
			if piece.Schema != nil {
				whole.Schema = piece.Schema
			}
			whole.Origins = addOrigins(whole.Origins, len(whole.Rows), piece.Origins, len(piece.Rows))
			whole.Rows = append(whole.Rows, piece.Rows...)
		default:
			if !rows.IsValid() {
				// A slice with no room to spare, so that appending copies
				// instead of writing into the batch of another node.
				given := reflect.ValueOf(piece)
				rows = given.Slice3(0, given.Len(), given.Len())
				continue
			}
			rows = reflect.AppendSlice(rows, reflect.ValueOf(piece))
		}
	}
	switch {
	case dynamic:
		return whole
	case rows.IsValid():
		return rows.Interface()
	}
	return nil
}

// SplitRun is one epoch running through a graph in rounds. Start it with
// Graph.StartSplit, call Round for each piece of the input and once more
// with last set, and read Result.
//
// After an error the graph's state is undefined, as it is after Exec.
type SplitRun struct {
	graph *Graph
	given map[NodeID]bool // the nodes that do not run in this epoch
	modes []splitMode
	once  []bool
	ran   []bool // by node: it ran in the latest round
	began []bool // by node: it has run in this epoch
	last  bool
	round int

	gathered []Gathered // by node: the output so far of a node that gathers
	waiting  [][][]any  // by node, by input: the batches a waiting node has to see
	total    *Result
}

// StartSplit plans an epoch that runs in rounds. split holds the sources
// that are read in pieces.
func (graph *Graph) StartSplit(split map[NodeID]bool) *SplitRun {
	return graph.StartSplitGiven(split, nil)
}

// StartSplitGiven is StartSplit for a part of the graph, as ExecGiven is
// Exec for a part of it: the nodes in given do not run. Round takes their
// output as it takes the batches of the sources, and split names those
// whose output comes in pieces. What is given adds rows and takes none out,
// as the contents of a table do.
func (graph *Graph) StartSplitGiven(split, given map[NodeID]bool) *SplitRun {
	count := len(graph.nodes)
	run := &SplitRun{graph: graph, given: given, modes: make([]splitMode, count), once: make([]bool, count), ran: make([]bool, count),
		began: make([]bool, count), gathered: make([]Gathered, count), waiting: make([][][]any, count)}
	appendOnly := make([]bool, count)
	for _, node := range graph.nodes {
		nodeID := node.ID()
		if node.Kind() == KindSource {
			run.modes[nodeID], run.once[nodeID] = splitPasses, !split[nodeID]
			appendOnly[nodeID] = addsOnly(node)
			continue
		}
		if given[nodeID] {
			run.modes[nodeID], run.once[nodeID], appendOnly[nodeID] = splitPasses, !split[nodeID], true
			continue
		}
		inputs := make([]splitInput, len(node.Inputs()))
		run.once[nodeID] = true
		pieces := false // some input arrives over several rounds
		for index, input := range node.Inputs() {
			inputs[index] = splitInput{once: run.once[input], appendOnly: appendOnly[input]}
			run.once[nodeID] = run.once[nodeID] && run.once[input]
			pieces = pieces || (!run.once[input] && run.modes[input] == splitPasses)
		}
		if runner, ok := node.(splitRunner); ok {
			run.modes[nodeID], appendOnly[nodeID] = runner.split(inputs)
		}
		if !run.once[nodeID] && !pieces {
			run.modes[nodeID] = splitWaits // everything it waits for comes at the end anyway
		}
		switch {
		case run.once[nodeID]:
		case run.modes[nodeID] == splitWaits:
			run.waiting[nodeID] = make([][]any, len(inputs))
		case run.modes[nodeID] == splitGathers:
			run.gathered[nodeID] = node.(gathering).gather()
		}
	}
	return run
}

// Continue makes the run the second part of an epoch that began with
// another run of the same graph: what the rules of these tables measured
// goes on from there.
func (run *SplitRun) Continue(tables ...NodeID) {
	for _, nodeID := range tables {
		run.began[nodeID] = true
	}
}

// addsOnly reports whether a source promises no negative weights.
func addsOnly(node Node) bool {
	source, ok := node.(Source)
	if !ok {
		return false
	}
	promise, ok := source.Origin().(interface{ AppendOnly() bool })
	return !ok || promise.AppendOnly()
}

// AddsOnly reports, for each node, whether what it passes on never takes a
// row back.
func (graph *Graph) AddsOnly() []bool {
	adds := make([]bool, len(graph.nodes))
	for _, node := range graph.nodes {
		if node.Kind() == KindSource {
			adds[node.ID()] = addsOnly(node)
			continue
		}
		inputs := make([]splitInput, len(node.Inputs()))
		for index, input := range node.Inputs() {
			inputs[index].appendOnly = adds[input]
		}
		if runner, ok := node.(splitRunner); ok {
			_, adds[node.ID()] = runner.split(inputs)
		}
	}
	return adds
}

// Round runs one round. sources holds the batches read for it: in the first
// round those of every source that is not split, and in every round at most
// a piece of each source that is. A given node is treated as a source. The
// last round comes after the last piece, with no batches. An epoch with
// nothing to split can be one round, which is then the first and the last.
//
// The outputs in the result are what each node passed on in this round,
// so over the rounds a table's outputs are the epoch's delta in parts.
func (run *SplitRun) Round(ctx context.Context, sources map[NodeID]any, last bool) (*Result, error) {
	if run.last {
		return nil, fmt.Errorf("dataflow: %s: a round after the last one", run.graph.name)
	}
	run.last = last
	clear(run.ran)
	for _, table := range run.graph.tables {
		if run.began[table.ID()] {
			table.continueEpoch(true)
		}
	}
	var given map[NodeID]any
	if len(run.given) > 0 {
		given = make(map[NodeID]any, len(run.given))
		for nodeID := range run.given {
			given[nodeID] = sources[nodeID]
		}
	}
	result, err := run.graph.exec(ctx, sources, given, run)
	for _, table := range run.graph.tables {
		table.continueEpoch(false)
	}
	if err != nil {
		return nil, err
	}
	if run.round == 0 && last {
		run.total = result // all of the epoch, with its rows
	} else {
		run.total = SumResults(run.total, result)
	}
	run.round++
	return result, nil
}

// Ran reports whether a node ran in the latest round. What a table says
// about its latest Step (Quarantined) is about this round only if it did.
func (run *SplitRun) Ran(nodeID NodeID) bool { return run.ran[nodeID] }

// Result describes the whole epoch so far: the statistics of every round
// added up, with placeholders for the outputs (see SumResults). An epoch of
// one round keeps its outputs.
func (run *SplitRun) Result() *Result { return run.total }

// before decides whether a node runs in this round, and on what. Nodes of
// one round run at the same time, so it touches only what is the node's.
func (run *SplitRun) before(nodeID NodeID, inputs []any) (given []any, runs bool) {
	switch {
	case run.once[nodeID]:
		runs = run.round == 0
	case run.waiting[nodeID] != nil:
		for index, input := range inputs {
			if input != nil {
				run.waiting[nodeID][index] = append(run.waiting[nodeID][index], input)
			}
		}
		if runs = run.last; runs {
			inputs = make([]any, len(run.waiting[nodeID]))
			for index, held := range run.waiting[nodeID] {
				inputs[index] = joined(held)
			}
			run.waiting[nodeID] = nil
		}
	default:
		runs = true
		if node, ok := innerOf(run.graph.nodes[nodeID]).(stepsInParts); ok && run.gathered[nodeID] != nil {
			node.setPartial(!run.last)
		}
	}
	if runs {
		run.ran[nodeID], run.began[nodeID] = true, true
	}
	return inputs, runs
}

// after returns what the node passes on in this round.
func (run *SplitRun) after(nodeID NodeID, output any) (any, error) {
	held := run.gathered[nodeID]
	if held == nil {
		return output, nil
	}
	if err := held.Add(output); err != nil {
		return nil, err
	}
	if !run.last {
		return nil, nil
	}
	return held.Take(), nil
}

// allAppendOnly reports whether no input has negative weights.
func allAppendOnly(inputs []splitInput) bool {
	for _, input := range inputs {
		if !input.appendOnly {
			return false
		}
	}
	return true
}

// A node that treats each row on its own passes every piece on.

func (node *FilterNode[T]) split(inputs []splitInput) (splitMode, bool) {
	return splitPasses, allAppendOnly(inputs)
}

func (node *MapNode[T, U]) split(inputs []splitInput) (splitMode, bool) {
	return splitPasses, allAppendOnly(inputs)
}

func (node *FlatMapNode[T, U]) split(inputs []splitInput) (splitMode, bool) {
	return splitPasses, allAppendOnly(inputs)
}

func (node *UnionNode[T]) split(inputs []splitInput) (splitMode, bool) {
	return splitPasses, allAppendOnly(inputs)
}

func (node *RowUnionByName) split(inputs []splitInput) (splitMode, bool) {
	return splitPasses, allAppendOnly(inputs)
}

// A group's row changes with every piece that holds a row of the group.
func (node *GroupNode[T, K, A, R, O]) split([]splitInput) (splitMode, bool) {
	return splitGathers, false
}

func (node *GroupNode[T, K, A, R, O]) gather() Gathered { return &gathered[O]{} }

// The first row of a key is the first of the epoch in whatever pieces it
// comes, as long as no row is taken out again. With removals the row a key
// ends on depends on where the steps end, so it has to be one Step.
func (node *DistinctNode[T, K]) split(inputs []splitInput) (splitMode, bool) {
	if allAppendOnly(inputs) {
		return splitPasses, true
	}
	return splitWaits, false
}

// A pair of an inner join is never taken back when one side is complete
// from the first round, or when neither side takes rows out. An unmatched
// row of an outer join is true only once the other side is complete.
func (node *JoinNode[L, R, K, O]) split(inputs []splitInput) (splitMode, bool) {
	left, right := inputs[0], inputs[1]
	switch node.mode {
	case InnerJoin:
		if added := allAppendOnly(inputs); added || left.once || right.once {
			return splitPasses, added
		}
	case LeftJoin:
		if right.once {
			return splitPasses, false
		}
	}
	return splitGathers, false
}

func (node *JoinNode[L, R, K, O]) gather() Gathered { return &gathered[O]{} }

// A left row joins the right side as the epoch leaves it.
func (node *LookupJoinNode[L, R, K, O]) split(inputs []splitInput) (splitMode, bool) {
	if inputs[1].once {
		return splitPasses, allAppendOnly(inputs)
	}
	return splitWaits, allAppendOnly(inputs)
}

// Whether a left row has a match is settled once the right side is, and
// for a semi-join a match that only ever gains rows is never lost.
func (node *SemiJoinNode[T, U, K]) split(inputs []splitInput) (splitMode, bool) {
	added := !node.anti && allAppendOnly(inputs)
	if added || inputs[1].once {
		return splitPasses, added
	}
	return splitGathers, false
}

func (node *SemiJoinNode[T, U, K]) gather() Gathered { return &gathered[T]{} }

// A table that stores its input as it is passes it on; an AUTO CDC table
// may replace a key's row several times in one epoch.
func (node *TableNode[I, O]) split(inputs []splitInput) (splitMode, bool) {
	if node.stage.stateful() {
		return splitGathers, false
	}
	return splitPasses, allAppendOnly(inputs)
}

func (node *TableNode[I, O]) gather() Gathered { return &gathered[O]{} }

// Gather implements Table.
func (node *TableNode[I, O]) Gather() Gathered { return node.gather() }

// A dynamic node does as the node inside it.

func (node *RowNode) split(inputs []splitInput) (splitMode, bool) {
	if runner, ok := node.inner.(splitRunner); ok {
		return runner.split(inputs)
	}
	return splitWaits, false
}

func (node *RowNode) gather() Gathered {
	return &gatheredRows{inner: node.inner.(gathering).gather()}
}

// Gather implements Table.
func (rowTable *RowTable) Gather() Gathered { return rowTable.gather() }

// continueEpoch tells a table whether its next Step is a further part of the
// epoch of the Step before it. The counts of its rules then go on from
// there. The rows it holds back are those of one Step either way.
func (rowTable *RowTable) continueEpoch(continues bool) { rowTable.table.continueEpoch(continues) }

func (node *TableNode[I, O]) continueEpoch(continues bool) {
	node.continues = continues
	if node.gates != nil {
		node.gates.continues = continues
	}
}

// GatherRows returns an empty sum of RowBatch deltas.
func GatherRows() Gathered { return &gatheredRows{inner: &gathered[row.Row]{}} }

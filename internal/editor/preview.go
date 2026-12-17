package editor

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/plan"
)

// PreviewBudget bounds what a preview reads and shows. A preview is a
// button, not something that runs while a person types, so the budget can
// be generous without competing with validation.
type PreviewBudget struct {
	Rows     int
	Files    int
	MaxBytes int64
	// Show is how many rows the step being looked at lists. The rest of
	// the steps are sampled more thinly, because they are counts on a
	// canvas rather than a table a person reads.
	Show int
}

// DefaultPreviewBudget is the budget §8 names.
var DefaultPreviewBudget = PreviewBudget{Rows: 2000, Files: 8, MaxBytes: 8 << 20, Show: 50}

// PreviewNode runs the steps up to a node over a bounded sample of the
// real sources and reports what every step did to the rows. It writes
// nothing: the document is copied with its sources capped, the copy is
// compiled into a throwaway graph, and one epoch is computed in memory and
// dropped.
//
// The answer is the inspector's report, which is the one shape the
// dashboard draws rows in. A draft on the canvas and a pipeline that is
// running therefore fill the same panel, and both say what the rows cost:
// the weights are there, and nothing was written.
func PreviewNode(ctx context.Context, document *Document, nodeID string, options Options, budget PreviewBudget) (*inspect.Report, error) {
	if budget.Rows <= 0 {
		budget = DefaultPreviewBudget
	}
	if budget.Files <= 0 {
		budget.Files = DefaultPreviewBudget.Files
	}
	if budget.Show <= 0 {
		budget.Show = DefaultPreviewBudget.Show
	}
	if err := document.checkGraph(); err != nil {
		return nil, err
	}
	target := document.Lookup(nodeID)
	if target == nil {
		return nil, fmt.Errorf("no step %s", nodeID)
	}
	sample := document.bounded(budget)
	order, err := sample.Order()
	if err != nil {
		return nil, err
	}
	needed := sample.ancestorsOf(nodeID)
	wanted := map[string]bool{}
	for _, nodeID := range order {
		if needed[nodeID] {
			wanted[nodeID] = true
		}
	}
	generated, err := sample.Generate(Expanded, wanted)
	if err != nil {
		return nil, err
	}
	ctx = options.readContext(ctx)
	logical, err := options.plan(pipelineName(sample), generated)
	if err != nil {
		return nil, err
	}
	focus, err := focusNode(ctx, logical, nodeID)
	if err != nil {
		return nil, err
	}
	return inspect.Preview(ctx, logical, inspect.Options{Focus: focus, Budget: inspect.Budget{
		Rows: budget.Rows, Bytes: budget.MaxBytes, Sample: budget.Show, Focus: budget.Show}})
}

// focusNode is the operator a step of the document became. A step is a
// table in the generated SQL, so the step's own id names it.
func focusNode(ctx context.Context, logical *plan.Pipeline, nodeID string) (int, error) {
	nodes, err := inspect.Graph(ctx, logical)
	if err != nil {
		return -1, err
	}
	for _, node := range nodes {
		if node.Table == nodeID {
			return node.Node, nil
		}
	}
	return -1, errors.New("this step produced no rows to show")
}

// bounded returns a copy of the document whose file sources read at most
// the budget's files. The copy is what preview compiles, so nothing it
// does can change what the real pipeline reads.
func (document *Document) bounded(budget PreviewBudget) *Document {
	copied := &Document{SchemaVersion: document.SchemaVersion, Pipeline: document.Pipeline, Edges: document.Edges}
	for _, node := range document.Nodes {
		fields := make(map[string]string, len(node.Fields)+1)
		for name, value := range node.Fields {
			fields[name] = value
		}
		if node.Kind == "read_files" {
			// Never hide a malformed limit or increase a smaller one.
			current, err := strconv.ParseUint(fields["max_files"], 10, 63)
			if fields["max_files"] == "" || err == nil && (current == 0 || current > uint64(budget.Files)) {
				fields["max_files"] = strconv.Itoa(budget.Files)
			}
		}
		copied.Nodes = append(copied.Nodes, &Node{NodeID: node.NodeID, Kind: node.Kind, Position: node.Position, Fields: fields})
	}
	return copied
}

// ancestorsOf returns the node and everything it reads, directly or not.
func (document *Document) ancestorsOf(nodeID string) map[string]bool {
	wired := document.inputsOf()
	found := map[string]bool{}
	var walk func(string)
	walk = func(here string) {
		if found[here] {
			return
		}
		found[here] = true
		for _, upstream := range wired[here] {
			if upstream != "" {
				walk(upstream)
			}
		}
	}
	walk(nodeID)
	return found
}

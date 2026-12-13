package editor

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	stream "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// PreviewBudget bounds what a preview reads and shows. A preview is a
// button, not something that runs while a person types, so the budget can
// be generous without competing with validation.
type PreviewBudget struct {
	Rows     int
	Files    int
	MaxBytes int64
}

// DefaultPreviewBudget is the budget §8 names.
var DefaultPreviewBudget = PreviewBudget{Rows: 2000, Files: 8, MaxBytes: 8 << 20}

// Preview is the rows a node produces over a bounded sample.
type Preview struct {
	Node string `json:"node"`
	// Over says what the sample was, so that a total over a sample is
	// never shown as if it were the whole answer.
	Over    string     `json:"over"`
	Columns []Column   `json:"columns"`
	Rows    [][]string `json:"rows"`
	// Truncated is set when the budget cut the rows off.
	Truncated bool `json:"truncated"`
}

// PreviewNode runs one epoch of the steps up to a node and returns its
// rows. It writes nothing: the pipeline is a copy whose tables are given a
// scratch location, the sources are capped, and the rows are read out of
// the epoch's result in memory.
func PreviewNode(ctx context.Context, document *Document, nodeID string, options Options, budget PreviewBudget) (*Preview, error) {
	if budget.Rows <= 0 {
		budget = DefaultPreviewBudget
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
	pipeline := stream.NewPipeline(pipelineName(sample), stream.Storage(options.Storage))
	for _, file := range generated.Files {
		pipeline.SQLFile(file.Name, file.Text)
	}
	logical, err := pipeline.Plan()
	if err != nil {
		return nil, err
	}
	program, err := plan.Compile(ctx, logical)
	if err != nil {
		return nil, err
	}
	graph := program.NewGraph()
	batches := map[dataflow.NodeID]any{}
	var files int
	for _, source := range graph.Sources() {
		upto, err := source.Latest(ctx, nil)
		if err != nil {
			return nil, err
		}
		batch, err := source.Read(ctx, nil, upto)
		if err != nil {
			return nil, err
		}
		batches[source.ID()] = batch
		files++
	}
	result, err := graph.Exec(ctx, batches)
	if err != nil {
		return nil, err
	}
	var table dataflow.Table
	for _, candidate := range graph.Tables() {
		if candidate.Name() == nodeID {
			table = candidate
		}
	}
	if table == nil {
		return nil, errors.New("this step produced no rows to show")
	}
	batch, _ := result.Output(table.ID()).(dataflow.RowBatch)
	preview := &Preview{Node: nodeID, Columns: columnsOf(batch.Schema), Rows: [][]string{},
		Over: "a sample of at most " + strconv.Itoa(budget.Files) + " files and " + strconv.Itoa(budget.Rows) + " rows"}
	for _, change := range batch.Rows {
		if change.Weight <= 0 {
			continue
		}
		if len(preview.Rows) >= budget.Rows {
			preview.Truncated = true
			break
		}
		preview.Rows = append(preview.Rows, rowText(change.Row, batch.Schema))
	}
	return preview, nil
}

func rowText(values row.Row, schema *row.Schema) []string {
	count := values.Len()
	if schema != nil && schema.Len() < count {
		count = schema.Len()
	}
	out := make([]string, count)
	for index := range count {
		out[index] = values.Get(index).String()
	}
	return out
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
			fields["max_files"] = strconv.Itoa(budget.Files)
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

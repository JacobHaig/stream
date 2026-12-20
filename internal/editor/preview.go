package editor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/uhstray-io/stream/inspect"
	"github.com/uhstray-io/stream/plan"
)

// PreviewBudget bounds what a preview reads and shows. The editor uses
// a smaller input budget for automatic samples than for explicit reads.
type PreviewBudget struct {
	Rows     int
	Files    int
	MaxBytes int64
	// Show caps the displayed rows of the focused step and each input.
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
		budget.Rows = DefaultPreviewBudget.Rows
	}
	if budget.MaxBytes <= 0 {
		budget.MaxBytes = DefaultPreviewBudget.MaxBytes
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
	// Exclude unrelated branches before ordering and checking fields.
	// Even a cycle elsewhere must not prevent inspecting this input.
	wanted := document.ancestorsOf(nodeID)
	sample := document.bounded(budget)
	sample.Nodes = slices.DeleteFunc(sample.Nodes, func(node *Node) bool { return !wanted[node.NodeID] })
	sample.Edges = slices.DeleteFunc(slices.Clone(sample.Edges), func(edge Edge) bool { return !wanted[edge.ToNode] })
	generated, err := sample.Generate(Expanded, nil)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, inspect.DefaultBudget.Timeout)
	defer cancel()
	ctx, sources, err := previewContext(options.readContext(ctx), sample, budget, options.Shared)
	if err != nil {
		return nil, err
	}
	logical, err := options.plan(pipelineName(sample), generated)
	if err != nil {
		return nil, err
	}
	focus, err := focusNode(ctx, logical, generated.Tables[nodeID])
	if err != nil {
		return nil, err
	}
	report, err := inspect.Preview(ctx, logical, inspect.Options{Focus: focus, Budget: inspect.Budget{
		Rows: budget.Rows, Bytes: budget.MaxBytes, Sample: budget.Show, Focus: budget.Show}})
	if err != nil {
		return nil, err
	}
	for index := range report.Sources {
		read := &report.Sources[index]
		if read.Error != "" {
			return nil, fmt.Errorf("preview of %s: %s", read.Name, read.Error)
		}
		// Account for the schema sample too, even when the row limit
		// stopped execution partway through the first file.
		origin := report.Step(read.Node)
		if origin == nil {
			continue
		}
		node := sample.Lookup(origin.Table)
		if node == nil {
			continue
		}
		if read.Contents {
			if source := sources.tables[node.Field("location")]; source != nil {
				read.Bytes = source.bytes
			}
			continue
		}
		if source := sources.folders[node.Field("folder")]; source != nil {
			read.Files = len(source.files)
			read.Bytes = 0
			for _, file := range source.files {
				read.Bytes += file.Size
			}
			if source.truncated {
				read.Truncated = true
				report.Warnings = append(report.Warnings, "The file or byte limit stopped the preview before the next file.")
			}
		}
	}
	// The inspector compares only this step and its direct inputs. Keep
	// counts elsewhere without sending another row set per ancestor.
	focused := report.Step(report.Focus)
	for index := range report.Steps {
		step := &report.Steps[index]
		if step != focused {
			step.Profiles = nil
			if !slices.Contains(focused.Inputs, step.Node) {
				step.Sample = nil
			}
		}
	}
	return report, nil
}

// focusNode is the operator a step of the document became. A step is a
// table in the generated SQL: the step's own id names it, or for a SQL
// statement step the name the statement gives it.
func focusNode(ctx context.Context, logical *plan.Pipeline, table string) (int, error) {
	nodes, err := inspect.Graph(ctx, logical)
	if err != nil {
		return -1, err
	}
	for _, node := range nodes {
		if table != "" && node.Table == table {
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

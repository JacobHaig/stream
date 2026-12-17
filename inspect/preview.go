package inspect

import (
	"context"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Budget bounds what a preview reads, how long it may take, and how much it
// reports. A zero field takes its default.
type Budget struct {
	// Rows is the most changes the preview reads from each source, and the
	// most it profiles at any one step. Default 2000.
	Rows int `json:"rows"`
	// Bytes is the most a source may read. Default 8 MiB.
	Bytes int64 `json:"bytes"`
	// Timeout is how long the whole preview may take, reading included.
	// Default 15s.
	Timeout time.Duration `json:"-"`
	// TimeoutMS reports Timeout in the JSON.
	TimeoutMS int64 `json:"timeout_ms"`
	// Sample is how many output rows every step shows. Default 10.
	Sample int `json:"sample"`
	// Focus is how many rows the focused step shows side by side, and how
	// many of its dropped rows it lists. Default 50.
	Focus int `json:"focus"`
	// Columns is the most columns profiled at one step. Default 64.
	Columns int `json:"columns"`
}

// DefaultBudget is the budget of a preview that asks for none.
var DefaultBudget = Budget{Rows: 2000, Bytes: 8 << 20, Timeout: 15 * time.Second, Sample: 10, Focus: 50, Columns: 64}

func (budget Budget) orDefault() Budget {
	if budget.Rows <= 0 {
		budget.Rows = DefaultBudget.Rows
	}
	if budget.Bytes <= 0 {
		budget.Bytes = DefaultBudget.Bytes
	}
	if budget.Timeout <= 0 {
		budget.Timeout = DefaultBudget.Timeout
	}
	if budget.Sample <= 0 {
		budget.Sample = DefaultBudget.Sample
	}
	if budget.Focus <= 0 {
		budget.Focus = DefaultBudget.Focus
	}
	if budget.Columns <= 0 {
		budget.Columns = DefaultBudget.Columns
	}
	budget.TimeoutMS = budget.Timeout.Milliseconds()
	return budget
}

// Options change what Preview computes.
type Options struct {
	Budget Budget
	// Focus is the node the report describes in full: its rows side by
	// side with the rows that went in, its dropped rows and why each was
	// dropped. A node that is not in the graph, such as -1, focuses the
	// last table instead.
	Focus int
}

// SourceRead is what the preview read from one source.
type SourceRead struct {
	Name string `json:"name"`
	Node int    `json:"node"`
	Rows int    `json:"rows"`
	// Files and Bytes are what the read cost, 0 when the source cannot
	// say.
	Files int   `json:"files,omitempty"`
	Bytes int64 `json:"bytes,omitempty"`
	// Truncated says the source holds more data than the budget allowed,
	// so every count below it is over a prefix, not over everything.
	Truncated bool `json:"truncated"`
	// Contents says the preview read the current rows of a table rather
	// than its change feed.
	Contents bool `json:"contents,omitempty"`
	// Spans say which file each run of changes came from.
	Spans []plan.Span `json:"spans,omitempty"`
	Error string      `json:"error,omitempty"`
}

// Step is what one node of the graph did to the preview's rows.
type Step struct {
	Node     int    `json:"node"`
	Label    string `json:"label"`
	Kind     string `json:"kind"`
	Operator string `json:"op,omitempty"`
	Detail   string `json:"detail,omitempty"`
	// Table is the table whose computation this node is part of.
	Table  string `json:"table,omitempty"`
	Inputs []int  `json:"inputs"`
	// RowsIn is the changes the node read, RowsOut the changes it wrote
	// and Dropped how many input changes did not reach the output.
	RowsIn  int `json:"rows_in"`
	RowsOut int `json:"rows_out"`
	Dropped int `json:"dropped"`
	// Added and Removed sum the positive and the negative weights of the
	// output (Removed is positive).
	Added      int64 `json:"added"`
	Removed    int64 `json:"removed"`
	DurationUS int64 `json:"duration_us"`
	Align      Align `json:"align"`
	// Columns is the output schema.
	Columns []Column `json:"columns"`
	// Sample is a small sample of the output, for every step.
	Sample *Sample `json:"sample,omitempty"`
	// Profiles describes each output column over the rows this step
	// produced, or over a sample of them when there were more than the
	// budget allows.
	Profiles []Profile `json:"profiles,omitempty"`
	// ProfileRows is how many rows the profiles saw, which is less than
	// RowsOut when the step produced more than the budget profiles.
	ProfileRows int `json:"profile_rows"`
	// ColumnDiff compares the output schema with the first input's.
	ColumnDiff []ColumnDiff `json:"column_diff,omitempty"`
	// Pairing and DroppedRows are filled for the focused step only.
	Pairing     *Pairing  `json:"pairing,omitempty"`
	DroppedRows []PairRow `json:"dropped_rows,omitempty"`
}

// Report is what a preview computed: nothing was written to a table, a
// checkpoint or a sink.
type Report struct {
	Pipeline string       `json:"pipeline"`
	TookMS   int64        `json:"took_ms"`
	Budget   Budget       `json:"budget"`
	Sources  []SourceRead `json:"sources"`
	// Steps describes every node, in the order the graph runs them, which
	// is a topological order.
	Steps []Step `json:"steps"`
	// Focus is the node Steps describes in full.
	Focus int `json:"focus"`
	// Warnings are things a reader must know before trusting the numbers.
	Warnings []string `json:"warnings,omitempty"`
	// WroteAnything is always false, and is on the wire so that a reader
	// does not have to take it on trust: a preview computes and throws the
	// result away. It is the same promise the rows responses carry.
	WroteAnything bool `json:"wrote_anything"`
}

// Step returns the step of a node, or nil.
func (report *Report) Step(node int) *Step {
	for index := range report.Steps {
		if report.Steps[index].Node == node {
			return &report.Steps[index]
		}
	}
	return nil
}

// Preview runs a draft pipeline over a bounded prefix of its real sources
// and reports what every step did to the rows.
//
// It compiles the pipeline, builds a graph with fresh operator state, reads
// at most the budget from each source starting at the source's beginning,
// and runs exactly one epoch. Nothing is committed: no table is written, no
// checkpoint is saved and no extra sink is called, because a preview only
// calls Graph.Exec, which computes deltas and never stores them.
//
// The sample is chosen by position (see Pick) and the read always starts at
// the beginning, so the same data gives the same report, whatever the
// number of cores.
//
// A contract that drops or quarantines rows does so here too, in the same
// graph a run uses. One that fails the epoch gives a warning and not an
// error: the preview sees only the beginning of the data, and a row of a view
// may be another one by its end.
//
// A table a draft reads from another pipeline is read as its current
// contents, up to the budget, and the report says so (SourceRead.Contents).
func Preview(ctx context.Context, pipeline *plan.Pipeline, opts Options) (*Report, error) {
	if pipeline == nil {
		return nil, fmt.Errorf("inspect: no pipeline to preview")
	}
	budget := opts.Budget.orDefault()
	started := time.Now()
	ctx, cancel := context.WithTimeout(ctx, budget.Timeout)
	defer cancel()

	program, err := plan.Compile(ctx, pipeline)
	if err != nil {
		return nil, err
	}
	graph := program.NewGraph()
	report := &Report{Pipeline: pipeline.Name, Budget: budget, Sources: []SourceRead{}, Steps: []Step{}, WroteAnything: false}

	batches := map[dataflow.NodeID]any{}
	locators := make([]Locator, graph.Len())
	for _, source := range graph.Sources() {
		read := SourceRead{Name: source.Name(), Node: int(source.ID())}
		result, contents, err := readSource(ctx, source, budget)
		if err != nil {
			read.Error = err.Error()
			report.Sources = append(report.Sources, read)
			report.Warnings = append(report.Warnings,
				fmt.Sprintf("source %s could not be read: %v", source.Name(), err))
			continue
		}
		read.Rows, read.Files, read.Bytes = len(result.Batch.Rows), result.Files, result.Bytes
		read.Truncated, read.Contents, read.Spans = result.Truncated, contents, result.Spans
		if read.Truncated {
			report.Warnings = append(report.Warnings,
				fmt.Sprintf("source %s holds more than the preview budget: every count is over the first %d rows",
					source.Name(), read.Rows))
		}
		batches[source.ID()] = result.Batch
		locators[source.ID()] = spanLocator(source.Name(), result.Spans)
		report.Sources = append(report.Sources, read)
	}

	result, err := graph.Exec(ctx, batches)
	if err != nil {
		return nil, fmt.Errorf("inspect: preview of %s: %w", pipeline.Name, err)
	}

	details := explainByNode(program)
	report.Focus = focusNode(graph, opts.Focus)
	for _, node := range graph.Nodes() {
		step := describe(node, details[int(node.ID())], result, locators, budget, int(node.ID()) == report.Focus)
		report.Steps = append(report.Steps, step)
	}
	report.Warnings = append(report.Warnings, contractWarnings(program, graph, result)...)
	if aggregated(report.Steps) {
		report.Warnings = append(report.Warnings,
			"this pipeline aggregates: counts and sums below are over the sample, not over all the data")
	}
	report.TookMS = time.Since(started).Milliseconds()
	return report, nil
}

// readSource reads a bounded prefix of a source node's data. contents is
// true when the source is another table and the preview read its current
// rows instead of its change feed.
func readSource(ctx context.Context, source dataflow.Source, budget Budget) (plan.SampleResult, bool, error) {
	origin := source.Origin()
	if located, ok := origin.(interface{ TableLocation() string }); ok {
		if _, isSampler := origin.(plan.SampleSource); !isSampler {
			snapshot, err := table.Read(ctx, located.TableLocation(), table.Limit(budget.Rows))
			if err != nil {
				return plan.SampleResult{}, true, err
			}
			return plan.SampleResult{Batch: dataflow.RowBatch{Schema: snapshot.Schema, Rows: snapshot.Rows},
				Truncated: len(snapshot.Rows) >= budget.Rows}, true, nil
		}
	}
	src, ok := origin.(plan.Source)
	if !ok {
		return plan.SampleResult{}, false, fmt.Errorf("the preview cannot read this source (%T)", origin)
	}
	sample, err := plan.ReadSample(ctx, src, budget.Rows, budget.Bytes)
	return sample, false, err
}

// spanLocator turns a source's read spans into a Locator over its batch.
func spanLocator(name string, spans []plan.Span) Locator {
	return func(position int) *Origin {
		origin := &Origin{Source: name}
		for _, span := range spans {
			if position >= span.Start && position < span.End {
				origin.File = span.Name
				if span.FirstLine > 0 {
					origin.Line = span.FirstLine + int64(position-span.Start)
				}
				break
			}
		}
		return origin
	}
}

// explainByNode maps each dataflow node to the plan operator that built it,
// with the table whose computation it belongs to. A node that several
// tables read (one table scanning another) belongs to the table that
// computes it, which comes first in topological order.
type nodeDetail struct {
	operator, detail, table string
	rules                   []Rule
}

func explainByNode(program *plan.Program) map[int]nodeDetail {
	out := map[int]nodeDetail{}
	var walk func(explain *plan.Explain, table string)
	walk = func(explain *plan.Explain, table string) {
		if explain == nil {
			return
		}
		if _, seen := out[explain.NodeID]; !seen && explain.NodeID >= 0 {
			out[explain.NodeID] = nodeDetail{operator: explain.Op, detail: explain.Detail, table: table, rules: rulesOf(explain.Checks())}
		}
		for _, child := range explain.Children {
			walk(child, table)
		}
	}
	for _, info := range program.Tables() {
		walk(info.Explain, info.Name)
	}
	return out
}

// focusNode returns the node a report describes in full: the one asked for
// when the graph has it, else the last table, else the last node.
func focusNode(graph *dataflow.Graph, asked int) int {
	if asked >= 0 && asked < graph.Len() {
		return asked
	}
	tables := graph.Tables()
	if len(tables) > 0 {
		return int(tables[len(tables)-1].ID())
	}
	return graph.Len() - 1
}

// aggregated reports whether any step groups rows, which makes every count
// below it a count over the sample.
func aggregated(steps []Step) bool {
	for _, step := range steps {
		switch step.Operator {
		case "aggregate", "distinct":
			return true
		}
	}
	return false
}

// describe builds the report of one node.
func describe(node dataflow.Node, detail nodeDetail, result *dataflow.Result, locators []Locator, budget Budget, focused bool) Step {
	nodeID := int(node.ID())
	stats := result.Stats(node.ID())
	outSchema, outRows := RowsOf(result.Output(node.ID()))
	step := Step{Node: nodeID, Label: node.Label(), Kind: node.Kind().String(), Operator: detail.operator, Detail: detail.detail,
		Table: detail.table, Inputs: []int{}, RowsIn: stats.RowsIn, RowsOut: len(outRows),
		DurationUS: stats.Duration.Microseconds(), Align: AlignNone, Columns: columnsOf(outSchema)}
	for _, input := range node.Inputs() {
		step.Inputs = append(step.Inputs, int(input))
	}
	for _, change := range outRows {
		if change.Weight > 0 {
			step.Added += change.Weight
		} else {
			step.Removed -= change.Weight
		}
	}

	var inSchema *row.Schema
	var inRows zset.Batch[row.Row]
	if len(node.Inputs()) > 0 {
		inSchema, inRows = RowsOf(result.Output(node.Inputs()[0]))
	}
	var dropped []int
	if node.Kind() != dataflow.KindSource && len(node.Inputs()) == 1 {
		step.Align, dropped = alignRows(inRows, outRows)
		step.Dropped = len(dropped)
		step.ColumnDiff = diffSchemas(inSchema, outSchema)
	}
	// A source node already has the locator its read spans gave it; every
	// other node carries its input's origins through where it can.
	if node.Kind() != dataflow.KindSource {
		locators[nodeID] = forward(step.Align, locators, node, inRows, dropped)
	}

	sample := SampleRows(outSchema, outRows, budget.Sample, locators[nodeID])
	step.Sample = &sample
	profiled := outRows
	if len(profiled) > budget.Rows {
		picked := Pick(len(profiled), budget.Rows)
		taken := make(zset.Batch[row.Row], len(picked))
		for index, position := range picked {
			taken[index] = profiled[position]
		}
		profiled = taken
	}
	step.ProfileRows = len(profiled)
	step.Profiles = Profiles(outSchema, profiled, budget.Columns)

	if focused && len(node.Inputs()) == 1 {
		inLocator := locators[node.Inputs()[0]]
		pairing := pairRows(inSchema, outSchema, inRows, outRows, budget.Focus, detail.rules, inLocator)
		step.Pairing = &pairing
		step.DroppedRows = droppedPairs(inSchema, inRows, outRows, budget.Focus, detail.rules, inLocator)
	}
	return step
}

// forward returns the Locator of a node's output: a step that keeps its
// rows one for one, or keeps a subset of them, carries the origins of its
// input through, so a row at the end of a chain still names the file and
// the line it was read from. Any other step ends the chain.
func forward(align Align, locators []Locator, node dataflow.Node, inRows zset.Batch[row.Row], dropped []int) Locator {
	if len(node.Inputs()) != 1 {
		return nil
	}
	inLocator := locators[node.Inputs()[0]]
	if inLocator == nil {
		return nil
	}
	switch align {
	case AlignRow:
		return inLocator
	case AlignKeep:
		back := make([]int, 0, len(inRows)-len(dropped))
		isDropped := make([]bool, len(inRows))
		for _, position := range dropped {
			isDropped[position] = true
		}
		for position := range inRows {
			if !isDropped[position] {
				back = append(back, position)
			}
		}
		return func(position int) *Origin {
			if position < 0 || position >= len(back) {
				return nil
			}
			return inLocator(back[position])
		}
	}
	return nil
}

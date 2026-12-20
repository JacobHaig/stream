package editor

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/sql/token"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// The severities a problem can have (§6).
const (
	SeverityError   = "error"
	SeverityWarning = "warning"
	SeverityInfo    = "info"
)

// The phases a problem comes from (§6).
const (
	PhaseDocument = "document"
	PhaseParse    = "parse"
	PhaseBind     = "bind"
)

// The states a node can be in.
const (
	// StateOK: the node compiled and its columns are known.
	StateOK = "ok"
	// StateError: this node is the one that is wrong.
	StateError = "error"
	// StateBlocked: a node upstream of it is wrong, so it was not checked.
	// It is never an error of its own, which is what keeps one mistake
	// from painting the whole canvas red.
	StateBlocked = "blocked"
	// StateWaiting: its input has no columns yet, such as an empty landing
	// folder. Waiting is not failing.
	StateWaiting = "waiting"
	// StateUnfinished: a required field is empty, or nothing is connected.
	StateUnfinished = "unfinished"
)

// Column is one column reaching or leaving a node.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// Problem is one thing wrong, located at a node and, where it can be, at a
// field and a span inside that field's text.
type Problem struct {
	Severity   string `json:"severity"`
	Phase      string `json:"phase"`
	Node       string `json:"node"`
	Field      string `json:"field,omitempty"`
	Span       []int  `json:"span,omitempty"`
	Message    string `json:"message"`
	Suggestion string `json:"suggestion,omitempty"`
	Column     string `json:"column,omitempty"`
	Input      string `json:"input,omitempty"`
	InputEmpty bool   `json:"input_empty,omitempty"`
}

// NodeResult is what validation found out about one node.
type NodeResult struct {
	// Operator identifies the output in this validation's expanded graph.
	// A compact runtime definition has a different set of operators.
	Operator     *int     `json:"operator,omitempty"`
	State        string   `json:"state"`
	Columns      []Column `json:"columns"`
	InputColumns []Column `json:"input_columns"`
	BlockedBy    string   `json:"blocked_by,omitempty"`
	// FieldTypes is the type an expression field works out to, by field
	// name, so a person sees what they are building as they type it.
	FieldTypes map[string]string `json:"field_types,omitempty"`
}

// fieldTypes says what each expression field of a node worked out to,
// read off the schema the planner gave the node. The planner is the only
// thing that knows; the editor never works a type out for itself.
func fieldTypes(node *Node, result *NodeResult) map[string]string {
	if result.State != StateOK {
		return nil
	}
	switch node.Kind {
	case "filter":
		return map[string]string{"condition": "boolean"}
	case "fill_missing":
		for _, column := range result.Columns {
			if column.Name == node.Field("column") {
				return map[string]string{"value": column.Type}
			}
		}
	case "with_column":
		for _, column := range result.Columns {
			if column.Name == node.Field("name") {
				return map[string]string{"expression": column.Type}
			}
		}
	case "join":
		return map[string]string{"on": "boolean"}
	}
	return nil
}

// Result is one validation round.
type Result struct {
	Generation int                    `json:"generation"`
	TookMs     float64                `json:"took_ms"`
	Nodes      map[string]*NodeResult `json:"nodes"`
	Problems   []Problem              `json:"problems"`
	// SQL is the compact SQL the document would be saved as, when it is
	// complete enough to write. The editor shows it beside the canvas, so
	// a person who knows SQL can always see what the picture means.
	SQL string `json:"sql"`
}

// Validate compiles the document with the real planner and returns the
// columns of every node and every problem, each located at the node,
// field and span it belongs to.
//
// It compiles the expanded shape: every node is its own table, named after
// the node. That is why a schema and an error need no guessing about which
// operator came from which step.
func Validate(ctx context.Context, document *Document, options Options) *Result {
	started := time.Now()
	// Every list is empty rather than nil: a front end that reads this
	// JSON should never have to tell "no problems" from "null".
	result := &Result{Nodes: map[string]*NodeResult{}, Problems: []Problem{}}
	if err := document.checkIDs(); err != nil {
		result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument, Message: err.Error()})
		result.TookMs = msSince(started)
		return result
	}
	for _, node := range document.Nodes {
		result.Nodes[node.NodeID] = &NodeResult{State: StateOK, Columns: []Column{}, InputColumns: []Column{}}
	}

	document.check(result)
	order, cycles := document.orderAndCycles()
	for _, nodeID := range cycles {
		result.fail(&DocumentError{Node: nodeID, Message: "this step feeds itself in a circle"})
	}
	for _, problem := range document.edgeErrors() {
		result.fail(problem)
	}

	// The SQL binder can fail before the planner sees other errors.
	// Remove each reported branch and retry as long as the graph shrinks.
	// Reuse each expanded source's schema within this validation only.
	ctx = options.readContext(ctx)
	schemas := map[string]*row.Schema{}
	cache := plan.SourceSchema(func(ctx context.Context, source plan.Source) (*row.Schema, error) {
		if schema := schemas[source.Name()]; schema != nil {
			return schema, nil
		}
		schema, err := source.Schema(ctx)
		if err == nil {
			schemas[source.Name()] = schema
		}
		return schema, err
	})
	wired := document.inputsOf()
	previous := len(document.Nodes) + 1
	for {
		active := document.healthy(order, wired, result)
		if len(active.Nodes) == 0 || len(active.Nodes) >= previous {
			break
		}
		previous = len(active.Nodes)
		generated, err := active.Generate(Expanded, nil)
		if err != nil {
			result.fail(err)
			break
		}
		logical, planErr := options.plan(pipelineName(document), generated)
		var program *plan.Program
		var compileErr error
		if planErr == nil {
			program, compileErr = plan.Compile(ctx, logical, cache)
		}
		if program != nil {
			for _, info := range program.Tables() {
				// A step's table is named after the step. A SQL statement
				// step's table has its own name, and so has the copy of an
				// output that SQL written by a person reads by name.
				for _, nodeID := range slices.Sorted(maps.Keys(generated.Tables)) {
					state := result.Nodes[nodeID]
					if generated.Tables[nodeID] != info.Name || state == nil {
						continue
					}
					state.Columns = columnsOf(info.Schema)
					operator := info.Explain.NodeID
					state.Operator = &operator
					if len(state.Columns) == 0 {
						state.State = StateWaiting
					}
				}
			}
			break
		}
		for _, problem := range locate(generated, planErr, compileErr) {
			state := result.Nodes[problem.Node]
			if state != nil {
				state.State = StateError
				if problem.Severity == SeverityInfo {
					state.State = StateWaiting
				}
				if kind := Kinds[document.Lookup(problem.Node).Kind]; problem.Field == "" && kind.Group == GroupSource {
					problem.Field = kind.Fields[0].Name
				} else if problem.Field == "" {
					// The rest of a step's statement is generated, so an
					// error without a position is about what was typed.
					problem.Field = document.Lookup(problem.Node).onlyCodeField()
				}
			}
			result.Problems = append(result.Problems, problem)
		}
	}
	for _, node := range document.Nodes {
		state := result.Nodes[node.NodeID]
		for _, input := range wired[node.NodeID] {
			if upstream := result.Nodes[input]; upstream != nil {
				state.InputColumns = append(state.InputColumns, upstream.Columns...)
			}
		}
		state.FieldTypes = fieldTypes(node, state)
	}
	document.sharpen(result, wired)
	document.warnRenamed(result, wired)

	// Never present a partial file as the SQL that Save would write. A
	// warning describes a file that is complete.
	complete := !slices.ContainsFunc(result.Problems, func(problem Problem) bool { return problem.Severity != SeverityWarning })
	if complete && len(document.Sinks()) > 0 {
		compact, err := document.Generate(Compact, nil)
		if err != nil {
			result.fail(err)
		} else {
			result.SQL = compact.Text()
		}
	}
	result.TookMs = msSince(started)
	return result
}

// Errors returns the problems that make the document wrong. Warnings and
// waiting inputs are not among them. A caller that saves or deploys still
// compiles the exact file with CompileDraft, which refuses an incomplete one.
func (result *Result) Errors() []Problem {
	errs := []Problem{}
	for _, problem := range result.Problems {
		if problem.Severity == SeverityError {
			errs = append(errs, problem)
		}
	}
	return errs
}

func msSince(started time.Time) float64 {
	return float64(time.Since(started).Microseconds()) / 1000
}

func pipelineName(document *Document) string {
	if document.Pipeline == "" {
		return "editor"
	}
	return document.Pipeline
}

// check reports the problems the editor can see without the planner.
func (document *Document) check(result *Result) {
	unfinished := map[string]bool{}
	wired := document.inputsOf()
	sinkNames := map[string][]string{}
	for _, node := range document.Nodes {
		kind, known := Kinds[node.Kind]
		if !known {
			result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument,
				Node: node.NodeID, Message: "unknown step kind " + node.Kind})
			if state := result.Nodes[node.NodeID]; state != nil {
				state.State = StateError
			}
			continue
		}
		for _, name := range slices.Sorted(maps.Keys(node.Fields)) {
			if !slices.ContainsFunc(kind.Fields, func(field Field) bool { return field.Name == name }) {
				result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument, Node: node.NodeID, Field: name, Message: "unknown field " + name + " on " + node.Kind})
				unfinished[node.NodeID] = true
				if state := result.Nodes[node.NodeID]; state != nil {
					state.State = StateError
				}
			}
		}
		for _, field := range kind.Fields {
			if field.Required && strings.TrimSpace(node.Fields[field.Name]) == "" {
				result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument,
					Node: node.NodeID, Field: field.Name, Message: missingField(field)})
				unfinished[node.NodeID] = true
			} else if value := node.Fields[field.Name]; value != "" {
				if err := field.validate(value); err != nil {
					result.Problems = append(result.Problems, fieldProblem(node, field, err))
					unfinished[node.NodeID] = true
					if state := result.Nodes[node.NodeID]; state != nil {
						state.State = StateError
					}
				}
			}
		}
		if !unfinished[node.NodeID] {
			for _, problem := range duplicateNames(node) {
				result.Problems = append(result.Problems, problem)
				unfinished[node.NodeID] = true
				if state := result.Nodes[node.NodeID]; state != nil {
					state.State = StateError
				}
			}
		}
		for index, port := range kind.Inputs {
			if wired[node.NodeID][index] == "" {
				result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument,
					Node: node.NodeID, Message: "nothing is connected to " + strings.ToLower(port.Label)})
				unfinished[node.NodeID] = true
			}
		}
		if kind.Group == GroupSink {
			if name := strings.ToLower(node.Field("name")); name != "" {
				sinkNames[name] = append(sinkNames[name], node.NodeID)
			}
		}
		if node.Kind == "join" && !unfinished[node.NodeID] {
			if problem := joinCondition(node); problem != nil {
				result.Problems = append(result.Problems, *problem)
				unfinished[node.NodeID] = true
			}
		}
	}
	// A table this pipeline writes is read through its output step, so
	// that the canvas shows the line and the runtime the order.
	for _, node := range document.Nodes {
		if node.Kind != "read_table" || !TableName(node.Field("location")) {
			continue
		}
		if writers := sinkNames[strings.ToLower(node.Field("location"))]; len(writers) > 0 {
			result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument, Node: node.NodeID,
				Field: "location", Message: "this pipeline writes " + node.Field("location") + " itself",
				Suggestion: "connect its output step to the steps that read it"})
			unfinished[node.NodeID] = true
		}
	}
	for _, name := range slices.Sorted(maps.Keys(sinkNames)) {
		ids := sinkNames[name]
		if len(ids) < 2 {
			continue
		}
		for _, nodeID := range ids {
			result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument,
				Node: nodeID, Field: "name", Message: "two tables are called " + name})
			unfinished[nodeID] = true
		}
	}
	for nodeID := range unfinished {
		if node := result.Nodes[nodeID]; node != nil && node.State == StateOK {
			node.State = StateUnfinished
		}
	}
}

// joinCondition checks that a join has what its type needs: a condition
// or matching columns, and neither for a cross join.
func joinCondition(node *Node) *Problem {
	condition, using := node.Field("on") != "", node.Field("using") != ""
	problem := &Problem{Severity: SeverityError, Phase: PhaseDocument, Node: node.NodeID, Field: "on"}
	switch {
	case node.Field("kind") == "cross" && (condition || using):
		problem.Message = "a cross join pairs every row, so it has no condition"
		if !condition {
			problem.Field = "using"
		}
	case node.Field("kind") != "cross" && !condition && !using:
		problem.Message = missingField(Kinds["join"].Fields[1])
	case condition && using:
		problem.Field = "using"
		problem.Message = "give a condition or matching columns, not both"
	default:
		return nil
	}
	return problem
}

func (result *Result) fail(err error) {
	problem := Problem{Severity: SeverityError, Phase: PhaseDocument, Message: err.Error()}
	var issue *DocumentError
	if errors.As(err, &issue) {
		problem.Node, problem.Field = issue.Node, issue.Field
		if state := result.Nodes[issue.Node]; state != nil {
			state.State = StateError
		}
	}
	result.Problems = append(result.Problems, problem)
}

func (document *Document) healthy(order []string, wired map[string][]string, result *Result) *Document {
	active := &Document{Pipeline: document.Pipeline, SchemaVersion: document.SchemaVersion}
	for _, nodeID := range order {
		state := result.Nodes[nodeID]
		if state == nil || state.State != StateOK {
			continue
		}
		for _, input := range wired[nodeID] {
			upstream := result.Nodes[input]
			if upstream == nil || upstream.State == StateOK {
				continue
			}
			state.State, state.BlockedBy = StateBlocked, input
			if upstream.BlockedBy != "" {
				state.BlockedBy = upstream.BlockedBy
			}
			break
		}
		if state.State == StateOK {
			active.Nodes = append(active.Nodes, document.Lookup(nodeID))
		}
	}
	for _, edge := range document.Edges {
		from, into := result.Nodes[edge.FromNode], result.Nodes[edge.ToNode]
		if from != nil && into != nil && from.State == StateOK && into.State == StateOK {
			active.Edges = append(active.Edges, edge)
		}
	}
	return active
}

func columnsOf(schema *row.Schema) []Column {
	out := make([]Column, 0, schema.Len())
	for index := range schema.Len() {
		column := schema.Column(index)
		out = append(out, Column{Name: column.Name, Type: column.TypeName()})
	}
	return out
}

// locate turns the planner's errors into problems placed at a node, a
// field and a span. Every message keeps the planner's own words; the
// editor adds only the location (§6, rule 3).
func locate(generated *SQL, planErr, compileErr error) []Problem {
	var problems []Problem
	for _, err := range flatten(planErr) {
		problems = append(problems, locateOne(generated, err, PhaseParse))
	}
	for _, err := range flatten(compileErr) {
		problems = append(problems, locateOne(generated, err, PhaseBind))
	}
	return problems
}

func locateOne(generated *SQL, err error, phase string) Problem {
	problem := Problem{Severity: SeverityError, Phase: phase, Message: err.Error()}

	var bindErr *plan.BindError
	if errors.As(err, &bindErr) {
		problem.Message = bindErr.Msg
		problem.Suggestion = bindErr.Suggestion
		problem.Column, problem.Input, problem.InputEmpty = bindErr.Column, bindErr.Input, bindErr.InputEmpty
		problem.Node = bindErr.Table
		if bindErr.InputEmpty {
			problem.Severity = SeverityInfo
		}
		place(generated, &problem, bindErr.Pos.File, bindErr.Pos.Line, bindErr.Pos.Column, units(bindErr.Column))
		return problem
	}

	var syntaxErr *token.Error
	if errors.As(err, &syntaxErr) {
		problem.Message = syntaxErr.Msg
		problem.Suggestion = syntaxErr.Hint
		place(generated, &problem, syntaxErr.File, syntaxErr.Pos.Line, syntaxErr.Pos.Col, 0)
		return problem
	}

	// Anything else: an error about one table still names it, because the
	// expanded shape names each table after its node, or a SQL statement
	// step's table by its own name.
	for _, node := range slices.Sorted(maps.Keys(generated.Tables)) {
		table := generated.Tables[node]
		if table != "" && strings.HasPrefix(err.Error(), "plan: table "+table+":") {
			problem.Node = node
			problem.Message = trimTablePrefix(err.Error(), table)
			break
		}
	}
	return problem
}

// place fills in the node, field and span of a problem from a position in
// a generated file.
func place(generated *SQL, problem *Problem, file string, line, column, length int) {
	if line <= 0 {
		// No position: the file name alone still names the node, because
		// the expanded shape writes one file per node.
		if node, found := strings.CutSuffix(file, ".sql"); found && generated.Tables[node] != "" {
			problem.Node = node
		}
		return
	}
	node, field, offset, found := generated.Locate(file, line, column)
	if !found {
		if named, isFile := strings.CutSuffix(file, ".sql"); isFile && generated.Tables[named] != "" {
			problem.Node = named
		}
		return
	}
	problem.Node = node
	problem.Field = field
	if length > 0 {
		problem.Span = []int{offset, offset + length}
	} else {
		problem.Span = []int{offset, offset}
	}
}

func trimTablePrefix(message, table string) string {
	if trimmed, found := strings.CutPrefix(message, "plan: table "+table+": "); found {
		return trimmed
	}
	return message
}

// flatten walks an error tree and returns its leaves, so that the join of
// every problem the planner found comes back one problem at a time.
func flatten(err error) []error {
	if err == nil {
		return nil
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var out []error
		for _, inner := range joined.Unwrap() {
			out = append(out, flatten(inner)...)
		}
		return out
	}
	// Keep single-error wrappers. They carry the table name when a
	// source fails, and errors.As still reaches position-bearing errors.
	return []error{err}
}

func missingField(field Field) string {
	switch field.Type {
	case FieldChoice:
		return "Choose a value for “" + field.Label + "”."
	case FieldProjections:
		return "Enter columns or expressions separated by commas. Use AS to name each calculated column."
	case FieldExpression, FieldColumns, FieldAggregates:
		if field.Placeholder != "" {
			return "Complete “" + field.Label + "” using your input columns. For example, " + field.Placeholder
		}
	}
	return "Fill in “" + field.Label + "” to continue."
}

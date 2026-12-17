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
}

// NodeResult is what validation found out about one node.
type NodeResult struct {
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
	if err := document.checkGraph(); err != nil {
		result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument, Message: err.Error()})
		result.TookMs = msSince(started)
		return result
	}
	for _, node := range document.Nodes {
		result.Nodes[node.NodeID] = &NodeResult{State: StateOK, Columns: []Column{}, InputColumns: []Column{}}
	}

	order, err := document.Order()
	if err != nil {
		result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument,
			Message: err.Error()})
		result.TookMs = msSince(started)
		return result
	}

	unfinished := document.check(result)
	blocked := document.spread(order, unfinished)
	for nodeID, cause := range blocked {
		if result.Nodes[nodeID].State == StateOK {
			result.Nodes[nodeID].State = StateBlocked
			result.Nodes[nodeID].BlockedBy = cause
		}
	}
	checkable := map[string]bool{}
	for _, nodeID := range order {
		if !unfinished[nodeID] {
			if _, stopped := blocked[nodeID]; !stopped {
				checkable[nodeID] = true
			}
		}
	}

	generated, err := document.Generate(Expanded, checkable)
	if err != nil {
		result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument,
			Message: err.Error()})
		result.TookMs = msSince(started)
		return result
	}

	ctx = options.readContext(ctx)
	logical, planErr := options.plan(pipelineName(document), generated)
	var program *plan.Program
	var compileErr error
	if planErr == nil {
		program, compileErr = plan.Compile(ctx, logical)
	}
	for _, problem := range locate(generated, planErr, compileErr) {
		result.Problems = append(result.Problems, problem)
		if problem.Node != "" && problem.Severity == SeverityError {
			result.Nodes[problem.Node].State = StateError
		}
		if problem.Node != "" && problem.Severity == SeverityInfo && result.Nodes[problem.Node].State == StateOK {
			result.Nodes[problem.Node].State = StateWaiting
		}
	}

	// A step that reads a step in error was never checked, so it is
	// blocked, not wrong. The planner does the same thing: it refuses a
	// table whose input has errors and adds no error of its own.
	wrong := map[string]bool{}
	for nodeID, node := range result.Nodes {
		if node.State == StateError || node.State == StateUnfinished {
			wrong[nodeID] = true
		}
	}
	for nodeID, cause := range document.spread(order, wrong) {
		if result.Nodes[nodeID].State == StateOK {
			result.Nodes[nodeID].State = StateBlocked
			result.Nodes[nodeID].BlockedBy = cause
		}
	}
	// One mistake must not blank the steps that are fine. plan.Compile
	// gives back no program at all when any table fails, so the columns
	// of every healthy step would vanish the moment a column name is
	// mistyped three steps along — and those are exactly the columns the
	// person needs to fix it. Compile the healthy part again on its own.
	if program == nil && len(wrong) > 0 {
		healthy := map[string]bool{}
		for nodeID := range checkable {
			if result.Nodes[nodeID].State == StateOK {
				healthy[nodeID] = true
			}
		}
		if len(healthy) > 0 {
			if only, err := document.Generate(Expanded, healthy); err == nil {
				if logicalAgain, err := options.plan(pipelineName(document), only); err == nil {
					// Its errors are not reported: the first pass already
					// said what is wrong, and this pass exists only to
					// learn the columns of what is right.
					if programAgain, err := plan.Compile(ctx, logicalAgain); err == nil {
						program = programAgain
					}
				}
			}
		}
	}
	if program != nil {
		for _, nodeID := range order {
			if info := program.Table(nodeID); info != nil {
				result.Nodes[nodeID].Columns = columnsOf(info.Schema)
			} else if checkable[nodeID] && result.Nodes[nodeID].State == StateOK {
				result.Nodes[nodeID].State = StateBlocked
				result.Nodes[nodeID].BlockedBy = upstreamInTrouble(document, nodeID, result)
			}
		}
	}
	for _, nodeID := range order {
		result.Nodes[nodeID].InputColumns = document.inputColumnsOf(nodeID, result)
		result.Nodes[nodeID].FieldTypes = fieldTypes(document.Lookup(nodeID), result.Nodes[nodeID])
	}

	if compact, err := document.Generate(Compact, checkable); err == nil {
		result.SQL = compact.Text()
	}
	result.TookMs = msSince(started)
	return result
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

// check reports the problems the editor can see without the planner, and
// returns the nodes that are too unfinished to compile.
func (document *Document) check(result *Result) map[string]bool {
	unfinished := map[string]bool{}
	wired := document.inputsOf()
	sinkNames := map[string][]string{}
	for _, node := range document.Nodes {
		kind, known := Kinds[node.Kind]
		if !known {
			result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument,
				Node: node.NodeID, Message: "unknown step kind " + node.Kind})
			unfinished[node.NodeID] = true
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
			if field.Required && node.Field(field.Name) == "" {
				result.Problems = append(result.Problems, Problem{Severity: SeverityError, Phase: PhaseDocument,
					Node: node.NodeID, Field: field.Name, Message: field.Label + " is required"})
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
	}
	for name, ids := range sinkNames {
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
	return unfinished
}

// spread returns, per node downstream of a broken node, the nodeID of the
// nearest node that broke. One root cause, never a cascade (§6).
func (document *Document) spread(order []string, broken map[string]bool) map[string]string {
	blocked := map[string]string{}
	wired := document.inputsOf()
	for _, nodeID := range order {
		if broken[nodeID] {
			continue
		}
		for _, upstream := range wired[nodeID] {
			if upstream == "" {
				continue
			}
			switch {
			case broken[upstream]:
				blocked[nodeID] = upstream
			case blocked[upstream] != "":
				blocked[nodeID] = blocked[upstream]
			}
		}
	}
	return blocked
}

// upstreamInTrouble names the nearest node upstream of nodeID that is in
// error, for a node the planner refused without an error of its own.
func upstreamInTrouble(document *Document, nodeID string, result *Result) string {
	wired := document.inputsOf()
	seen := map[string]bool{}
	var walk func(string) string
	walk = func(here string) string {
		for _, upstream := range wired[here] {
			if upstream == "" || seen[upstream] {
				continue
			}
			seen[upstream] = true
			if state := result.Nodes[upstream]; state != nil && state.State == StateError {
				return upstream
			}
			if found := walk(upstream); found != "" {
				return found
			}
		}
		return ""
	}
	return walk(nodeID)
}

// inputColumnsOf returns the columns that reach a node: the columns its
// first wired input produces.
func (document *Document) inputColumnsOf(nodeID string, result *Result) []Column {
	wired := document.inputsOf()
	var columns []Column
	for _, upstream := range wired[nodeID] {
		if upstream == "" {
			continue
		}
		if state := result.Nodes[upstream]; state != nil {
			columns = append(columns, state.Columns...)
		}
	}
	if columns == nil {
		columns = []Column{}
	}
	return columns
}

func columnsOf(schema *row.Schema) []Column {
	out := make([]Column, 0, schema.Len())
	for index := range schema.Len() {
		column := schema.Column(index)
		out = append(out, Column{Name: column.Name, Type: column.Kind.String()})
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
		problem.Node = bindErr.Table
		if bindErr.InputEmpty {
			problem.Severity = SeverityInfo
			problem.Message = bindErr.Msg + " — it has no columns until data arrives"
		}
		place(generated, &problem, bindErr.Pos.File, bindErr.Pos.Line, bindErr.Pos.Column, len(bindErr.Column))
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
	// expanded shape names each table after its node.
	for node := range generated.Tables {
		if strings.Contains(err.Error(), " "+node) {
			problem.Node = node
			problem.Message = trimTablePrefix(err.Error(), node)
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
		if named, isFile := strings.CutSuffix(file, ".sql"); isFile {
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
	// A wrapped single error: keep unwrapping while the wrapper adds only
	// context, so that the leaf's type (a *plan.BindError) is still
	// reachable, but stop at the leaf itself.
	if unwrapped := errors.Unwrap(err); unwrapped != nil {
		if _, joined := unwrapped.(interface{ Unwrap() []error }); joined {
			return flatten(unwrapped)
		}
		var bindErr *plan.BindError
		var syntaxErr *token.Error
		if !errors.As(err, &bindErr) && !errors.As(err, &syntaxErr) {
			return flatten(unwrapped)
		}
	}
	return []error{err}
}

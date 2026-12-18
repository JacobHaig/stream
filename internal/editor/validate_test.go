package editor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// landing writes a folder of JSON orders and returns its path.
func landing(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "landing")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	body := `{"nodeID":1,"country":"NO","amount":900,"rate":0.11}
{"nodeID":2,"country":"SE","amount":100,"rate":0.09}
{"nodeID":3,"country":"NO","amount":700,"rate":0.11}
`
	if err := os.WriteFile(filepath.Join(dir, "day1.json"), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return filepath.ToSlash(dir)
}

// demo builds the document the walkthrough builds by hand: read the
// folder, keep the big orders, add a converted amount, total by country,
// store it.
func demo(folder string) *Document {
	read := &Node{NodeID: "n_read", Kind: "read_files", Position: Position{Left: 40, Top: 80},
		Fields: map[string]string{"folder": folder, "format": "json"}}
	filter := &Node{NodeID: "n_filt", Kind: "filter", Position: Position{Left: 320, Top: 80},
		Fields: map[string]string{"condition": "amount > 500"}}
	add := &Node{NodeID: "n_with", Kind: "with_column", Position: Position{Left: 600, Top: 80},
		Fields: map[string]string{"name": "amount_usd", "expression": "amount * rate"}}
	total := &Node{NodeID: "n_aggr", Kind: "aggregate", Position: Position{Left: 880, Top: 80},
		Fields: map[string]string{"keys": "country", "aggregates": "sum(amount_usd) AS total"}}
	sink := &Node{NodeID: "n_sink", Kind: "materialized_view", Position: Position{Left: 1160, Top: 80},
		Fields: map[string]string{"name": "gold_by_country"}}
	return &Document{
		SchemaVersion: DocumentVersion, Pipeline: "shop",
		Nodes: []*Node{read, filter, add, total, sink},
		Edges: []Edge{
			{FromNode: "n_read", FromPort: "rows", ToNode: "n_filt", ToPort: "rows"},
			{FromNode: "n_filt", FromPort: "rows", ToNode: "n_with", ToPort: "rows"},
			{FromNode: "n_with", FromPort: "rows", ToNode: "n_aggr", ToPort: "rows"},
			{FromNode: "n_aggr", FromPort: "rows", ToNode: "n_sink", ToPort: "rows"},
		},
	}
}

func TestValidateGivesEveryNodeItsColumns(t *testing.T) {
	document := demo(landing(t))
	result := Validate(context.Background(), document, Options{Storage: t.TempDir()})
	if len(result.Problems) != 0 {
		t.Fatalf("problems: %+v", result.Problems)
	}
	want := map[string]string{
		"n_read": "nodeID:int country:string amount:int rate:float",
		"n_filt": "nodeID:int country:string amount:int rate:float",
		"n_with": "nodeID:int country:string amount:int rate:float amount_usd:float",
		"n_aggr": "country:string total:float",
		"n_sink": "country:string total:float",
	}
	for nodeID, columns := range want {
		node := result.Nodes[nodeID]
		if node == nil {
			t.Fatalf("no result for %s", nodeID)
		}
		if node.State != StateOK {
			t.Errorf("%s is %s, want ok", nodeID, node.State)
		}
		if got := columnText(node.Columns); got != columns {
			t.Errorf("%s columns are %q, want %q", nodeID, got, columns)
		}
	}
	// The columns reaching the filter are the ones the source produces:
	// this is what the expression field offers.
	if got := columnText(result.Nodes["n_filt"].InputColumns); got != want["n_read"] {
		t.Errorf("filter sees %q, want %q", got, want["n_read"])
	}
}

func TestValidateLocatesAWrongColumnAtItsSpan(t *testing.T) {
	document := demo(landing(t))
	document.Lookup("n_filt").Fields["condition"] = "amuont > 500"
	result := Validate(context.Background(), document, Options{Storage: t.TempDir()})
	if len(result.Problems) != 1 {
		t.Fatalf("want one problem, got %+v", result.Problems)
	}
	problem := result.Problems[0]
	if problem.Node != "n_filt" || problem.Field != "condition" {
		t.Errorf("problem is at %s.%s, want n_filt.condition", problem.Node, problem.Field)
	}
	if len(problem.Span) != 2 || problem.Span[0] != 0 || problem.Span[1] != len("amuont") {
		t.Errorf("span is %v, want [0 %d]", problem.Span, len("amuont"))
	}
	if problem.Suggestion != "amount" {
		t.Errorf("suggestion is %q, want amount", problem.Suggestion)
	}
	if !strings.Contains(problem.Message, "amuont") {
		t.Errorf("message lost the planner's words: %q", problem.Message)
	}
	// One root cause, not a cascade: the steps after the filter are
	// blocked, not wrong.
	for _, nodeID := range []string{"n_with", "n_aggr", "n_sink"} {
		if state := result.Nodes[nodeID].State; state != StateBlocked {
			t.Errorf("%s is %s, want blocked", nodeID, state)
		}
		if result.Nodes[nodeID].BlockedBy != "n_filt" {
			t.Errorf("%s says it waits for %q, want n_filt", nodeID, result.Nodes[nodeID].BlockedBy)
		}
	}
}

func TestValidateSpanIsMeasuredInsideTheField(t *testing.T) {
	document := demo(landing(t))
	document.Lookup("n_with").Fields["expression"] = "amount * raet"
	result := Validate(context.Background(), document, Options{Storage: t.TempDir()})
	if len(result.Problems) != 1 {
		t.Fatalf("want one problem, got %+v", result.Problems)
	}
	problem := result.Problems[0]
	if problem.Field != "expression" {
		t.Fatalf("problem is at field %q, want expression", problem.Field)
	}
	text := document.Lookup("n_with").Field("expression")
	if got := text[problem.Span[0]:problem.Span[1]]; got != "raet" {
		t.Errorf("the span covers %q, want raet", got)
	}
}

func TestValidateReportsAnEmptyRequiredFieldWithoutTheParser(t *testing.T) {
	document := demo(landing(t))
	document.Lookup("n_filt").Fields["condition"] = ""
	result := Validate(context.Background(), document, Options{Storage: t.TempDir()})
	if len(result.Problems) != 1 {
		t.Fatalf("want one problem, got %+v", result.Problems)
	}
	problem := result.Problems[0]
	if problem.Phase != PhaseDocument || problem.Node != "n_filt" || problem.Field != "condition" {
		t.Errorf("problem is %+v, want a document problem at n_filt.condition", problem)
	}
	if problem.Message != "Complete “Keep rows where” using your input columns. For example, amount > 500" {
		t.Errorf("message is %q", problem.Message)
	}
	// The source before it still reports its columns, so a half-built
	// pipeline is still useful.
	if result.Nodes["n_read"].State != StateOK || len(result.Nodes["n_read"].Columns) != 4 {
		t.Errorf("the source lost its columns: %+v", result.Nodes["n_read"])
	}
}

func TestValidateWorksOnASourceAlone(t *testing.T) {
	folder := landing(t)
	document := &Document{SchemaVersion: DocumentVersion, Pipeline: "shop",
		Nodes: []*Node{{NodeID: "n_read", Kind: "read_files", Fields: map[string]string{"folder": folder, "format": "json"}}}}
	result := Validate(context.Background(), document, Options{Storage: t.TempDir()})
	if len(result.Problems) != 0 {
		t.Fatalf("problems: %+v", result.Problems)
	}
	if got := columnText(result.Nodes["n_read"].Columns); got != "nodeID:int country:string amount:int rate:float" {
		t.Errorf("columns are %q", got)
	}
}

func TestValidateRefusesAStreamingTableOverAnAggregate(t *testing.T) {
	document := demo(landing(t))
	document.Lookup("n_sink").Kind = "streaming_table"
	result := Validate(context.Background(), document, Options{Storage: t.TempDir()})
	if len(result.Problems) != 1 {
		t.Fatalf("want one problem, got %+v", result.Problems)
	}
	if result.Problems[0].Node != "n_sink" {
		t.Errorf("problem is at %q, want n_sink", result.Problems[0].Node)
	}
	if !strings.Contains(result.Problems[0].Message, "append-only") {
		t.Errorf("message is %q", result.Problems[0].Message)
	}
	if !strings.Contains(result.Problems[0].Suggestion, "materialized view") {
		t.Errorf("suggestion is %q", result.Problems[0].Suggestion)
	}
}

func TestCompactSQLCompiles(t *testing.T) {
	document := demo(landing(t))
	result := Validate(context.Background(), document, Options{Storage: t.TempDir()})
	if !strings.Contains(result.SQL, "CREATE MATERIALIZED VIEW gold_by_country") {
		t.Fatalf("compact SQL is:\n%s", result.SQL)
	}
	if strings.Contains(result.SQL, "n_read") {
		t.Errorf("the saved SQL leaks node ids:\n%s", result.SQL)
	}
}

func columnText(columns []Column) string {
	parts := make([]string, len(columns))
	for index, column := range columns {
		parts[index] = column.Name + ":" + column.Type
	}
	return strings.Join(parts, " ")
}

func TestPreviewShowsRowsAndWritesNothing(t *testing.T) {
	document := demo(landing(t))
	storage := t.TempDir()
	for _, step := range []struct{ node, want string }{
		{"n_read", "3 rows"},
		{"n_filt", "2 rows"},
		{"n_with", "2 rows"},
		{"n_aggr", "1 rows"},
	} {
		report, err := PreviewNode(context.Background(), document, step.node, Options{Storage: storage}, DefaultPreviewBudget)
		if err != nil {
			t.Fatalf("%s: %v", step.node, err)
		}
		focused := report.Step(report.Focus)
		if focused == nil {
			t.Fatalf("%s: the report has no step for the node it focused on", step.node)
		}
		if focused.Table != step.node {
			t.Errorf("%s: the report focused on %q", step.node, focused.Table)
		}
		if got := focused.RowsOut; got != atoiTest(t, step.want) {
			t.Errorf("%s showed %d rows, want %s", step.node, got, step.want)
		}
		if focused.Sample == nil || len(focused.Sample.Rows) != focused.RowsOut {
			t.Errorf("%s: the step listed %v of its %d rows", step.node, focused.Sample, focused.RowsOut)
		}
		// A preview must always say what it read, so that a total over a
		// sample is never read as the whole answer.
		if len(report.Sources) == 0 {
			t.Errorf("%s did not say what the sample was", step.node)
		}
		if report.WroteAnything {
			t.Errorf("%s: a preview says it wrote something", step.node)
		}
	}
	entries, err := os.ReadDir(storage)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("preview wrote %d entries into the lake", len(entries))
	}
}

func atoiTest(t *testing.T, text string) int {
	t.Helper()
	count := 0
	for _, digit := range text {
		if digit < '0' || digit > '9' {
			break
		}
		count = count*10 + int(digit-'0')
	}
	return count
}

func TestSaveAndLoadRoundTrip(t *testing.T) {
	folder := landing(t)
	document := demo(folder)
	project := Project{Root: t.TempDir()}
	saved, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	written, err := os.ReadFile(saved.Path)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("saved SQL:\n%s", written)

	again, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Nodes) != len(document.Nodes) {
		t.Fatalf("loaded %d steps, saved %d:\n%s", len(again.Nodes), len(document.Nodes), written)
	}
	kinds := map[string]int{}
	for _, node := range again.Nodes {
		kinds[node.Kind]++
	}
	for _, want := range []string{"read_files", "filter", "with_column", "aggregate", "materialized_view"} {
		if kinds[want] != 1 {
			t.Errorf("loaded %d %s steps, want 1", kinds[want], want)
		}
	}
	// What was loaded must validate the same way, and must say the same
	// thing when saved again.
	result := Validate(context.Background(), again, Options{Storage: t.TempDir()})
	if len(result.Problems) != 0 {
		t.Fatalf("the loaded document does not validate: %+v", result.Problems)
	}
	second, err := Project{Root: t.TempDir()}.Save(again, "")
	if err != nil {
		t.Fatal(err)
	}
	round, err := os.ReadFile(second.Path)
	if err != nil {
		t.Fatal(err)
	}
	if string(round) != string(written) {
		t.Errorf("saving what was loaded gives different SQL:\n--- first ---\n%s\n--- again ---\n%s", written, round)
	}
}

func TestLoadKeepsThePositionsItSaved(t *testing.T) {
	document := demo(landing(t))
	project := Project{Root: t.TempDir()}
	if _, err := project.Save(document, ""); err != nil {
		t.Fatal(err)
	}
	again, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	if again.Nodes[0].Position.Left == 0 && again.Nodes[0].Position.Top == 0 {
		t.Errorf("the loaded document has no layout")
	}
}

// A mistake in one step must not blank the columns of the steps that are
// fine: those columns are what the person needs to fix the mistake.
func TestValidateKeepsTheHealthyColumnsWhenOneStepIsWrong(t *testing.T) {
	folder := landing(t)
	document := demo(folder)
	document.Lookup("n_filt").Fields["condition"] = "amuont > 500"

	result := Validate(t.Context(), document, Options{Storage: t.TempDir()})

	if state := result.Nodes["n_filt"].State; state != StateError {
		t.Fatalf("the filter is %s, want %s", state, StateError)
	}
	source := result.Nodes["n_read"]
	if source.State != StateOK {
		t.Fatalf("the source is %s, want %s", source.State, StateOK)
	}
	if len(source.Columns) != 4 {
		t.Fatalf("the source lost its columns: %v", source.Columns)
	}
	// The broken step still knows what reaches it, which is the list the
	// panel offers while the person retypes the name.
	if got := len(result.Nodes["n_filt"].InputColumns); got != 4 {
		t.Fatalf("the filter sees %d columns coming in, want 4", got)
	}
}

package editor

import (
	"strings"
	"testing"
)

// joinDemo joins the landing orders with typed rows that share two column
// names with them, and stores the result.
func joinDemo(folder string) *Document {
	return &Document{SchemaVersion: DocumentVersion, Pipeline: "shop",
		Nodes: []*Node{
			{NodeID: "n_read", Kind: "read_files", Fields: map[string]string{"folder": folder, "format": "json"}},
			{NodeID: "n_land", Kind: "read_manual", Fields: map[string]string{"csv": "country,name,amount\nNO,Norway,1\nSE,Sweden,2"}},
			{NodeID: "n_join", Kind: "join", Fields: map[string]string{"kind": "inner", "on": "left_rows.country = right_rows.country", "left_alias": "left_rows", "right_alias": "right_rows"}},
			{NodeID: "n_sink", Kind: "materialized_view", Fields: map[string]string{"name": "joined"}},
		},
		Edges: []Edge{
			{FromNode: "n_read", FromPort: "rows", ToNode: "n_join", ToPort: "left"},
			{FromNode: "n_land", FromPort: "rows", ToNode: "n_join", ToPort: "right"},
			{FromNode: "n_join", FromPort: "rows", ToNode: "n_sink", ToPort: "rows"},
		}}
}

// onlyProblem validates a document and returns its one problem.
func onlyProblem(t *testing.T, document *Document) Problem {
	t.Helper()
	result := Validate(t.Context(), document, Options{Storage: t.TempDir()})
	if len(result.Problems) != 1 {
		t.Fatalf("want one problem, got %+v", result.Problems)
	}
	return result.Problems[0]
}

// underlined returns the text a problem's span covers in its field.
func underlined(t *testing.T, document *Document, problem Problem) string {
	t.Helper()
	if len(problem.Span) != 2 {
		t.Fatalf("problem has no span: %+v", problem)
	}
	return document.Lookup(problem.Node).Fields[problem.Field][problem.Span[0]:problem.Span[1]]
}

// The planner gives no position for a condition that is not boolean. It
// is still about the one field of the step a person typed, so it belongs
// under that field and not in a paragraph below the form.
func TestValidatePlacesAConditionThatIsNotBoolean(t *testing.T) {
	folder := landing(t)
	filter := demo(folder)
	filter.Lookup("n_filt").Fields["condition"] = "amount"
	join := joinDemo(folder)
	join.Lookup("n_join").Fields["on"] = "left_rows.amount"
	for _, step := range []struct {
		document    *Document
		node, field string
	}{{filter, "n_filt", "condition"}, {join, "n_join", "on"}} {
		problem := onlyProblem(t, step.document)
		if problem.Node != step.node || problem.Field != step.field {
			t.Errorf("problem is at %s.%s, want %s.%s", problem.Node, problem.Field, step.node, step.field)
		}
		if !strings.Contains(problem.Message, "want boolean") {
			t.Errorf("the planner's words are gone: %q", problem.Message)
		}
	}
}

// A caret between two characters is invisible in the panel, which only
// underlines a span with a length. The name it points at is the length.
func TestValidateUnderlinesTheNameAnErrorPointsAt(t *testing.T) {
	folder := landing(t)
	for _, step := range []struct{ condition, want string }{
		{"abz(amount) > 1", "abz"},
		{"country + 1 > 2", "country"},
		{"amount > 1 order by amount", "order"},
		{"amount +* 2", "*"},
		// No name starts where the input ended, so there is nothing to
		// underline and the caret stays.
		{"amount >", ""},
	} {
		document := demo(folder)
		document.Lookup("n_filt").Fields["condition"] = step.condition
		problem := onlyProblem(t, document)
		if got := underlined(t, document, problem); got != step.want {
			t.Errorf("%q: the span covers %q, want %q (%+v)", step.condition, got, step.want, problem)
		}
	}
	document := joinDemo(folder)
	document.Lookup("n_join").Fields["on"] = "left_rows.country = country"
	problem := onlyProblem(t, document)
	if got := underlined(t, document, problem); got != "country" || problem.Span[0] != len("left_rows.country = ") {
		t.Errorf("the ambiguous column is underlined at %v (%q)", problem.Span, got)
	}
}

// An aggregate in a row-by-row field once surfaced as a complaint about a
// * the person never typed, or as advice to use HAVING, which no step has.
func TestValidateRefusesAnAggregateInARowByRowField(t *testing.T) {
	folder := landing(t)
	for _, step := range []struct{ node, field, value string }{
		{"n_with", "expression", "sum(amount)"},
		{"n_filt", "condition", "amount > 1 AND SUM(rate) > 1"},
	} {
		document := demo(folder)
		document.Lookup(step.node).Fields[step.field] = step.value
		problem := onlyProblem(t, document)
		if problem.Node != step.node || problem.Field != step.field {
			t.Errorf("%q: problem is at %s.%s", step.value, problem.Node, problem.Field)
		}
		if problem.Message != "aggregate function sum is not allowed here" || !strings.Contains(problem.Suggestion, "Group and total") {
			t.Errorf("%q: %+v", step.value, problem)
		}
		if got := underlined(t, document, problem); !strings.EqualFold(got, "sum") {
			t.Errorf("%q: the span covers %q", step.value, got)
		}
	}
}

// Two columns with one name in a step's own list would quietly become
// name and name_2, and the next step that reads the name would fail with
// a complaint about ambiguity that names no step the person knows.
func TestValidateFindsTwoColumnsWithOneName(t *testing.T) {
	folder := landing(t)
	for _, step := range []struct {
		name, kind  string
		fields      map[string]string
		field, want string
		suggestion  string
	}{
		{"picked twice", "select", map[string]string{"columns": "country, amount, country"},
			"columns", "country", "pick each column once"},
		{"renamed onto a column", "project", map[string]string{"projections": "country, amount, amount * rate AS amount"},
			"projections", "amount", "give one of them another name with AS"},
		{"a total named like its key", "aggregate", map[string]string{"keys": "country", "aggregates": "sum(amount) AS country"},
			"aggregates", "country", "give the total another name with AS"},
		{"two totals with one name", "aggregate", map[string]string{"keys": "country", "aggregates": "sum(amount) AS total, count(*) AS total"},
			"aggregates", "total", "give one of them another name with AS"},
	} {
		document := demo(folder)
		step.fields["name"], step.fields["expression"] = "", ""
		node := document.Lookup("n_with")
		node.Kind, node.Fields = step.kind, step.fields
		delete(node.Fields, "name")
		delete(node.Fields, "expression")
		document.Lookup("n_aggr").Fields["aggregates"] = "count(*) AS orders"
		result := Validate(t.Context(), document, Options{Storage: t.TempDir()})
		if len(result.Problems) != 1 {
			t.Fatalf("%s: want one problem, got %+v", step.name, result.Problems)
		}
		problem := result.Problems[0]
		if problem.Node != "n_with" || problem.Field != step.field || problem.Severity != SeverityError {
			t.Errorf("%s: problem is %+v", step.name, problem)
		}
		if problem.Message != "two columns are called "+step.want || problem.Suggestion != step.suggestion {
			t.Errorf("%s: problem says %q, suggests %q", step.name, problem.Message, problem.Suggestion)
		}
		// The second one is underlined: the first is the one kept.
		text := node.Fields[step.field]
		if got := underlined(t, document, problem); got != step.want || problem.Span[0] != strings.LastIndex(text, step.want) {
			t.Errorf("%s: span %v covers %q", step.name, problem.Span, got)
		}
		if state := result.Nodes["n_aggr"]; state.State != StateBlocked || state.BlockedBy != "n_with" {
			t.Errorf("%s: the next step is %+v, want blocked by n_with", step.name, state)
		}
	}
	// One name in two cases is two columns, and a qualified name counts
	// by its last part only when it is the output name.
	document := demo(folder)
	node := document.Lookup("n_with")
	node.Kind, node.Fields = "project", map[string]string{"projections": "country, amount AS Country, amount * 2"}
	document.Lookup("n_aggr").Fields["aggregates"] = "count(*) AS orders"
	if result := Validate(t.Context(), document, Options{Storage: t.TempDir()}); len(result.Problems) != 0 {
		t.Errorf("distinct names are refused: %+v", result.Problems)
	}
}

// A join condition written with the wrong name for an input, such as l or
// orders, gets the right one offered when the column tells which input.
func TestValidateSuggestsTheJoinInput(t *testing.T) {
	folder := landing(t)
	for _, step := range []struct{ condition, suggestion string }{
		{"l.country = right_rows.country", "left_rows.country"},
		{"left_rows.country = r.country", "right_rows.country"},
		{"left_rows.country = people.name", "right_rows.name"},
		{"orders.rate > 1", "left_rows.rate"},
		// In both inputs, under a name that hints at neither: no guess.
		{"orders.country = right_rows.country", ""},
		// Not in either input.
		{"l.missing = right_rows.country", ""},
	} {
		document := joinDemo(folder)
		document.Lookup("n_join").Fields["on"] = step.condition
		problem := onlyProblem(t, document)
		if problem.Suggestion != step.suggestion {
			t.Errorf("%q: suggestion is %q, want %q", step.condition, problem.Suggestion, step.suggestion)
		}
		if step.suggestion != "" && underlined(t, document, problem) != problem.Column {
			t.Errorf("%q: the span %v does not cover %s, so the fix cannot replace it", step.condition, problem.Span, problem.Column)
		}
	}
	// The planner's own suggestion is kept.
	document := joinDemo(folder)
	document.Lookup("n_join").Fields["on"] = "left_rows.contry = right_rows.country"
	if problem := onlyProblem(t, document); problem.Suggestion != "left_rows.country" {
		t.Errorf("the planner's suggestion was replaced: %+v", problem)
	}
}

func TestValidateSuggestsAMaterializedViewOverAJoin(t *testing.T) {
	document := joinDemo(landing(t))
	document.Lookup("n_sink").Kind = "streaming_table"
	result := Validate(t.Context(), document, Options{Storage: t.TempDir()})
	if len(result.Errors()) != 1 {
		t.Fatalf("want one error, got %+v", result.Problems)
	}
	problem := result.Errors()[0]
	if problem.Node != "n_sink" || !strings.Contains(problem.Suggestion, "materialized view") ||
		!strings.Contains(problem.Message, "append-only") {
		t.Errorf("problem is %+v", problem)
	}
}

func TestWordUnitsCountsUTF16(t *testing.T) {
	for _, step := range []struct {
		text         string
		offset, want int
	}{
		{"prïx_é > 1", 0, 6},
		{"`naïve col`.x = 1", 0, 13},
		{"'😀' = `😀a`", 7, 5},
		{"a . b", 0, 1},
		{"amount > 'x", 0, 0},
		{"amount", 3, 0},
		{"amount", 9, 0},
	} {
		if got := wordUnits(step.text, step.offset); got != step.want {
			t.Errorf("%q at %d: %d units, want %d", step.text, step.offset, got, step.want)
		}
	}
}

// A step that gives two columns one name still compiles, so it is a
// warning: it says what a stored table calls the second one, and it does
// not stop Save or hide the SQL.
func TestValidateWarnsWhenAColumnIsRenamed(t *testing.T) {
	folder := landing(t)
	added := demo(folder)
	added.Lookup("n_with").Fields["name"] = "amount"
	added.Lookup("n_aggr").Fields["aggregates"] = "sum(rate) AS total"
	joined := joinDemo(folder)
	single := joinDemo(folder)
	single.Lookup("n_land").Fields["csv"] = "country,name\nNO,Norway"
	for _, step := range []struct {
		name        string
		document    *Document
		node, field string
		message     string
	}{
		{"a new column with a taken name", added, "n_with", "name",
			"a column called amount already reaches this step, so there are two; a table stores the new one as amount_2"},
		{"a join of inputs that share names", joined, "n_join", "",
			"both inputs have country and amount, so the result has two of each; a table stores the right input's as country_2 and amount_2"},
		{"a join that shares one name", single, "n_join", "",
			"both inputs have country, so the result has two; a table stores the right input's as country_2"},
	} {
		result := Validate(t.Context(), step.document, Options{Storage: t.TempDir()})
		if len(result.Problems) != 1 {
			t.Fatalf("%s: want one problem, got %+v", step.name, result.Problems)
		}
		problem := result.Problems[0]
		if problem.Severity != SeverityWarning || problem.Node != step.node || problem.Field != step.field ||
			problem.Message != step.message || problem.Suggestion == "" {
			t.Errorf("%s: problem is %+v", step.name, problem)
		}
		if len(result.Errors()) != 0 || result.SQL == "" {
			t.Errorf("%s: a warning counts as an error (%d) or hides the SQL (%q)", step.name, len(result.Errors()), result.SQL)
		}
		if state := result.Nodes[step.node].State; state != StateOK {
			t.Errorf("%s: the step is %s, want ok", step.name, state)
		}
		if _, err := CompileDraft(t.Context(), step.document, Options{Storage: t.TempDir()}); err != nil {
			t.Errorf("%s: the draft does not compile: %v", step.name, err)
		}
	}
	if problem := onlyProblem(t, added); underlined(t, added, problem) != "amount" {
		t.Errorf("the warning does not underline the name: %v", problem.Span)
	}
	// A later step that names the column is refused, and the warning
	// still says where the second one came from.
	added.Lookup("n_aggr").Fields["aggregates"] = "sum(amount) AS total"
	result := Validate(t.Context(), added, Options{Storage: t.TempDir()})
	if len(result.Problems) != 2 || result.Problems[0].Node != "n_aggr" || !strings.Contains(result.Problems[0].Message, "ambiguous") ||
		result.Problems[1].Node != "n_with" || result.Problems[1].Severity != SeverityWarning {
		t.Errorf("a later reference: %+v", result.Problems)
	}
	// A join on inputs with no name in common says nothing.
	apart := joinDemo(folder)
	apart.Lookup("n_land").Fields["csv"] = "land,label\nNO,Norway"
	apart.Lookup("n_join").Fields["on"] = "left_rows.country = right_rows.land"
	if result := Validate(t.Context(), apart, Options{Storage: t.TempDir()}); len(result.Problems) != 0 {
		t.Errorf("a join with no shared names warns: %+v", result.Problems)
	}
}

// Errors leaves out what does not make a document wrong, and an
// incomplete document is still refused by CompileDraft, which Save and
// deploy run on the exact file.
func TestErrorsLeavesOutWarningsAndWaiting(t *testing.T) {
	folder := landing(t)
	waiting := demo(t.TempDir())
	result := Validate(t.Context(), waiting, Options{Storage: t.TempDir()})
	if len(result.Problems) == 0 || len(result.Errors()) != 0 || result.SQL != "" {
		t.Fatalf("waiting: problems %+v, errors %+v, SQL %q", result.Problems, result.Errors(), result.SQL)
	}
	if _, err := CompileDraft(t.Context(), waiting, Options{Storage: t.TempDir()}); err == nil {
		t.Error("a draft that waits for its input columns compiles")
	}
	unfinished := demo(folder)
	unfinished.Lookup("n_filt").Fields["condition"] = ""
	result = Validate(t.Context(), unfinished, Options{Storage: t.TempDir()})
	if errs := result.Errors(); len(errs) != 1 || errs[0].Field != "condition" {
		t.Errorf("unfinished: errors are %+v", errs)
	}
	if _, err := CompileDraft(t.Context(), unfinished, Options{Storage: t.TempDir()}); err == nil {
		t.Error("an unfinished draft compiles")
	}
	dangling := demo(folder)
	dangling.Nodes = append(dangling.Nodes, &Node{NodeID: "n_more", Kind: "filter", Fields: map[string]string{"condition": "amount > 1"}})
	dangling.Edges = append(dangling.Edges, Edge{FromNode: "n_read", FromPort: "rows", ToNode: "n_more", ToPort: "rows"})
	if _, err := CompileDraft(t.Context(), dangling, Options{Storage: t.TempDir()}); err == nil {
		t.Error("a draft with a step that reaches no output compiles")
	}
	if result := (&Result{Problems: []Problem{}}); result.Errors() == nil {
		t.Error("Errors is null in JSON when there are none")
	}
}

// A mistake in a column step is placed on the field the person typed.
func TestColumnStepProblems(t *testing.T) {
	for _, test := range []struct{ step, field, value string }{
		{"renamed", "column", "ordr"},
		{"typed", "column", "placd"},
		{"filled", "value", "amont"},
		{"dropped", "columns", "rat"},
		{"dated", "column", "placd"},
	} {
		document := columnChain()
		document.Lookup(test.step).Fields[test.field] = test.value
		result := Validate(t.Context(), document, Options{})
		if len(result.Problems) == 0 {
			t.Fatalf("%s.%s: no problem", test.step, test.field)
		}
		problem := result.Problems[0]
		if problem.Node != test.step || problem.Field != test.field || result.Nodes[test.step].State != StateError {
			t.Errorf("%s.%s: problem %+v", test.step, test.field, problem)
		}
		if len(problem.Span) == 2 && underlined(t, document, problem) != test.value || len(problem.Span) != 2 && test.field != "columns" {
			t.Errorf("%s.%s: underlines %v", test.step, test.field, problem.Span)
		}
	}
}

// A column step that names its result after a column that already
// reaches it says so at that name, as Add a column does.
func TestValidateWarnsWhenAColumnStepTakesAName(t *testing.T) {
	for _, test := range []struct{ step, field, value, given string }{
		{"renamed", "name", "amount", "amount_2"},
		{"dated", "name", "id", "id_2"},
	} {
		document := columnChain()
		step := document.Lookup(test.step)
		step.Fields[test.field] = test.value
		// Alone, so that no later step names the column twice.
		document.Nodes = []*Node{document.Nodes[0], step, document.Lookup("orders")}
		document.Edges = []Edge{{"source", "rows", test.step, "rows"}, {test.step, "rows", "orders", "rows"}}
		result := Validate(t.Context(), document, Options{})
		if len(result.Problems) != 1 {
			t.Fatalf("%s: want one problem, got %+v", test.step, result.Problems)
		}
		problem := result.Problems[0]
		if problem.Severity != SeverityWarning || problem.Node != test.step || problem.Field != test.field ||
			!strings.HasSuffix(problem.Message, "stores the new one as "+test.given) || problem.Suggestion == "" ||
			underlined(t, document, problem) != test.value {
			t.Errorf("%s: problem is %+v", test.step, problem)
		}
		if len(result.Errors()) != 0 || result.SQL == "" {
			t.Errorf("%s: a warning blocks saving: %+v", test.step, result.Errors())
		}
	}
}

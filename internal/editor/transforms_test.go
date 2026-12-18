package editor

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// columnChain reads a few typed rows and runs every column step over them
// in turn, ending in one table.
func columnChain() *Document {
	steps := []*Node{
		{NodeID: "source", Kind: "read_manual", Fields: fieldsOf("csv",
			"id,order,amount,rate,placed\n1,  Ada ,900,0.5,2026-12-01 10:30:00\n2,BOB,,0.25,2026-12-02 08:00:00\n")},
		{NodeID: "renamed", Kind: "rename_column", Fields: fieldsOf("column", "order", "name", "customer name")},
		{NodeID: "dropped", Kind: "drop_columns", Fields: fieldsOf("columns", "rate")},
		{NodeID: "typed", Kind: "cast_column", Fields: fieldsOf("column", "placed", "type", "timestamp")},
		{NodeID: "filled", Kind: "fill_missing", Fields: fieldsOf("column", "amount", "value", "0 -- nothing ordered")},
		{NodeID: "cleaned", Kind: "clean_text", Fields: fieldsOf("column", "customer name", "operation", "trim_lower")},
		{NodeID: "dated", Kind: "date_part", Fields: fieldsOf("column", "placed", "part", "date", "name", "placed_on")},
		{NodeID: "orders", Kind: "streaming_table", Fields: fieldsOf("name", "orders")},
	}
	document := &Document{SchemaVersion: DocumentVersion, Pipeline: "shop", Nodes: steps}
	for index := 1; index < len(steps); index++ {
		document.Edges = append(document.Edges, Edge{steps[index-1].NodeID, "rows", steps[index].NodeID, "rows"})
	}
	return document
}

const columnChainSQL = "SELECT *, to_date(placed) AS placed_on\n" +
	"FROM (\n  SELECT * EXCEPT (`customer name`), lower(trim(`customer name`)) AS `customer name`\n" +
	"  FROM (\n    SELECT * EXCEPT (amount), coalesce(amount, 0 -- nothing ordered\n) AS amount\n" +
	"    FROM (\n      SELECT * EXCEPT (placed), CAST(placed AS TIMESTAMP) AS placed\n" +
	"      FROM (\n        SELECT * EXCEPT (rate)\n" +
	"        FROM (\n          SELECT * EXCEPT (`order`), `order` AS `customer name`\n"

func TestColumnStepsCompilePreviewAndSave(t *testing.T) {
	document := columnChain()
	result := Validate(t.Context(), document, Options{})
	if len(result.Problems) != 0 {
		t.Fatalf("problems %+v", result.Problems)
	}
	for nodeID, want := range map[string]string{
		"renamed": "id:int amount:int rate:float placed:string customer name:string",
		"dropped": "id:int amount:int placed:string customer name:string",
		"typed":   "id:int amount:int customer name:string placed:timestamp",
		"filled":  "id:int customer name:string placed:timestamp amount:int",
		"cleaned": "id:int placed:timestamp amount:int customer name:string",
		"dated":   "id:int placed:timestamp amount:int customer name:string placed_on:date",
	} {
		if got := columnText(result.Nodes[nodeID].Columns); got != want {
			t.Errorf("%s columns %s, want %s", nodeID, got, want)
		}
	}
	if !strings.Contains(result.SQL, columnChainSQL) {
		t.Fatalf("SQL %s", result.SQL)
	}

	report, err := PreviewNode(t.Context(), document, "dated", Options{}, DefaultPreviewBudget)
	if err != nil {
		t.Fatal(err)
	}
	var rows []string
	for _, sampled := range report.Step(report.Focus).Sample.Rows {
		var values []string
		for _, value := range sampled.Values {
			values = append(values, string(value))
		}
		rows = append(rows, strings.Join(values, " "))
	}
	if len(rows) != 2 || !strings.Contains(rows[0]+rows[1], `900 "ada"`) || !strings.Contains(rows[0]+rows[1], `0 "bob"`) {
		t.Fatalf("previewed rows %q", rows)
	}

	project := Project{Root: t.TempDir()}
	saved, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(saved.Path)
	if err != nil || string(data) != result.SQL {
		t.Fatalf("saved SQL %s, error %v", data, err)
	}

	// Reopen from the SQL alone, as after an edit outside the editor, and
	// with the saved layout. Both give back every step and field.
	imported, err := FromSQL("shop", string(data))
	if err != nil {
		t.Fatal(err)
	}
	loaded, _, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	for _, reopened := range []*Document{imported, loaded} {
		if len(reopened.Nodes) != len(document.Nodes) {
			t.Fatalf("reopened %d steps", len(reopened.Nodes))
		}
		for _, step := range document.Nodes {
			var match *Node
			for _, candidate := range reopened.Nodes {
				if candidate.Kind == step.Kind {
					match = candidate
				}
			}
			if match == nil {
				t.Fatalf("lost %s", step.Kind)
			}
			for field, value := range step.Fields {
				want := value
				if field == "value" {
					want = "0" // a comment does not survive the expression printer
				}
				if match.Fields[field] != want && reopened == imported {
					t.Errorf("%s.%s reopened as %q", step.Kind, field, match.Fields[field])
				}
				if match.Fields[field] != value && reopened == loaded {
					t.Errorf("%s.%s reloaded as %q", step.Kind, field, match.Fields[field])
				}
			}
		}
	}

	// The same plan, whether the editor or the reopened SQL wrote it.
	imported.original = nil
	before, err := CompileDraft(t.Context(), document, Options{})
	if err != nil {
		t.Fatal(err)
	}
	after, err := CompileDraft(t.Context(), imported, Options{})
	if err != nil || after.Table("orders").Fingerprint != before.Table("orders").Fingerprint {
		t.Fatalf("plan changed on reopen: %v", err)
	}

	// An edit changes only the tokens of the field edited.
	for _, edit := range []struct{ kind, field, value, from, into string }{
		{"cast_column", "type", "string", "CAST(placed AS TIMESTAMP)", "CAST(placed AS STRING)"},
		{"rename_column", "name", "buyer", "`order` AS `customer name`", "`order` AS buyer"},
		{"fill_missing", "value", "-1", "coalesce(amount, 0 -- nothing ordered\n)", "coalesce(amount, -1 -- nothing ordered\n)"},
		{"date_part", "part", "year", "to_date(placed)", "year(placed)"},
		{"drop_columns", "columns", "rate, id", "EXCEPT (rate)", "EXCEPT (rate, id)"},
	} {
		reopened, current, err := project.Load("shop")
		if err != nil {
			t.Fatal(err)
		}
		for _, step := range reopened.Nodes {
			if step.Kind == edit.kind {
				step.Fields[edit.field] = edit.value
			}
		}
		if edit.kind == "rename_column" {
			reopened.Lookup("cleaned").Fields["column"] = "buyer"
			edit.from, edit.into = "", ""
		}
		before, err := os.ReadFile(saved.Path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := project.Save(reopened, current); err != nil {
			t.Fatalf("%s: %v", edit.kind, err)
		}
		after, err := os.ReadFile(saved.Path)
		if err != nil {
			t.Fatal(err)
		}
		if edit.from != "" && string(after) != strings.Replace(string(before), edit.from, edit.into, 1) {
			t.Errorf("%s edit wrote\n%s", edit.kind, after)
		}
	}
}

// Only the exact shapes a column step writes reopen as that step. Any
// other select list keeps the step it had.
func TestColumnStepShapes(t *testing.T) {
	for _, test := range []struct{ items, kind string }{
		{"* EXCEPT (a, `b c`)", "drop_columns"},
		{"* EXCEPT (a), a AS b", "rename_column"},
		{"* EXCEPT (a), CAST(a AS BIGINT) AS a", "cast_column"},
		{"* EXCEPT (a), coalesce(a, 'none') AS a", "fill_missing"},
		{"* EXCEPT (a), upper(a) AS a", "clean_text"},
		{"* EXCEPT (a), upper(trim(a)) AS a", "clean_text"},
		{"*, hour(a) AS b", "date_part"},
		{"* EXCEPT (a), a AS a", "project"},
		{"* EXCEPT (a), b AS c", "project"},
		{"* EXCEPT (a), CAST(a AS INT) AS a", "project"},
		{"* EXCEPT (a), CAST(a AS DECIMAL(10, 2)) AS a", "project"},
		{"* EXCEPT (a), CAST(a AS BIGINT) AS b", "project"},
		{"* EXCEPT (a), coalesce(a, 1, 2) AS a", "project"},
		{"* EXCEPT (a), coalesce(b, 1) AS a", "project"},
		{"* EXCEPT (a), trim(lower(a)) AS a", "project"},
		{"* EXCEPT (a), ltrim(a) AS a", "project"},
		{"* EXCEPT (a, b), a AS c", "project"},
		{"src.* EXCEPT (a)", "project"},
		{"*, year(a + 1) AS b", "with_column"},
		{"*, date_trunc('month', a) AS b", "with_column"},
		{"*, a AS b", "with_column"},
	} {
		document, err := FromSQL("shop", "CREATE MATERIALIZED VIEW out AS SELECT "+test.items+" FROM read_files('x', format => 'json')")
		if err != nil {
			t.Fatalf("%s: %v", test.items, err)
		}
		if len(document.Nodes) != 3 || document.Nodes[1].Kind != test.kind {
			t.Errorf("%s reopened as %+v", test.items, document.Nodes)
		}
	}
}

// A name is quoted wherever it is written, so no column name can end the
// list it is in or change the query around it.
func TestColumnStepQuoting(t *testing.T) {
	for _, name := range []string{"select", "we`ird", "a), b AS (c", "x -- y", "naïve name"} {
		document := columnChain()
		document.Nodes[0].Fields["csv"] = "id,order\n1,x\n"
		document.Nodes = []*Node{document.Nodes[0], document.Nodes[1], document.Nodes[7]}
		document.Nodes[1].Fields["name"] = name
		document.Edges = []Edge{{"source", "rows", "renamed", "rows"}, {"renamed", "rows", "orders", "rows"}}
		result := Validate(t.Context(), document, Options{})
		if len(result.Problems) != 0 || columnText(result.Nodes["renamed"].Columns) != "id:int "+name+":string" {
			t.Fatalf("%q: columns %+v, problems %+v", name, result.Nodes["renamed"], result.Problems)
		}
		reopened, err := FromSQL("shop", result.SQL)
		if err != nil {
			t.Fatal(err)
		}
		if step := reopened.Nodes[1]; step.Kind != "rename_column" || step.Fields["column"] != "order" || step.Fields["name"] != name {
			t.Errorf("%q reopened as %+v", name, step)
		}
	}
}

// A typed field that ends in a line comment, in the middle of a line,
// cannot swallow what the editor writes after it.
func TestTrailingCommentEndsItsLine(t *testing.T) {
	document := demo(landing(t))
	document.Lookup("n_with").Fields["expression"] = "amount * rate -- in dollars"
	result := Validate(t.Context(), document, Options{})
	if len(result.Problems) != 0 || columnText(result.Nodes["n_with"].Columns) != "nodeID:int country:string amount:int rate:float amount_usd:float" {
		t.Fatalf("columns %+v, problems %+v", result.Nodes["n_with"].Columns, result.Problems)
	}
	reopened, err := FromSQL("shop", result.SQL)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range reopened.Nodes {
		if step.Kind == "with_column" && (step.Field("name") != "amount_usd" || step.Field("expression") != "amount * rate") {
			t.Errorf("reopened as %+v", step)
		}
	}
}

// A column step folds into the query around it like any other step, and
// the folded SQL reopens to the same plan.
func TestColumnStepFolding(t *testing.T) {
	source := "read_files('" + landing(t) + "', format => 'json')"
	for _, query := range []string{
		"SELECT * EXCEPT (country), country AS region FROM " + source + " WHERE amount > 500",
		"SELECT * FROM (SELECT * EXCEPT (rate) FROM " + source + ") WHERE amount > 500",
		"SELECT DISTINCT * EXCEPT (rate, nodeID) FROM " + source,
		"SELECT * EXCEPT (amount), CAST(amount AS DOUBLE) AS amount FROM (SELECT * EXCEPT (country), lower(country) AS country FROM " + source + ")",
		"SELECT region, sum(amount) AS total FROM (SELECT * EXCEPT (country), country AS region FROM " + source + ") GROUP BY region",
	} {
		document, err := FromSQL("shop", "CREATE MATERIALIZED VIEW orders AS "+query)
		if err != nil {
			t.Fatal(err)
		}
		original, err := CompileDraft(t.Context(), document, Options{})
		if err != nil {
			t.Fatal(err)
		}
		document.original = nil
		generated, err := document.Generate(Compact, nil)
		if err != nil {
			t.Fatal(err)
		}
		reopened, err := FromSQL("shop", generated.Text())
		if err != nil || !slices.ContainsFunc(reopened.Nodes, func(step *Node) bool {
			return step.Kind == "rename_column" || step.Kind == "drop_columns" || step.Kind == "cast_column"
		}) {
			t.Errorf("no column step in %s: %v", generated.Text(), err)
		}
		recompiled, err := CompileDraft(t.Context(), document, Options{})
		if err != nil || original.Table("orders").Fingerprint != recompiled.Table("orders").Fingerprint {
			t.Errorf("changed plan for %s: %v", query, err)
		}
	}
}

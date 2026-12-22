package editor

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

func projectionDraft(folder, items string) *Document {
	document := demo(folder)
	document.Nodes = []*Node{
		document.Lookup("n_read"),
		{NodeID: "derived", Kind: "project", Fields: fieldsOf("projections", items)},
		{NodeID: "orders", Kind: "streaming_table", Fields: fieldsOf("name", "orders")},
	}
	document.Edges = []Edge{{"n_read", "rows", "derived", "rows"}, {"derived", "rows", "orders", "rows"}}
	return document
}

func TestProjectionPreviewAndSave(t *testing.T) {
	document := projectionDraft(landing(t), "country AS region, amount * 2 AS doubled, coalesce(country, 'x,y;z') AS `from`")
	result := Validate(t.Context(), document, Options{})
	if len(result.Problems) != 0 || columnText(result.Nodes["derived"].Columns) != "region:string doubled:int from:string" {
		t.Fatalf("derived columns %+v, problems %+v", result.Nodes["derived"], result.Problems)
	}
	report, err := PreviewNode(t.Context(), document, "derived", Options{}, DefaultPreviewBudget)
	if err != nil {
		t.Fatal(err)
	}
	rows := report.Step(report.Focus).Sample.Rows
	if len(rows) != 3 || string(rows[0].Values[0]) != `"NO"` || string(rows[0].Values[1]) != "1800" || string(rows[0].Values[2]) != `"NO"` {
		t.Fatalf("unexpected projection %+v", rows)
	}

	project := Project{Root: t.TempDir()}
	saved, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	loaded, revision, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	if revision != saved.Revision || loaded.Lookup("derived") == nil || loaded.Lookup("derived").Field("projections") != document.Lookup("derived").Field("projections") {
		t.Fatalf("lost projection on reload: %+v", loaded)
	}
	data, err := os.ReadFile(saved.Path)
	if err != nil || string(data) != result.SQL {
		t.Fatalf("saved SQL %s, error %v", data, err)
	}
	imported, err := FromSQL("shop", string(data))
	if err != nil {
		t.Fatal(err)
	}
	imported.original = nil
	recompiled, err := CompileDraft(t.Context(), imported, Options{})
	if err != nil {
		t.Fatal(err)
	}
	before, err := CompileDraft(t.Context(), document, Options{})
	if err != nil || before.Table("orders").Fingerprint != recompiled.Table("orders").Fingerprint {
		t.Fatalf("projection changed after import: %v", err)
	}
}

func TestProjectionRejectsExtraSQL(t *testing.T) {
	folder := landing(t)
	for _, items := range []string{
		"country; CREATE STREAMING TABLE extra AS SELECT * FROM read_files('x')",
		"country FROM read_files('x') --",
		"country UNION SELECT amount", "country WHERE true", "country,",
		"amount AS total, (SELECT amount FROM orders) AS other",
		"coalesce((SELECT amount FROM orders), 0) AS other",
		"lag(amount) OVER (ORDER BY country) AS previous",
		"lead(amount, 2) OVER (ORDER BY country) AS following",
		"country, coalesce(sum(amount), 0) AS total", "read_files('x') AS other",
		"DISTINCT country", "amount AS value; --",
	} {
		t.Run(items, func(t *testing.T) {
			document := projectionDraft(folder, items)
			result := Validate(t.Context(), document, Options{})
			if len(result.Problems) != 1 || result.Problems[0].Node != "derived" || result.Problems[0].Field != "projections" || result.Nodes["orders"].State != StateBlocked || result.SQL != "" {
				t.Fatalf("unexpected validation %+v", result)
			}
			if _, err := PreviewNode(t.Context(), document, "derived", Options{}, DefaultPreviewBudget); err == nil {
				t.Fatal("preview accepted invalid projection")
			}
			if _, err := (Project{Root: t.TempDir()}).Save(document, ""); err == nil {
				t.Fatal("saved invalid projection")
			}
		})
	}
}

func TestProjectionDiagnostics(t *testing.T) {
	folder := landing(t)
	const prefix = "'🍂' AS label,\n  "
	for _, test := range []struct {
		item, phase string
		start, end  int
	}{
		{"amuont * 2 AS doubled", PhaseBind, 0, 6},
		{"amount +", PhaseParse, 8, 8},
		{"amount; SELECT 1", PhaseParse, 6, 6},
	} {
		result := Validate(t.Context(), projectionDraft(folder, prefix+test.item), Options{})
		if len(result.Problems) != 1 {
			t.Fatalf("%s: %+v", test.item, result.Problems)
		}
		issue := result.Problems[0]
		start := len([]rune(prefix)) + 1
		if issue.Node != "derived" || issue.Field != "projections" || issue.Phase != test.phase || !slices.Equal(issue.Span, []int{start + test.start, start + test.end}) {
			t.Errorf("%s: %+v", test.item, issue)
		}
	}
}

func TestEditProjectionKeepsComments(t *testing.T) {
	body := fmt.Sprintf("CREATE STREAMING TABLE orders AS select country AS region, amount /* scale */ * 2 AS doubled FROM read_files('%s', format => 'json'); -- orders", landing(t))
	document, err := FromSQL("shop", body)
	if err != nil {
		t.Fatal(err)
	}
	if result := Validate(t.Context(), document, Options{}); result.SQL != body {
		t.Fatalf("unchanged SQL %q, problems %+v", result.SQL, result.Problems)
	}
	document.Nodes[1].Fields["projections"] = "country AS region, amount * 3 AS doubled"
	result := Validate(t.Context(), document, Options{})
	if result.SQL != strings.Replace(body, "* 2", "* 3", 1) {
		t.Fatalf("edited SQL %q, problems %+v", result.SQL, result.Problems)
	}
	document.Nodes[1].Fields["projections"] = "country AS region, 0 AS doubled"
	if _, err := document.Generate(Compact, nil); err == nil || !strings.Contains(err.Error(), "comment") {
		t.Fatalf("lost comment: %v", err)
	}
}

func TestFilterRejectsQueryStepExpressions(t *testing.T) {
	field := Field{Name: "condition", Type: FieldExpression}
	for _, condition := range []string{"amount > (SELECT max(amount) FROM orders)", "lag(amount) OVER (ORDER BY country) IS NULL"} {
		if err := field.validate(condition); err == nil || !strings.Contains(err.Error(), "SQL query step") {
			t.Errorf("%s: %v", condition, err)
		}
	}
}

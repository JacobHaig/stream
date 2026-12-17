package editor

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestDistinctProjection(t *testing.T) {
	document := projectionDraft(landing(t), "country AS region, amount > 500 AS large")
	document.Nodes = append(document.Nodes, &Node{NodeID: "unique_rows", Kind: "distinct", Fields: fieldsOf()})
	document.Edges[1].FromNode = "unique_rows"
	document.Edges = append(document.Edges, Edge{"derived", "rows", "unique_rows", "rows"})
	result := Validate(t.Context(), document, Options{})
	if len(result.Problems) != 0 || !strings.Contains(result.SQL, "SELECT DISTINCT country AS region, amount > 500 AS large") {
		t.Fatalf("SQL %q, problems %+v", result.SQL, result.Problems)
	}
	report, err := PreviewNode(t.Context(), document, "unique_rows", Options{}, DefaultPreviewBudget)
	if err != nil {
		t.Fatal(err)
	}
	rows := report.Step(report.Focus).Sample.Rows
	var values []string
	for _, row := range rows {
		if row.Weight != 1 {
			t.Fatalf("duplicate weight %d", row.Weight)
		}
		values = append(values, string(row.Values[0])+" "+string(row.Values[1]))
	}
	slices.Sort(values)
	if !slices.Equal(values, []string{`"NO" true`, `"SE" false`}) {
		t.Fatalf("distinct rows %v", values)
	}
	project := Project{Root: t.TempDir()}
	saved, err := project.Save(document, "")
	if err != nil {
		t.Fatal(err)
	}
	reloaded, revision, err := project.Load("shop")
	if err != nil {
		t.Fatal(err)
	}
	if revision != saved.Revision || reloaded.Lookup("unique_rows") == nil || reloaded.Lookup("unique_rows").Kind != "distinct" {
		t.Fatal("lost distinct step")
	}
	reloaded.Lookup("derived").Fields["projections"] = "country AS region, amount > 750 AS large"
	updated, err := project.Save(reloaded, revision)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(updated.Path)
	if err != nil || string(data) != strings.Replace(result.SQL, "> 500", "> 750", 1) {
		t.Fatalf("edited SQL %q, error %v", data, err)
	}
}

func TestDistinctStepOrder(t *testing.T) {
	source := fmt.Sprintf("read_files('%s', format => 'json')", landing(t))
	for _, query := range []string{
		"SELECT DISTINCT * FROM " + source,
		"SELECT DISTINCT * FROM (SELECT DISTINCT * FROM " + source + ")",
		"SELECT country AS region FROM (SELECT DISTINCT * FROM " + source + ") WHERE amount > 500",
		"SELECT DISTINCT country, sum(amount) AS total FROM " + source + " GROUP BY country",
		"SELECT DISTINCT *, amount * 2 AS doubled FROM " + source,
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
		generated, err := CompileDraft(t.Context(), document, Options{})
		if err != nil || original.Table("orders").Fingerprint != generated.Table("orders").Fingerprint {
			t.Errorf("changed plan for %s: %v", query, err)
		}
	}
}

func TestDistinctListRanges(t *testing.T) {
	for _, test := range []struct{ list, kind, field, edit, want string }{
		{"country", "select", "columns", "amount", "amount"},
		{"country AS region", "project", "projections", "amount AS total", "amount AS total"},
		{"*, amount AS total", "with_column", "expression", "rate", "*, rate AS total"},
		{"country, sum(amount) AS total", "aggregate", "keys", "rate", "rate, sum(amount) AS total"},
	} {
		body := "CREATE MATERIALIZED VIEW orders AS SELECT DISTINCT /* keep */ " + test.list + " FROM read_files('x', format => 'json')"
		if test.kind == "aggregate" {
			body += " GROUP BY country"
		}
		document, err := FromSQL("shop", body)
		if err != nil {
			t.Fatal(err)
		}
		if document.Nodes[1].Kind != test.kind || document.Nodes[2].Kind != "distinct" {
			t.Fatalf("unexpected nodes for %s", body)
		}
		document.Nodes[1].Fields[test.field] = test.edit
		sql, err := document.Generate(Compact, nil)
		if err != nil {
			t.Fatal(err)
		}
		want := strings.Replace(body, test.list, test.want, 1)
		want = strings.Replace(want, "GROUP BY country", "GROUP BY rate", 1)
		if sql.Text() != want {
			t.Errorf("got %s, want %s", sql.Text(), want)
		}
	}
}

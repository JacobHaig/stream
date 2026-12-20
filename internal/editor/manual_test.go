package editor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/ast"
)

func TestManualRoundTrip(t *testing.T) {
	const original = "r'country,note\r\nNO,It''s cold\\snow\r\n'"
	const sql = "-- source\r\nCREATE STREAMING TABLE weather AS SELECT * FROM READ_MANUAL(/* keep */ " + original + ");\r\n"
	doc, err := FromSQL("shop", sql)
	if err != nil {
		t.Fatal(err)
	}
	source := doc.Nodes[0]
	if source.Kind != "read_manual" || source.Field("csv") != "country,note\r\nNO,It's cold\\snow\r\n" {
		t.Fatalf("%+v", source)
	}
	generated, err := doc.Generate(Compact, nil)
	if err != nil || generated.Text() != sql {
		t.Fatalf("unchanged: %+v %v", generated, err)
	}
	const rows = "country,note\r\nNO,\"it's 雪, \"\"cold\"\"\nnext line\"\r\nSE,\\n'); DROP TABLE weather; --  "
	source.Fields["csv"] = rows
	generated, err = doc.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(sql, original, ast.QuoteString(rows), 1) {
		t.Fatalf("edited: %+v %v", generated, err)
	}
	restored, err := FromSQL("shop", generated.Text())
	if err != nil || restored.Nodes[0].Field("csv") != rows || len(restored.Nodes) != 2 {
		t.Fatalf("reload: %+v %v", restored, err)
	}
}

func TestManualShape(t *testing.T) {
	for _, call := range []string{"read_manual()", "read_manual(123)", "read_manual(customer)", "read_manual('name', 'row')", "read_manual(csv => 'name')", "read_manual('')", "read_manual('name') AS something"} {
		document := roundTrips(t, "CREATE STREAMING TABLE customers AS SELECT * FROM "+call)
		if got := kindsOf(document); got != "sql streaming_table" {
			t.Errorf("%s: steps %s", call, got)
		}
	}
}

func TestManualValidation(t *testing.T) {
	doc, err := FromSQL("shop", "CREATE STREAMING TABLE customers AS SELECT * FROM read_manual('customer,name\\n1,Ada\\n2,Lin')")
	if err != nil {
		t.Fatal(err)
	}
	source := doc.Nodes[0]
	result := Validate(t.Context(), doc, Options{})
	if len(result.Problems) != 0 || columnText(result.Nodes[source.NodeID].Columns) != "customer:int name:string" {
		t.Fatalf("%+v", result)
	}
	report, err := PreviewNode(t.Context(), doc, source.NodeID, Options{}, PreviewBudget{Rows: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Sources) != 1 || !report.Sources[0].Truncated || report.Sources[0].Rows != 1 || report.WroteAnything {
		t.Fatalf("%+v", report)
	}
	for _, rows := range []string{"  ", "name,name\nAda,Lin", "customer,name\n1", "customer,name\n1,\"unclosed"} {
		source.Fields["csv"] = rows
		result := Validate(t.Context(), doc, Options{})
		if len(result.Problems) != 1 || result.Problems[0].Node != source.NodeID || result.Problems[0].Field != "csv" || result.Nodes[doc.Nodes[1].NodeID].State != StateBlocked || result.SQL != "" {
			t.Errorf("%q: %+v", rows, result)
		}
	}
}

func TestManualTableJoin(t *testing.T) {
	sql := fmt.Sprintf("CREATE MATERIALIZED VIEW orders AS SELECT * FROM %s AS left_rows JOIN read_manual('ref,name\\n1,Ada\\n2,Lin') AS right_rows ON left_rows.customer_id=right_rows.ref;", ast.QuoteIdent(catalogFixture(t)))
	doc, err := FromSQL("shop", sql)
	if err != nil {
		t.Fatal(err)
	}
	result := Validate(t.Context(), doc, Options{})
	if len(result.Problems) != 0 || result.SQL != sql {
		t.Fatalf("%+v", result)
	}
	if _, err := CompileDraft(t.Context(), doc, Options{}); err != nil {
		t.Fatal(err)
	}
	project := Project{Root: t.TempDir()}
	saved, err := project.Save(doc, "")
	if err != nil || saved.SQL != sql {
		t.Fatalf("save: %+v %v", saved, err)
	}
	reloaded, revision, err := project.Load("shop")
	if err != nil || revision != saved.Revision || reloaded.Lookup(doc.Nodes[1].NodeID).Field("csv") != "ref,name\n1,Ada\n2,Lin" {
		t.Fatalf("reload: %+v %v", reloaded, err)
	}
	report, err := PreviewNode(t.Context(), reloaded, doc.Nodes[2].NodeID, Options{}, PreviewBudget{})
	if err != nil {
		t.Fatal(err)
	}
	focus := report.Step(report.Focus)
	if len(report.Sources) != 2 || focus.RowsOut != 1 || fmt.Sprint(focus.Sample.Rows[0].Values) != `[2 2 "Lin"]` {
		t.Fatalf("read %+v, sample %+v", report.Sources, focus.Sample)
	}
}

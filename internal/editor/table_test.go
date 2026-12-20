package editor

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

func catalogFixture(t *testing.T) string {
	t.Helper()
	location := filepath.Join(t.TempDir(), "lake #100% ' `雪", "customers")
	writer, err := table.OpenWriter(t.Context(), location, table.WriterID{Pipeline: "upstream", Table: "customers"})
	if err != nil {
		t.Fatal(err)
	}
	schema := row.MustSchema(row.Column{Name: "customer_id", Kind: row.KindInt})
	first, second, third := row.Make(row.Int(1)), row.Make(row.Int(2)), row.Make(row.Int(3))
	for index, changes := range []zset.Batch[row.Row]{zset.Insert(first, second, third), zset.Delete(first)} {
		if _, _, err := writer.CommitRows(t.Context(), uint64(index+1), schema, changes); err != nil {
			t.Fatal(err)
		}
	}
	return location
}

func TestReadTablePreview(t *testing.T) {
	location := catalogFixture(t)
	relative := "./" + filepath.ToSlash(filepath.Join(filepath.Base(filepath.Dir(location)), "customers"))
	root := filepath.Dir(filepath.Dir(location))
	for _, path := range []string{location, relative} {
		sql := "CREATE MATERIALIZED VIEW copied AS SELECT * FROM STREAM(" + ast.QuoteIdent(path) + ");"
		doc, err := FromSQL("shop", sql)
		if err != nil {
			t.Fatal(err)
		}
		source := doc.Nodes[0]
		if source.Kind != "read_table" || source.Field("location") != path {
			t.Fatal(source)
		}
		options := Options{Root: root, Storage: t.TempDir()}
		result := Validate(t.Context(), doc, options)
		if len(result.Problems) > 0 || result.SQL != sql || columnText(result.Nodes[source.NodeID].Columns) != "customer_id:int" {
			t.Fatalf("%+v", result)
		}
		budget := PreviewBudget{Rows: 1}
		report, err := PreviewNode(t.Context(), doc, source.NodeID, options, budget)
		if err != nil {
			t.Fatal(err)
		}
		read := report.Sources[0]
		if !read.Contents || read.Bytes == 0 || read.Rows != 1 || !read.Truncated || report.WroteAnything || fmt.Sprint(report.Step(report.Focus).Sample.Rows[0].Values) != "[2]" {
			t.Fatalf("read %+v, focus %+v", read, report.Step(report.Focus).Sample)
		}
		budget.MaxBytes = read.Bytes
		if _, err := PreviewNode(t.Context(), doc, source.NodeID, options, budget); err != nil {
			t.Fatal(err)
		}
		budget.MaxBytes--
		if _, err := PreviewNode(t.Context(), doc, source.NodeID, options, budget); err == nil || !strings.Contains(err.Error(), "preview budget") {
			t.Fatalf("short budget: %v", err)
		}
	}
}

func TestTableJoinAndReference(t *testing.T) {
	location := catalogFixture(t)
	sql := fmt.Sprintf("CREATE STREAMING TABLE orders AS SELECT * FROM read_files(%s, format=>'json');\n"+
		"CREATE MATERIALIZED VIEW matches AS SELECT * FROM orders AS left_rows INNER JOIN /* keep */ %s AS `right_rows` ON left_rows.nodeID=right_rows.customer_id;", ast.QuoteString(landing(t)), ast.QuoteIdent(location))
	doc, err := FromSQL("shop", sql)
	if err != nil {
		t.Fatal(err)
	}
	if len(doc.Nodes) != 5 || doc.Nodes[2].Kind != "read_table" || doc.inputsOf()[doc.Nodes[3].NodeID][0] != doc.Nodes[1].NodeID {
		t.Fatalf("steps %+v edges %+v", doc.Nodes, doc.Edges)
	}
	result := Validate(t.Context(), doc, Options{})
	if len(result.Problems) != 0 || result.SQL != sql {
		t.Fatalf("%+v", result)
	}
	report, err := PreviewNode(t.Context(), doc, doc.Nodes[3].NodeID, Options{}, PreviewBudget{})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Sources) != 2 || report.Step(report.Focus).RowsOut != 2 {
		t.Fatalf("%+v", report)
	}
	next := "s3://lake/sales/`odd`' ;--?region=us"
	doc.Nodes[2].Fields["location"] = next
	generated, err := doc.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(sql, ast.QuoteIdent(location), ast.QuoteIdent(next), 1) {
		t.Fatalf("edit %+v %v", generated, err)
	}
}

func TestTableLocationRequired(t *testing.T) {
	// A name is a table of another pipeline. A qualified name or an alias
	// is kept as written.
	for name, want := range map[string]string{"unknown": "read_table materialized_view", "`unknown`": "read_table materialized_view",
		"other.orders": "sql materialized_view", "`./lake/a` AS unexpected": "sql materialized_view"} {
		if got := kindsOf(roundTrips(t, "CREATE MATERIALIZED VIEW copied AS SELECT * FROM "+name)); got != want {
			t.Errorf("%s: steps %s, want %s", name, got, want)
		}
	}
	doc, err := FromSQL("shop", "CREATE MATERIALIZED VIEW copied AS SELECT * FROM `./lake/customers`")
	if err != nil {
		t.Fatal(err)
	}
	doc.Nodes[0].Fields["location"] = "copied"
	result := Validate(t.Context(), doc, Options{})
	if len(result.Problems) != 1 || result.Problems[0].Field != "location" {
		t.Fatalf("%+v", result)
	}
}

func TestTableValidation(t *testing.T) {
	doc, err := FromSQL("shop", "CREATE STREAMING TABLE copied AS SELECT * FROM "+ast.QuoteIdent(catalogFixture(t)))
	if err != nil {
		t.Fatal(err)
	}
	result := Validate(t.Context(), doc, Options{})
	if len(result.Problems) != 1 || result.Problems[0].Node != doc.Nodes[1].NodeID || !strings.Contains(result.Problems[0].Message, "append-only") {
		t.Fatalf("streaming sink: %+v", result)
	}
	doc.Nodes[0].Fields["location"] = filepath.Join(t.TempDir(), "missing")
	result = Validate(t.Context(), doc, Options{})
	if len(result.Problems) != 1 || result.Problems[0].Field != "location" || result.Nodes[doc.Nodes[1].NodeID].State != StateBlocked {
		t.Fatalf("missing table: %+v", result)
	}
}

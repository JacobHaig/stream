package cli

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

// nestedProject writes a project that keeps the latest version of each
// order, reads its JSON body with from_json, and turns its items into rows
// with explode.
func nestedProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	write(t, filepath.Join(dir, "shop", "shop.sql"), `CREATE STREAMING TABLE orders;
CREATE FLOW changes AS AUTO CDC INTO orders
  FROM STREAM read_files('landing/', format => 'json')
  KEYS (id) SEQUENCE BY seq STORED AS SCD TYPE 1;

CREATE MATERIALIZED VIEW parsed AS
SELECT id, from_json(body, 'customer STRUCT<name: STRING>, items ARRAY<STRUCT<sku: STRING, qty: INT, price: DECIMAL(10,2)>>') AS doc
FROM orders;

CREATE MATERIALIZED VIEW lines AS
SELECT id, doc.customer.name AS customer, posexplode(doc.items) FROM parsed;

CREATE MATERIALIZED VIEW sku_totals AS
SELECT col.sku AS sku, sum(col.qty) AS qty, sum(col.qty * col.price) AS amount, to_json(max(col)) AS largest
FROM lines GROUP BY col.sku;
`)
	t.Chdir(dir)
	return dir
}

// TestSQLNestedJSON: from_json, field access and explode run end to end
// through stream run and stream show. The tables keep their nested values
// on disk, show them as JSON, and after an update and a delete the views
// match a full refresh.
func TestSQLNestedJSON(t *testing.T) {
	dir := nestedProject(t)
	write(t, filepath.Join(dir, "landing", "a.jsonl"),
		`{"id":1,"seq":1,"body":{"customer":{"name":"ann"},"items":[{"sku":"pen","qty":2,"price":1.25},{"sku":"ink","qty":1,"price":"7.10"}]}}`+"\n"+
			`{"id":2,"seq":1,"body":{"customer":{"name":"bob"},"items":[{"sku":"pen","qty":10,"price":1.2}]}}`+"\n"+
			`{"id":3,"seq":1,"body":"not json"}`+"\n")
	runCLI(t, "run", dir, "--once")
	first := runCLI(t, "show", "sku_totals", "--dir", dir)
	for _, want := range []string{"pen", "12", "14.50", "ink", "7.10"} {
		if !strings.Contains(first, want) {
			t.Errorf("sku_totals does not show %s:\n%s", want, first)
		}
	}

	// Order 1 loses its ink and buys more pens; order 2 is deleted.
	write(t, filepath.Join(dir, "landing", "b.jsonl"),
		`{"id":1,"seq":2,"body":{"customer":{"name":"ann"},"items":[{"sku":"pen","qty":3,"price":1.25}]}}`+"\n"+
			`{"id":2,"seq":2,"body":{"customer":{"name":"bob"},"items":[]}}`+"\n")
	runCLI(t, "run", dir, "--once")
	incremental := shownRows(runCLI(t, "show", "sku_totals", "--dir", dir))
	if strings.Contains(incremental, "ink") || !strings.Contains(incremental, "3.75") {
		t.Errorf("after the update sku_totals is not one line of 3 pens for 3.75:\n%s", incremental)
	}
	lines := runCLI(t, "show", "lines", "--dir", dir)
	if strings.Contains(lines, "bob") || !strings.Contains(lines, "ann") {
		t.Errorf("lines still holds the old items of order 2, or lost order 1:\n%s", lines)
	}

	// The schema names the nested types, and JSON output is real JSON.
	schema := runCLI(t, "show", "parsed", "--dir", dir, "--schema")
	if !strings.Contains(schema, "struct<customer:struct<name:string>,items:array") {
		t.Errorf("the schema of parsed does not show the nested type:\n%s", schema)
	}
	var shown struct {
		Columns []struct{ Name, Type string } `json:"schema"`
		Rows    []map[string]json.RawMessage
	}
	if err := json.Unmarshal([]byte(runCLI(t, "show", "parsed", "--dir", dir, "--json")), &shown); err != nil {
		t.Fatal(err)
	}
	if len(shown.Columns) != 2 || !strings.HasPrefix(shown.Columns[1].Type, "struct<customer:") {
		t.Errorf("columns: %+v", shown.Columns)
	}
	documents := map[string]string{}
	for _, shownRow := range shown.Rows {
		var compact bytes.Buffer
		if err := json.Compact(&compact, shownRow["doc"]); err != nil {
			t.Fatal(err)
		}
		documents[string(shownRow["id"])] = compact.String()
	}
	want := map[string]string{
		"1": `{"customer":{"name":"ann"},"items":[{"sku":"pen","qty":3,"price":"1.25"}]}`,
		"2": `{"customer":{"name":"bob"},"items":[]}`,
		"3": `null`,
	}
	for orderID, document := range want {
		if documents[orderID] != document {
			t.Errorf("parsed --json, order %s: %s, want %s", orderID, documents[orderID], document)
		}
	}

	runCLI(t, "run", dir, "--once", "--full-refresh", "all")
	if refreshed := shownRows(runCLI(t, "show", "sku_totals", "--dir", dir)); refreshed != incremental {
		t.Errorf("the incremental view differs from a full refresh:\n%s\nfull refresh:\n%s", incremental, refreshed)
	}
}

// TestSQLNestedJSONErrorNamesTheLine: a misspelt field fails validation
// with the file and line, and suggests the field.
func TestSQLNestedJSONErrorNamesTheLine(t *testing.T) {
	dir := nestedProject(t)
	write(t, filepath.Join(dir, "landing", "a.jsonl"), `{"id":1,"seq":1,"body":{"items":[]}}`+"\n")
	write(t, filepath.Join(dir, "shop", "more.sql"), "CREATE MATERIALIZED VIEW names AS\nSELECT doc.custmer.name FROM parsed;\n")
	code, out := runStream(t, "validate", dir)
	if code == 0 || !strings.Contains(out, "more.sql:2:8") || !strings.Contains(out, "did you mean customer?") {
		t.Errorf("validate (exit %d) does not name the line and the field:\n%s", code, out)
	}
}

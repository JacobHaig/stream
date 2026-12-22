package editor

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/ast"
)

// roundTrips reads SQL into a document and checks both directions of the
// round trip: saving the document without a change gives the same bytes,
// and the SQL the document writes on its own, with no text to keep, reads
// back as the same steps.
func roundTrips(t *testing.T, sql string) *Document {
	t.Helper()
	document, err := FromSQL("shop", sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	saved, err := document.Generate(Compact, nil)
	if err != nil || saved.Text() != sql {
		t.Fatalf("%s: saved without a change as %q, %v", sql, saved.Text(), err)
	}
	written := fresh(document)
	generated, err := written.Generate(Compact, nil)
	if err != nil {
		t.Fatalf("%s: the document alone does not write SQL: %v", sql, err)
	}
	again, err := FromSQL("shop", generated.Text())
	if err != nil || !again.original.sameSteps(document.original) {
		t.Fatalf("%s: the document alone writes\n%s\nwhich reads back as other steps: %v", sql, generated.Text(), err)
	}
	return document
}

// fresh is a copy of a document with no SQL text to keep.
func fresh(document *Document) *Document {
	copied := &Document{SchemaVersion: document.SchemaVersion, Pipeline: document.Pipeline, Edges: document.Edges}
	for _, node := range document.Nodes {
		fields := map[string]string{}
		for name, value := range node.Fields {
			fields[name] = value
		}
		copied.Nodes = append(copied.Nodes, &Node{NodeID: node.NodeID, Kind: node.Kind, Position: node.Position, Fields: fields})
	}
	return copied
}

// kindsOf lists the kinds of a document's steps, in the order they were read.
func kindsOf(document *Document) string {
	kinds := make([]string, len(document.Nodes))
	for index, node := range document.Nodes {
		kinds[index] = node.Kind
	}
	return strings.Join(kinds, " ")
}

// stepOf returns the only step of a kind.
func stepOf(t *testing.T, document *Document, kind string) *Node {
	t.Helper()
	var found *Node
	for _, node := range document.Nodes {
		if node.Kind == kind {
			if found != nil {
				t.Fatalf("two %s steps: %s", kind, kindsOf(document))
			}
			found = node
		}
	}
	if found == nil {
		t.Fatalf("no %s step: %s", kind, kindsOf(document))
	}
	return found
}

// shop writes the orders of the landing folder and a lookup of countries,
// the two tables the tests below read.
func shop(t *testing.T) string {
	t.Helper()
	return "CREATE STREAMING TABLE orders AS SELECT * FROM read_files(" + ast.QuoteString(landing(t)) + ", format => 'json');\n" +
		"CREATE MATERIALIZED VIEW countries AS SELECT * FROM read_manual('country,name\nNO,Norway\nSE,Sweden');\n"
}

// outputNamed returns the output step that writes a table.
func outputNamed(t *testing.T, document *Document, name string) *Node {
	t.Helper()
	for _, node := range document.Nodes {
		if Kinds[node.Kind].Group == GroupSink && node.Field("name") == name {
			return node
		}
	}
	t.Fatalf("no output %s in %s", name, kindsOf(document))
	return nil
}

// errorsOf validates a document and returns its errors.
func errorsOf(t *testing.T, document *Document) []Problem {
	t.Helper()
	return Validate(t.Context(), document, Options{Storage: t.TempDir()}).Errors()
}

// Expectations, table rules and table options are fields of the output
// step. A change to one rewrites only its own text, and one that was not
// there is added where SQL wants it.
func TestExpectationsAreFieldsOfTheOutput(t *testing.T) {
	head := shop(t)
	sql := head + "-- the big orders\nCREATE OR REFRESH MATERIALIZED VIEW big (\n  CONSTRAINT positive EXPECT (amount > 0) ON VIOLATION DROP ROW, -- keep this\n" +
		"  CONSTRAINT known GATE (row_count() > 0)\n)\nCOMMENT 'large' TBLPROPERTIES ('pipelines.reset.allowed' = 'false') AS\nSELECT * FROM orders WHERE amount > 500;\n"
	document := roundTrips(t, sql)
	big := outputNamed(t, document, "big")
	if !strings.Contains(big.Fields["expectations"], "CONSTRAINT known GATE") || big.Fields["options"] != "TBLPROPERTIES ('pipelines.reset.allowed' = 'false')" {
		t.Fatalf("fields %q", big.Fields)
	}
	if problems := errorsOf(t, document); len(problems) > 0 {
		t.Fatalf("%+v", problems)
	}
	big.Fields["expectations"] = strings.Replace(big.Fields["expectations"], "DROP ROW", "FAIL UPDATE", 1)
	generated, err := document.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(sql, "DROP ROW", "FAIL UPDATE", 1) {
		t.Fatalf("edited:\n%s\n%v", generated.Text(), err)
	}
	// An expectation the planner cannot bind is underlined in its field.
	big.Fields["expectations"] = "CONSTRAINT positive EXPECT (amout > 0)"
	problems := errorsOf(t, document)
	if len(problems) != 1 || problems[0].Field != "expectations" || underlined(t, document, problems[0]) != "amout" {
		t.Fatalf("%+v", problems)
	}

	// Added to an output that had none, after its name and before its
	// comment, and taken away again.
	plain := head + "CREATE MATERIALIZED VIEW big COMMENT 'large' AS SELECT * FROM orders;\n"
	document = roundTrips(t, plain)
	big = outputNamed(t, document, "big")
	big.Fields["expectations"] = "CONSTRAINT positive EXPECT (amount > 0)"
	big.Fields["options"] = "CLUSTER BY (country)"
	generated, err = document.Generate(Compact, nil)
	want := head + "CREATE MATERIALIZED VIEW big (\n  CONSTRAINT positive EXPECT (amount > 0)\n) COMMENT 'large'\nCLUSTER BY (country) AS SELECT * FROM orders;\n"
	if err != nil || generated.Text() != want {
		t.Fatalf("added:\n%s\nwant\n%s\n%v", generated.Text(), want, err)
	}
	if problems := errorsOf(t, document); len(problems) > 0 {
		t.Fatalf("%+v", problems)
	}
	big.Fields["expectations"], big.Fields["options"] = "", ""
	generated, err = document.Generate(Compact, nil)
	if err != nil || strings.Contains(generated.Text(), "CONSTRAINT") || strings.Contains(generated.Text(), "CLUSTER") {
		t.Fatalf("removed:\n%s\n%v", generated.Text(), err)
	}
}

// A field of SQL is checked in the place it is written, and an error is
// placed in the field.
func TestSQLFieldsAreCheckedWhereTheyGo(t *testing.T) {
	sink := Kinds["materialized_view"]
	field := func(kind *Kind, name string) Field {
		for _, field := range kind.Fields {
			if field.Name == name {
				return field
			}
		}
		t.Fatalf("no field %s.%s", kind.Name, name)
		return Field{}
	}
	for _, check := range []struct {
		field Field
		value string
		want  string
	}{
		{field(sink, "expectations"), "CONSTRAINT positive EXPECT (amount > 0)", ""},
		{field(sink, "expectations"), "CONSTRAINT positive EXPECT amount > 0", "expected"},
		{field(sink, "expectations"), "a INT) AS SELECT 2; CREATE MATERIALIZED VIEW b (c INT", "close each bracket"},
		{field(sink, "options"), "TBLPROPERTIES ('a' = 'b')", ""},
		{field(sink, "options"), "COMMENT 'x'", "Comment field"},
		{field(Kinds["read_files"], "options"), "ingestMode => 'permissive', skipMode => 'record'", ""},
		{field(Kinds["read_files"], "options"), "format => 'csv'", "its own field"},
		{field(Kinds["read_files"], "options"), "'other'", "name => value"},
		{field(Kinds["sql"], "query"), "SELECT * FROM orders HAVING count(*) > 1", ""},
		{field(Kinds["sql"], "query"), "SELECT * FROM", "expected"},
		{field(Kinds["sql_statement"], "statement"), "CREATE STREAMING TABLE customers", ""},
		{field(Kinds["sql_statement"], "statement"), "CREATE STREAMING TABLE a; CREATE STREAMING TABLE b", "one statement"},
		{field(Kinds["read_table"], "location"), "orders", ""},
		{field(Kinds["read_table"], "location"), "ingest.orders", "one table"},
	} {
		err := check.field.validate(check.value)
		if check.want == "" && err != nil || check.want != "" && (err == nil || !strings.Contains(err.Error(), check.want)) {
			t.Errorf("%s %q: %v, want %q", check.field.Name, check.value, err, check.want)
		}
	}
	document := &Document{SchemaVersion: DocumentVersion, Pipeline: "shop", Nodes: []*Node{
		{NodeID: "n_sql", Kind: "sql", Fields: fieldsOf("query", "SELECT * FROM orders WHERE")},
		{NodeID: "n_out", Kind: "materialized_view", Fields: fieldsOf("name", "out")},
	}, Edges: []Edge{{"n_sql", "rows", "n_out", "rows"}}}
	problems := errorsOf(t, document)
	if len(problems) != 1 || problems[0].Node != "n_sql" || problems[0].Field != "query" || problems[0].Span[0] != len("SELECT * FROM orders WHERE") {
		t.Fatalf("%+v", problems)
	}
}

// A join is drawn as a join step in every form the grammar has: with or
// without names for its sides, with ON or USING, and of every type. A
// chain of joins is a chain of join steps that writes back flat.
func TestJoinsOfAnyForm(t *testing.T) {
	head := shop(t)
	for query, want := range map[string]string{
		"SELECT * FROM orders JOIN countries ON orders.country = countries.country":                                     "inner||orders.country = countries.country|",
		"SELECT * FROM orders AS o LEFT JOIN countries c ON lower(o.country) = lower(c.country) AND o.amount > 2":       "left|o c|lower(o.country) = lower(c.country) AND o.amount > 2|",
		"SELECT * FROM orders JOIN countries USING (country)":                                                           "inner|||country",
		"SELECT * FROM orders LEFT SEMI JOIN countries ON orders.country = countries.country":                           "semi||orders.country = countries.country|",
		"SELECT * FROM orders ANTI JOIN countries ON orders.country = countries.country":                                "anti||orders.country = countries.country|",
		"SELECT * FROM orders CROSS JOIN countries":                                                                     "cross|||",
		"SELECT * FROM orders, countries":                                                                               "cross|||",
		"SELECT * FROM orders FULL OUTER JOIN countries AS `the countries` ON orders.country = `the countries`.country": "full| the countries|orders.country = `the countries`.country|",
	} {
		document := roundTrips(t, head+"CREATE MATERIALIZED VIEW joined AS "+query+";\n")
		join := stepOf(t, document, "join")
		got := join.Fields["kind"] + "|" + strings.TrimSpace(join.Fields["left_alias"]+" "+join.Fields["right_alias"]) + "|" + join.Fields["on"] + "|" + join.Fields["using"]
		if join.Fields["left_alias"] == "" && join.Fields["right_alias"] != "" {
			got = join.Fields["kind"] + "| " + join.Fields["right_alias"] + "|" + join.Fields["on"] + "|" + join.Fields["using"]
		}
		if got != want {
			t.Errorf("%s: %s, want %s", query, got, want)
		}
	}

	// The planner takes the joins it supports without aliases.
	document := roundTrips(t, head+"CREATE MATERIALIZED VIEW joined AS SELECT orders.amount, countries.name FROM orders JOIN countries ON orders.country = countries.country;\n")
	if problems := errorsOf(t, document); len(problems) > 0 {
		t.Fatalf("%+v", problems)
	}

	// A chain: a JOIN b ON ... JOIN c ON .... Each condition is its own
	// field, and a change to one rewrites only that condition.
	chain := head + "CREATE MATERIALIZED VIEW chained AS SELECT orders.amount, first.name\nFROM orders JOIN countries AS first ON orders.country = first.country\n" +
		"LEFT JOIN countries AS second ON first.name = second.name /* keep */ WHERE orders.amount > 1;\n"
	document = roundTrips(t, chain)
	var joins []*Node
	for _, node := range document.Nodes {
		if node.Kind == "join" {
			joins = append(joins, node)
		}
	}
	if len(joins) != 2 || joins[0].Fields["on"] != "orders.country = first.country" || joins[1].Fields["on"] != "first.name = second.name" {
		t.Fatalf("joins %s", kindsOf(document))
	}
	if problems := errorsOf(t, document); len(problems) > 0 {
		t.Fatalf("%+v", problems)
	}
	joins[1].Fields["on"] = "first.name = second.name AND second.country <> 'DK'"
	generated, err := document.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(chain, "first.name = second.name", joins[1].Fields["on"], 1) {
		t.Fatalf("edited chain:\n%s\n%v", generated.Text(), err)
	}
	// A type with no word of its own (JOIN) changes by writing the
	// statement again.
	joins[0].Fields["kind"] = "left"
	generated, err = document.Generate(Compact, nil)
	if err != nil || !strings.Contains(generated.Text(), "FROM orders LEFT JOIN countries AS first ON orders.country = first.country LEFT JOIN countries AS second") {
		t.Fatalf("changed type:\n%s\n%v", generated.Text(), err)
	}

	// A condition and matching columns together, or a condition on a
	// cross join, are a problem of the step.
	for kind, fields := range map[string][2]string{"inner": {"a.x = b.x", "x"}, "cross": {"a.x = b.x", ""}, "left": {"", ""}} {
		join := &Node{NodeID: "n_join", Kind: "join", Fields: fieldsOf("kind", kind, "on", fields[0], "using", fields[1])}
		if joinCondition(join) == nil {
			t.Errorf("%s join with on %q and using %q is accepted", kind, fields[0], fields[1])
		}
	}
}

// A query the canvas cannot draw becomes a SQL query step that feeds the
// output, and it compiles to the same plan. It may name the pipeline's
// own tables, and a subquery the canvas cannot draw becomes a step of its
// own inside a drawn query.
func TestASQLStepKeepsWhatTheCanvasCannotDraw(t *testing.T) {
	head := shop(t)
	having := "CREATE MATERIALIZED VIEW busy AS\nSELECT country, count(*) AS orders FROM orders GROUP BY country HAVING count(*) > 1;\n"
	document := roundTrips(t, head+having)
	if got := kindsOf(document); got != "read_files streaming_table read_manual materialized_view sql materialized_view" {
		t.Fatalf("steps %s", got)
	}
	result := Validate(t.Context(), document, Options{Storage: t.TempDir()})
	busy := document.Nodes[len(document.Nodes)-1]
	if len(result.Errors()) > 0 || columnText(result.Nodes[busy.NodeID].Columns) != "country:string orders:int" {
		t.Fatalf("%+v %+v", result.Problems, result.Nodes[busy.NodeID])
	}
	before, err := CompileDraft(t.Context(), document, Options{Storage: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	after, err := CompileDraft(t.Context(), fresh(document), Options{Storage: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if before.Table("busy").Fingerprint != after.Table("busy").Fingerprint {
		t.Fatal("the SQL query step changed the plan")
	}
	sql := stepOf(t, document, "sql")
	sql.Fields["query"] = strings.Replace(sql.Fields["query"], "> 1", "> 2", 1)
	generated, err := document.Generate(Compact, nil)
	if err != nil || generated.Text() != head+strings.Replace(having, "> 1", "> 2", 1) {
		t.Fatalf("edited:\n%s\n%v", generated.Text(), err)
	}

	nested := "CREATE MATERIALIZED VIEW matched AS\nSELECT * FROM orders AS o JOIN (SELECT country FROM countries ORDER BY country LIMIT 1) AS c ON o.country = c.country;\n"
	document = roundTrips(t, head+nested)
	if got := kindsOf(document); !strings.HasSuffix(got, "sql join materialized_view") {
		t.Fatalf("steps %s", got)
	}
	if stepOf(t, document, "sql").Fields["query"] != "SELECT country FROM countries ORDER BY country LIMIT 1" {
		t.Fatalf("query %q", stepOf(t, document, "sql").Fields)
	}
}

// A statement the canvas cannot draw becomes a SQL statement step, and a
// drawn query reads the table it writes by name.
func TestASQLStatementStepKeepsAFlow(t *testing.T) {
	folder := filepath.Join(t.TempDir(), "customers")
	if err := os.MkdirAll(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(folder, "1.csv"), []byte("id,region,op,seq\n1,north,upsert,1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sql := "CREATE OR REFRESH STREAMING TABLE customers;\n\nCREATE FLOW customers_cdc AS AUTO CDC INTO customers\nFROM STREAM read_files(" +
		ast.QuoteString(filepath.ToSlash(folder)) + ", format => 'csv')\nKEYS (id)\nAPPLY AS DELETE WHEN op = 'delete'\nSEQUENCE BY seq\nCOLUMNS * EXCEPT (op, seq);\n\n" +
		"CREATE MATERIALIZED VIEW regions AS SELECT region, count(*) AS customers FROM customers GROUP BY region;\n"
	document := roundTrips(t, sql)
	if got := kindsOf(document); got != "sql_statement sql_statement read_table aggregate materialized_view" {
		t.Fatalf("steps %s", got)
	}
	result := Validate(t.Context(), document, Options{Storage: t.TempDir()})
	if len(result.Errors()) > 0 || columnText(result.Nodes[document.Nodes[0].NodeID].Columns) != "id:int region:string" {
		t.Fatalf("%+v %+v", result.Problems, result.Nodes[document.Nodes[0].NodeID])
	}
	if !strings.Contains(result.SQL, "AUTO CDC INTO customers") {
		t.Fatalf("SQL %s", result.SQL)
	}
	// The flow is edited as text, in place.
	flow := document.Nodes[1]
	flow.Fields["statement"] += "\nSTORED AS SCD TYPE 2"
	generated, err := document.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(sql, "COLUMNS * EXCEPT (op, seq);", "COLUMNS * EXCEPT (op, seq)\nSTORED AS SCD TYPE 2;", 1) {
		t.Fatalf("edited:\n%s\n%v", generated.Text(), err)
	}
}

// A {{name}} reference stays as it is written. Outside a string the SQL
// grammar does not know it, so its statement is kept as text; in a
// string it is part of the value of a drawn field.
func TestReferencesStayIntact(t *testing.T) {
	sql := "CREATE STREAMING TABLE orders AS SELECT * FROM read_files('{{landing}}/orders', format => 'json');\n" +
		"CREATE MATERIALIZED VIEW big AS SELECT * FROM orders WHERE amount > {{ min_amount }} LIMIT {{rows}};\n"
	document := roundTrips(t, sql)
	if got := kindsOf(document); got != "read_files streaming_table sql_statement" {
		t.Fatalf("steps %s", got)
	}
	if document.Nodes[0].Fields["folder"] != "{{landing}}/orders" || !strings.Contains(document.Nodes[2].Fields["statement"], "{{ min_amount }} LIMIT {{rows}}") {
		t.Fatalf("fields %q %q", document.Nodes[0].Fields, document.Nodes[2].Fields)
	}
	document.Nodes[0].Fields["format"] = "csv"
	generated, err := document.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(sql, "'json'", "'csv'", 1) {
		t.Fatalf("edited:\n%s\n%v", generated.Text(), err)
	}
}

// A statement kept as text because it holds a reference can be edited:
// the edit is narrowed to the tokens that changed, a reference is one
// token, and two references of the same length are told apart by their
// text.
func TestEditStatementWithReferences(t *testing.T) {
	sql := "CREATE MATERIALIZED VIEW big AS SELECT id FROM read_files('landing/', format => 'json') -- kept\n" +
		"WHERE {{secret:api_token}} <> 'x' AND amount > 500;\n"
	document := roundTrips(t, sql)
	statement := document.Nodes[len(document.Nodes)-1]
	if !strings.Contains(statement.Fields["statement"], "{{secret:api_token}}") {
		t.Fatalf("steps %s: %q", kindsOf(document), statement.Fields)
	}
	statement.Fields["statement"] = strings.Replace(statement.Fields["statement"], "{{secret:api_token}}", "{{secret:adm_token}}", 1)
	generated, err := document.Generate(Compact, nil)
	if err != nil || generated.Text() != strings.Replace(sql, "api_token", "adm_token", 1) {
		t.Fatalf("edited:\n%s\n%v", generated.Text(), err)
	}
}

// The editor still refuses SQL it could not give back: a file that does
// not parse, and two outputs with one name.
func TestStillRefused(t *testing.T) {
	if _, err := FromSQL("shop", "CREATE MATERIALIZED VIEW a AS SELECT FROM"); err == nil {
		t.Error("a file that does not parse opened")
	}
	if _, err := FromSQL("shop", "CREATE MATERIALIZED VIEW a AS SELECT 1 AS one; CREATE MATERIALIZED VIEW a AS SELECT 2 AS two"); !errors.Is(err, errUnsupportedShape) {
		t.Errorf("two outputs with one name: %v", err)
	}
}

// A join saved before a side could be left without a name has no fields
// for the names, and still names its inputs left_rows and right_rows.
func TestAnOlderJoinKeepsItsNames(t *testing.T) {
	document := joinDemo(landing(t))
	for _, node := range document.Nodes {
		if node.Kind == "join" {
			delete(node.Fields, "left_alias")
			delete(node.Fields, "right_alias")
		}
	}
	generated, err := document.Generate(Compact, nil)
	if err != nil || !strings.Contains(generated.Text(), " AS left_rows ") || !strings.Contains(generated.Text(), " AS right_rows") {
		t.Fatalf("%s\n%v", generated.Text(), err)
	}
	if problems := errorsOf(t, document); len(problems) > 0 {
		t.Fatalf("%+v", problems)
	}
}

// The SQL that people port first opens: a temporary view is a SQL
// statement step, and a query with IN or EXISTS, a window function or
// GROUP BY window() is a SQL query step, or a SQL query step inside drawn
// steps. Each validates, and the document alone writes the same plans.
func TestThePortedSQLOpens(t *testing.T) {
	sql := shop(t) + "CREATE TEMPORARY VIEW timed AS SELECT *, to_timestamp('2026-01-01 10:20:00') AS ts FROM orders;\n" +
		"CREATE MATERIALIZED VIEW known AS SELECT * FROM orders WHERE country IN (SELECT country FROM countries);\n" +
		"CREATE MATERIALIZED VIEW unknown AS SELECT * FROM orders AS o WHERE NOT EXISTS (SELECT 1 FROM countries AS c WHERE c.country = o.country);\n" +
		"CREATE MATERIALIZED VIEW neighbours AS SELECT amount, lag(amount) OVER (ORDER BY country) AS previous, lead(amount) OVER (ORDER BY country) AS following FROM orders;\n" +
		"CREATE MATERIALIZED VIEW totals AS SELECT country, (SELECT count(*) FROM countries) AS n FROM orders;\n" +
		"CREATE MATERIALIZED VIEW filtered AS SELECT * FROM orders WHERE amount < (SELECT max(amount) FROM orders);\n" +
		"CREATE MATERIALIZED VIEW biggest AS SELECT * FROM orders QUALIFY row_number() OVER (PARTITION BY country ORDER BY amount DESC) = 1;\n" +
		"CREATE MATERIALIZED VIEW smallest AS SELECT nodeID, country FROM (SELECT *, row_number() OVER (PARTITION BY country ORDER BY amount) AS rn FROM orders) WHERE rn = 1;\n" +
		"CREATE MATERIALIZED VIEW hourly AS SELECT window.start, count(*) AS orders FROM timed GROUP BY window(ts, '1 hour');\n"
	document := roundTrips(t, sql)
	if got := stepOf(t, document, "sql_statement").Fields["statement"]; !strings.HasPrefix(got, "CREATE TEMPORARY VIEW timed") {
		t.Fatalf("statement %q", got)
	}
	if problems := errorsOf(t, document); len(problems) > 0 {
		t.Fatalf("%+v", problems)
	}
	before, err := CompileDraft(t.Context(), document, Options{Storage: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	after, err := CompileDraft(t.Context(), fresh(document), Options{Storage: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"known", "unknown", "biggest", "smallest", "hourly", "neighbours", "totals", "filtered"} {
		if before.Table(name) == nil || before.Table(name).Fingerprint != after.Table(name).Fingerprint {
			t.Errorf("table %s: the document alone writes another plan", name)
		}
	}
}

package parser_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
)

func TestErrorMessageWithCaret(t *testing.T) {
	src := "CREATE OR REFRESH MATERIALIZED VIEW daily AS\nSELECT day,\n  count(*) FORM page_views\nGROUP BY day"
	_, err := parser.ParseFile("silver.sql", src)
	want := `silver.sql:3:12: expected FROM, found "FORM"
 3 |   count(*) FORM page_views
   |            ^
hint: did you mean FROM?`
	if err == nil || err.Error() != want {
		t.Fatalf("got\n%v\nwant\n%s", err, want)
	}
	var e *token.Error
	if !errors.As(err, &e) || e.Pos.Line != 3 || e.Pos.Col != 12 || e.Hint != "did you mean FROM?" {
		t.Fatalf("error fields: %+v", e)
	}
}

// TestErrors checks the first line and the hint of many errors.
func TestErrors(t *testing.T) {
	tests := []struct{ src, msg, hint string }{
		// Time travel.
		{"SELECT * FROM t AT (VERSOIN => 2)", `1:21: expected VERSION, TIMESTAMP or TAG after AT (, found "VERSOIN"`, "AT (VERSION => 2), AT (TIMESTAMP => '2026-12-01 10:00:00') or AT (TAG => 'name')"},
		{"SELECT * FROM read_files('/x') AT (VERSION => 2)", `1:32: AT (...) reads an older version of a stored table; a table function has no versions`, "for the changes of a range of versions, use table_changes('table', first, last)"},
		// Misspelled keywords.
		{"SELECT a FORM t", `1:10: expected FROM, found "FORM"`, "did you mean FROM?"},
		{"SELECT * FORM t", `1:10: expected FROM, found "FORM"`, "did you mean FROM?"},
		{"SELECT a FROM t WEHRE x = 1", `1:17: expected WHERE, found "WEHRE"`, "did you mean WHERE?"},
		{"SELECT a FROM t GRUOP BY a", `1:17: expected GROUP, found "GRUOP"`, "did you mean GROUP?"},
		{"SELECT a FROM t GROUP BY a ORDR BY a", `1:28: expected ORDER, found "ORDR"`, "did you mean ORDER?"},
		{"SELECT a FROM t GROUP a", `1:23: expected BY, found "a"`, ""},
		{"SLECT a FROM t", `1:1: expected CREATE, found "SLECT"`, ""},
		{"CRATE STREAMING TABLE t", `1:1: expected CREATE, found "CRATE"`, "did you mean CREATE?"},
		{"CREATE OR REFRESH STREAMNG TABLE t", `1:19: expected STREAMING, found "STREAMNG"`, "did you mean STREAMING?"},
		{"CREATE MATERIALISED VIEW v AS SELECT 1", `1:8: expected MATERIALIZED, found "MATERIALISED"`, "did you mean MATERIALIZED?"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c EXPECT (a) ON VIOLATION DORP ROW)", `1:64: expected DROP, found "DORP"`, "did you mean DROP?"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYZ (id) SEQUENCE BY seq", `1:41: expected KEYS, found "KEYZ"`, "did you mean KEYS?"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq STORD AS SCD TYPE 1", `1:67: expected STORED, found "STORD"`, "did you mean STORED?"},
		{"SELECT CASE WHEN a THEN b EDN", `1:27: expected END, found "EDN"`, "did you mean END?"},
		{"SELECT CAST(a AS BIGINTT)", `1:18: unknown type "BIGINTT"`, "did you mean BIGINT?"},
		{"SELECT CAST(a AS widget)", `1:18: unknown type "widget"`, ""},

		// Statements.
		{"-- q\nSELECT 1", `2:1: expected CREATE, found "SELECT"`, "a pipeline file holds CREATE statements; to define a dataset from this query, write CREATE MATERIALIZED VIEW name AS SELECT ..."},
		{"CREATE TABLE t AS SELECT 1", "1:8: CREATE TABLE is not supported in a pipeline", "use CREATE STREAMING TABLE or CREATE MATERIALIZED VIEW"},
		{"CREATE VIEW v AS SELECT 1", "1:8: CREATE VIEW is not supported in a pipeline", "write CREATE TEMPORARY VIEW for a named query that is not stored, or CREATE MATERIALIZED VIEW for one that is"},
		{"CREATE OR REFRESH TEMPORARY VIEW v AS SELECT 1", "1:19: a temporary view takes neither OR REFRESH nor PRIVATE", "write CREATE TEMPORARY VIEW name AS ..."},
		{"CREATE TEMPORARY VIEW v", "1:24: expected AS, found end of input", ""},
		{"CREATE TEMPORARY TABLE v AS SELECT 1", `1:18: expected VIEW, found "TABLE"`, ""},
		{"CREATE MATERIALIZED VIEW v", "1:27: expected AS, found end of input", ""},
		{"CREATE MATERIALIZED VIEW v SELECT 1", `1:28: expected AS, found "SELECT"`, ""},
		{"CREATE STREAMING TABLE t SELECT 1", `1:26: expected AS, ";" or end of input, found "SELECT"`, ""},
		{"CREATE STREAMING TABLE t COMMENT 'a' COMMENT 'b'", "1:38: duplicate COMMENT clause", ""},
		{"CREATE STREAMING TABLE t (a INT, CONSTRAINT c CHECK (a > 0))", "1:47: CHECK constraints are not supported", "use CONSTRAINT name EXPECT (condition)"},
		// A gate measures the whole table, so only the warn form (no
		// clause) and FAIL UPDATE are legal after it.
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) ON VIOLATION DROP ROW)",
			`1:70: expected FAIL UPDATE; a gate measures the whole table, so it cannot drop or quarantine a row, found "DROP"`, ""},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) ON VIOLATION QUARANTINE)",
			`1:70: expected FAIL UPDATE; a gate measures the whole table, so it cannot drop or quarantine a row, found "QUARANTINE"`, ""},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) ON VIOLATION FAIL)", `1:74: expected UPDATE, found ")"`, ""},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) WARN 1)", `1:62: expected AT, found number 1`, ""},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) WARN AT many)", `1:65: expected a count such as 1 or a fraction such as 0.05, found "many"`, ""},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) ERROR AT 1 THEN STOP)", `1:73: expected LOG, FAIL UPDATE, QUARANTINE or PAUSE PIPELINE, found "STOP"`, ""},
		{"CREATE STREAMING TABLE t (a)", `1:28: expected a type name, found ")"`, ""},
		{"CREATE STREAMING TABLE select AS SELECT 1", `1:24: expected table name, found "select"`, "SELECT is a reserved word; to use it as a name, quote it: `select`"},
		{"CREATE STREAMING TABLE a CREATE STREAMING TABLE b", `1:26: expected AS, ";" or end of input, found "CREATE"`, ""},
		{"CREATE MATERIALIZED VIEW v AS SELECT 1 CREATE MATERIALIZED VIEW w AS SELECT 2", `1:40: expected ";" or end of input, found "CREATE"`, ""},
		{"CREATE OR REFRESH FLOW f AS INSERT INTO t BY NAME SELECT 1", "1:19: CREATE FLOW does not take OR REFRESH or PRIVATE", "write CREATE FLOW name AS ..."},
		{"CREATE FLOW f AS INSERT INTO t SELECT 1", `1:32: expected BY NAME, found "SELECT"`, "an append flow matches columns by name: INSERT INTO target BY NAME SELECT ..."},
		{"CREATE FLOW f AS UPDATE t", `1:18: expected AUTO CDC or INSERT INTO, found "UPDATE"`, ""},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s SEQUENCE BY seq", "1:56: expected KEYS, found end of input", ""},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id)", "1:50: expected SEQUENCE BY, found end of input", ""},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) KEYS (x) SEQUENCE BY seq", "1:51: duplicate KEYS clause", ""},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq STORED AS SCD TYPE 3", "1:86: expected 1 or 2, found number 3", ""},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq TRACK HISTORY ON (a)", "1:84: TRACK HISTORY ON needs STORED AS SCD TYPE 2", ""},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE x = 1", `1:77: expected SET, found "x"`, ""},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET target.x = 1", `1:87: expected "=", found "."`, "name the column alone on the left of =; use target.c and source.c on the right"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET x = 1,", "1:87: expected column name, found end of input", ""},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET x = 1 ON UPDATE SET y = 2", "1:87: duplicate ON UPDATE SET clause", ""},

		// Queries.
		{"SELECT", "1:7: expected an expression, found end of input", ""},
		{"SELECT a,", "1:10: expected an expression, found end of input", ""},
		{"SELECT a FROM", "1:14: expected table name, found end of input", ""},
		{"SELECT a FROM t WHERE", "1:22: expected an expression, found end of input", ""},
		{"SELECT a b c", `1:12: expected end of input, found "c"`, ""},
		{"SELECT a FROM t JOIN u", "1:23: expected ON or USING, found end of input", ""},
		{"SELECT a FROM t JOIN u WHERE x", `1:24: expected ON or USING, found "WHERE"`, ""},
		{"SELECT a FROM t CROSS JOIN u ON x", "1:30: CROSS JOIN cannot have ON", "use INNER JOIN ... ON"},
		{"SELECT a FROM t NATURAL JOIN u", "1:17: NATURAL JOIN is not supported", "name the join columns with JOIN ... USING (columns) or ON"},
		{"SELECT a FROM t INTERSECT SELECT a FROM u", "1:17: INTERSECT is not supported", "UNION ALL is the supported set operation"},
		{"SELECT a FROM t EXCEPT SELECT a FROM u", "1:17: EXCEPT is not supported", "UNION ALL is the supported set operation"},
		{"SELECT * AS x FROM t", "1:10: * cannot have an alias", ""},
		{"SELECT a AS FROM t", `1:13: expected alias name, found "FROM"`, "FROM is a reserved word; to use it as a name, quote it: `FROM`"},
		{"SELECT a FROM (SELECT b FROM t", "1:31: expected \")\", found end of input", ""},
		{"VALUES (1)", `1:1: expected CREATE, found "VALUES"`, ""},

		// Expressions.
		{"SELECT a +", "1:11: expected an expression, found end of input", ""},
		{"SELECT (a", `1:10: expected ")", found end of input`, ""},
		{"SELECT a IN ()", "1:13: IN needs at least one value", ""},
		{"SELECT a IN (SELECT b FROM t", "1:29: expected \")\", found end of input", ""},
		{"SELECT (SELECT 1)", "1:9: subqueries in expressions are not supported", "use a JOIN"},
		{"SELECT a IS TRUE", "1:13: IS TRUE is not supported", "use = TRUE, = FALSE, IS NULL or <=>"},
		{"SELECT a IS 1", "1:13: expected NULL, found number 1", ""},
		{"SELECT a BETWEEN 1", "1:19: expected AND, found end of input", ""},
		{"SELECT CASE END", `1:13: expected WHEN, found "END"`, ""},
		{"SELECT CAST(a)", `1:14: expected AS, found ")"`, ""},
		{"SELECT sum(*)", "1:12: sum(*) is not valid; only count(*) takes *", ""},
		{"SELECT f(a", `1:11: expected "," or ")", found end of input`, ""},
		{"SELECT row_number() OVER w", "1:26: named windows (OVER name) are not supported", "write the window in the OVER clause: OVER (PARTITION BY k ORDER BY t DESC)"},
		{"SELECT sum(a) OVER (ORDER BY t ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)", "1:32: window frames (ROWS BETWEEN ...) are not supported", ""},
		{"SELECT count(*) FILTER (WHERE a)", "1:17: aggregate FILTER (WHERE ...) is not supported", "use count_if or CASE WHEN inside the aggregate"},
		{"SELECT a[0]", "1:9: subscripts ([...]) are not supported", "arrays and maps are not supported yet; to read a field of JSON text, use get_json_object(column, '$.path')"},
		{"SELECT raw:a.b", "1:11: the : JSON path operator is not supported", "use get_json_object(column, '$.path')"},
		{"CREATE STREAMING TABLE s (WATERMARK FOR ts AS ts, WATERMARK FOR ts AS ts) AS SELECT * FROM a", "1:51: a table has at most one WATERMARK", ""},
		{"SELECT INTERVAL 1 FROM t", "1:19: expected an interval unit such as SECOND, MINUTE, HOUR or DAY, found \"FROM\"", ""},
		{"SELECT 1 + t.*", "1:14: t.* is only allowed in a select list", ""},
		{"SELECT a FROM t GROUP BY a ORDR", `1:28: expected ORDER, found "ORDR"`, "did you mean ORDER?"},
		{"SELECT a AS b c", `1:15: expected end of input, found "c"`, ""},
		{"SELECT a FROM read_files('x' 'y')", `1:30: expected "," or ")", found string 'y'`, ""},
		{"SELECT f(*)", "1:10: f(*) is not valid; only count(*) takes *", ""},
		{"SELECT 1 + *", "1:12: * is only allowed in a select list and in count(*)", ""},
		{"SELECT (a, b)", "1:10: row values such as (a, b) are not supported", ""},
		{"SELECT a ! b", `1:10: unexpected character "!"`, "use NOT for negation and <> or != for not equal"},
		{"SELECT 1.5L", "1:8: invalid number 1.5L: the L suffix needs an integer", ""},
		{"SELECT CAST(a AS DECIMAL(40, 2))", "1:18: invalid DECIMAL precision or scale: precision must be 1 to 38 and scale at most the precision", ""},
		{"SELECT CAST(a AS VARCHAR)", `1:25: expected "(", found ")"`, ""},
		{"SELECT a FROM t WHERE x = 'unclosed", "1:27: string is not closed: missing '", ""},
	}
	for _, tt := range tests {
		// Sources that start with SELECT are parsed as queries, the rest
		// as files.
		_, err := parser.ParseFile("q.sql", tt.src)
		if strings.HasPrefix(tt.src, "SELECT") {
			_, err = parser.ParseQuery("q.sql", tt.src)
		}
		var e *token.Error
		if !errors.As(err, &e) {
			t.Errorf("%q: error %v is not a *token.Error", tt.src, err)
			continue
		}
		if got, want := e.Short(), "q.sql:"+tt.msg; got != want {
			t.Errorf("%q\n got %s\nwant %s", tt.src, got, want)
		}
		if e.Hint != tt.hint {
			t.Errorf("%q: hint %q, want %q", tt.src, e.Hint, tt.hint)
		}
	}
}

func TestDeepNestingIsAnError(t *testing.T) {
	src := "SELECT "
	for range 5000 {
		src += "("
	}
	src += "1"
	_, err := parser.ParseQuery("deep.sql", src)
	var e *token.Error
	if !errors.As(err, &e) || e.Msg != "query is nested too deeply" {
		t.Fatalf("got %v", err)
	}
}

// TestFragmentErrors: errors in SQL fragments from the Go API point into the
// fragment text. With no name, the message starts at the position.
func TestFragmentErrors(t *testing.T) {
	_, err := parser.ParseExpr("", "user_id IS NOT NUL")
	want := "1:16: expected NULL, found \"NUL\"\n 1 | user_id IS NOT NUL\n   |                ^\nhint: did you mean NULL?"
	if err == nil || err.Error() != want {
		t.Fatalf("got\n%v\nwant\n%s", err, want)
	}
	_, err = parser.ParseSelectItem("SelectExpr", "lower(page) AS")
	if err == nil || !strings.HasPrefix(err.Error(), "SelectExpr:1:15: expected alias name, found end of input\n 1 | lower(page) AS\n") {
		t.Fatalf("got\n%v", err)
	}
	_, err = parser.ParseSelectItem("", "* EXCEPT (op seq)")
	if err == nil || !strings.HasPrefix(err.Error(), `1:14: expected ")", found "seq"`) {
		t.Fatalf("got\n%v", err)
	}
}

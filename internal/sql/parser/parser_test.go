package parser_test

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
)

// The plan's example pipeline (§2.2), parsed as one file.
const planExample = `-- bronze.sql
CREATE OR REFRESH STREAMING TABLE page_views_raw AS
SELECT * FROM STREAM read_files('s3://landing/page_views/', format => 'json');

-- silver.sql
CREATE OR REFRESH STREAMING TABLE page_views (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
) AS
SELECT * FROM STREAM(page_views_raw);

-- gold.sql
CREATE OR REFRESH MATERIALIZED VIEW views_per_day AS
SELECT day, count(*) AS views FROM page_views GROUP BY day;

-- cdc.sql
CREATE OR REFRESH STREAMING TABLE users;
CREATE FLOW users_cdc AS AUTO CDC INTO users
FROM STREAM read_files('s3://landing/users/', format => 'csv')
KEYS (id) APPLY AS DELETE WHEN op = 'delete' SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq) STORED AS SCD TYPE 1;
`

func TestPlanExample(t *testing.T) {
	f := mustParse(t, planExample)
	want := `CREATE OR REFRESH STREAMING TABLE page_views_raw AS SELECT * FROM STREAM read_files('s3://landing/page_views/', format => 'json');
CREATE OR REFRESH STREAMING TABLE page_views (CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW) AS SELECT * FROM STREAM(page_views_raw);
CREATE OR REFRESH MATERIALIZED VIEW views_per_day AS SELECT day, count(*) AS views FROM page_views GROUP BY day;
CREATE OR REFRESH STREAMING TABLE users;
CREATE FLOW users_cdc AS AUTO CDC INTO users FROM STREAM read_files('s3://landing/users/', format => 'csv') KEYS (id) APPLY AS DELETE WHEN op = 'delete' SEQUENCE BY seq COLUMNS * EXCEPT (op, seq) STORED AS SCD TYPE 1;
`
	if got := f.String(); got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	roundTrip(t, f)

	// Spot-check the tree.
	if len(f.Statements) != 5 {
		t.Fatalf("got %d statements", len(f.Statements))
	}
	bronze := f.Statements[0].(*ast.CreateTable)
	if bronze.Kind != ast.StreamingTable || !bronze.OrRefresh || bronze.Name.Last() != "page_views_raw" {
		t.Errorf("bronze: %+v", bronze)
	}
	rf := bronze.Query.Body.(*ast.Select).From.(*ast.TableFunc)
	if !rf.Stream || rf.Name != "read_files" || len(rf.Args) != 2 {
		t.Errorf("read_files: %+v", rf)
	}
	if na := rf.Args[1].(*ast.NamedArg); na.Name.Name != "format" || na.Value.(*ast.Literal).Value != "json" {
		t.Errorf("named arg: %+v", na)
	}
	silver := f.Statements[1].(*ast.CreateTable)
	if len(silver.Constraints) != 1 || silver.Constraints[0].OnViolation != ast.ViolationDropRow {
		t.Errorf("silver constraints: %+v", silver.Constraints)
	}
	if tn := silver.Query.Body.(*ast.Select).From.(*ast.TableName); !tn.Stream || tn.Name.Last() != "page_views_raw" {
		t.Errorf("silver source: %+v", tn)
	}
	if users := f.Statements[3].(*ast.CreateTable); users.Query != nil {
		t.Errorf("users has a query")
	}
	flow := f.Statements[4].(*ast.CreateFlow)
	cdc := flow.Body.(*ast.AutoCDC)
	if cdc.Target.Last() != "users" || len(cdc.Keys) != 1 || cdc.SCDType != 1 || cdc.Columns == nil || len(cdc.Columns.Except) != 2 {
		t.Errorf("cdc: %+v", cdc)
	}
	if _, ok := cdc.SequenceBy.(*ast.ColumnRef); !ok {
		t.Errorf("sequence by: %T", cdc.SequenceBy)
	}
	// Positions point at the right tokens.
	if got := flow.Pos().String(); got != "17:1" {
		t.Errorf("flow at %s", got)
	}
	if got := cdc.DeleteWhen.Pos().String(); got != "19:32" {
		t.Errorf("delete condition at %s", got)
	}
}

// TestStatements: each source parses and prints as the canonical text.
func TestStatements(t *testing.T) {
	tests := []struct{ src, want string }{
		// Streaming tables and materialized views.
		{"create streaming table t", "CREATE STREAMING TABLE t"},
		{"CREATE OR REFRESH STREAMING TABLE cat.sch.t AS SELECT 1",
			"CREATE OR REFRESH STREAMING TABLE cat.sch.t AS SELECT 1"},
		{"CREATE PRIVATE MATERIALIZED VIEW v AS SELECT a FROM t",
			"CREATE PRIVATE MATERIALIZED VIEW v AS SELECT a FROM t"},
		{"CREATE STREAMING LIVE TABLE t AS SELECT a FROM STREAM(s)",
			"CREATE STREAMING TABLE t AS SELECT a FROM STREAM(s)"},
		{"CREATE OR REFRESH LIVE TABLE v AS SELECT a FROM t",
			"CREATE OR REFRESH MATERIALIZED VIEW v AS SELECT a FROM t"},
		{`CREATE STREAMING TABLE t (
		    id BIGINT NOT NULL COMMENT 'the key',
		    name string,
		    amount decimal(10, 2),
		    CONSTRAINT valid_id EXPECT (id > 0),
		    tags ARRAY<STRING>,
		    attrs map<string, int>,
		    loc STRUCT<lat: DOUBLE, lon DOUBLE>,
		    CONSTRAINT fresh EXPECT (ts > '2020-01-01') ON VIOLATION FAIL UPDATE,
		    ts TIMESTAMP_LTZ
		  )
		  COMMENT 'the table'
		  PARTITIONED BY (day)
		  CLUSTER BY (id, name)
		  TBLPROPERTIES ('quality' = 'silver', pipelines.reset.allowed = false, 'n' 5, 'neg' = -1.5)
		  AS SELECT * FROM STREAM(src)`,
			"CREATE STREAMING TABLE t (id BIGINT NOT NULL COMMENT 'the key', name STRING, amount DECIMAL(10, 2), tags ARRAY<STRING>, attrs MAP<STRING, INT>, loc STRUCT<lat: DOUBLE, lon: DOUBLE>, ts TIMESTAMP, " +
				"CONSTRAINT valid_id EXPECT (id > 0), CONSTRAINT fresh EXPECT (ts > '2020-01-01') ON VIOLATION FAIL UPDATE) " +
				"COMMENT 'the table' PARTITIONED BY (day) CLUSTER BY (id, name) " +
				"TBLPROPERTIES ('quality' = 'silver', 'pipelines.reset.allowed' = FALSE, 'n' = 5, 'neg' = -1.5) AS SELECT * FROM STREAM(src)"},
		{"CREATE MATERIALIZED VIEW v (a INTEGER, b LONG, c SHORT, d BYTE, e REAL, f BOOL, g NUMERIC, h DEC(5), i VARCHAR(10), j CHAR(2), k BINARY, l DATE, m TIMESTAMP_NTZ, n FLOAT, o DOUBLE, p VOID) AS SELECT 1",
			"CREATE MATERIALIZED VIEW v (a INT, b BIGINT, c SMALLINT, d TINYINT, e FLOAT, f BOOLEAN, g DECIMAL(10, 0), h DECIMAL(5, 0), i VARCHAR(10), j CHAR(2), k BINARY, l DATE, m TIMESTAMP_NTZ, n FLOAT, o DOUBLE, p VOID) AS SELECT 1"},
		{"CREATE STREAMING TABLE t (`constraint` INT, `select` STRING)",
			"CREATE STREAMING TABLE t (constraint INT, `select` STRING)"},
		{"CREATE STREAMING TABLE t TBLPROPERTIES ('a' = 'b') COMMENT 'c'",
			"CREATE STREAMING TABLE t COMMENT 'c' TBLPROPERTIES ('a' = 'b')"},

		// Flows.
		{`CREATE FLOW f COMMENT 'cdc' AS APPLY CHANGES INTO main.users FROM STREAM(raw) AS r
		  KEYS (id, region) IGNORE NULL UPDATES
		  APPLY AS DELETE WHEN r.op = 'D' APPLY AS TRUNCATE WHEN r.op = 'T'
		  SEQUENCE BY struct(r.ts, r.seq) COLUMNS (id, region, name)
		  STORED AS SCD TYPE 2 TRACK HISTORY ON * EXCEPT (name)`,
			"CREATE FLOW f COMMENT 'cdc' AS AUTO CDC INTO main.users FROM STREAM(raw) AS r KEYS (id, region) IGNORE NULL UPDATES " +
				"APPLY AS DELETE WHEN r.op = 'D' APPLY AS TRUNCATE WHEN r.op = 'T' SEQUENCE BY struct(r.ts, r.seq) COLUMNS (id, region, name) " +
				"STORED AS SCD TYPE 2 TRACK HISTORY ON * EXCEPT (name)"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s SEQUENCE BY seq KEYS (id) COLUMNS *",
			"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq STORED AS SCD TYPE 1"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s src KEYS (id) SEQUENCE BY seq",
			"CREATE FLOW f AS AUTO CDC INTO t FROM s AS src KEYS (id) SEQUENCE BY seq STORED AS SCD TYPE 1"},
		{`CREATE FLOW f AS AUTO CDC INTO t FROM STREAM(s) ON UPDATE SET
		    joined = target.joined, best = GREATEST(target.best, source.score),
		    email = coalesce(source.email, target.email)
		  STORED AS SCD TYPE 2 KEYS (id) SEQUENCE BY seq`,
			"CREATE FLOW f AS AUTO CDC INTO t FROM STREAM(s) KEYS (id) SEQUENCE BY seq ON UPDATE SET joined = target.joined, " +
				"best = greatest(target.best, source.score), email = coalesce(source.email, target.email) STORED AS SCD TYPE 2"},
		{"CREATE FLOW f AS INSERT INTO t BY NAME SELECT a, b FROM STREAM(s)",
			"CREATE FLOW f AS INSERT INTO t BY NAME SELECT a, b FROM STREAM(s)"},
		{"CREATE FLOW backfill AS INSERT INTO ONCE t BY NAME SELECT * FROM old",
			"CREATE FLOW backfill AS INSERT INTO ONCE t BY NAME SELECT * FROM old"},
		{"CREATE FLOW f AS INSERT INTO once BY NAME SELECT 1",
			"CREATE FLOW f AS INSERT INTO once BY NAME SELECT 1"},

		// Temporary views.
		{"CREATE TEMPORARY VIEW v AS SELECT a FROM t", "CREATE TEMPORARY VIEW v AS SELECT a FROM t"},
		{"create temp view v (x, y) comment 'c' as select a, b from t",
			"CREATE TEMPORARY VIEW v (x, y) COMMENT 'c' AS SELECT a, b FROM t"},
		{"CREATE TEMPORARY LIVE VIEW v AS SELECT a FROM t", "CREATE TEMPORARY VIEW v AS SELECT a FROM t"},
		{"CREATE OR REPLACE TEMPORARY VIEW v AS SELECT a FROM t", "CREATE TEMPORARY VIEW v AS SELECT a FROM t"},

		// Several statements, empty statements, no final semicolon.
		{";; CREATE STREAMING TABLE a ;; CREATE STREAMING TABLE b",
			"CREATE STREAMING TABLE a;\nCREATE STREAMING TABLE b"},
	}
	for _, tt := range tests {
		f := mustParse(t, tt.src)
		got := strings.TrimSuffix(f.String(), ";\n")
		if got != tt.want {
			t.Errorf("ParseFile(%q)\n got %s\nwant %s", tt.src, got, tt.want)
			continue
		}
		roundTrip(t, f)
	}
}

// TestQueries: each query parses and prints as the canonical text.
func TestQueries(t *testing.T) {
	tests := []struct{ src, want string }{
		{"select a, b from t", "SELECT a, b FROM t"},
		{"SELECT DISTINCT a FROM t", "SELECT DISTINCT a FROM t"},
		{"SELECT ALL a FROM t", "SELECT a FROM t"},
		{"SELECT 1", "SELECT 1"},
		{"SELECT a AS x, b y, c AS `z z`, d `select` FROM t", "SELECT a AS x, b AS y, c AS `z z`, d AS `select` FROM t"},
		{"SELECT *, t.*, s.t.*, * EXCEPT (a, t.b), t.* EXCEPT (c) FROM t", "SELECT *, t.*, s.t.*, * EXCEPT (a, t.b), t.* EXCEPT (c) FROM t"},
		{"SELECT `my col`, `a``b` FROM `my table`", "SELECT `my col`, `a``b` FROM `my table`"},
		{"SELECT `abc` FROM `t`", "SELECT abc FROM t"},

		// FROM forms.
		{"SELECT * FROM STREAM t", "SELECT * FROM STREAM(t)"},
		{"SELECT * FROM STREAM(t) AS s", "SELECT * FROM STREAM(t) AS s"},
		{"SELECT * FROM stream(cat.sch.t) s", "SELECT * FROM STREAM(cat.sch.t) AS s"},
		{"SELECT * FROM stream", "SELECT * FROM stream"},
		{"SELECT * FROM stream WHERE a", "SELECT * FROM stream WHERE a"},
		{"SELECT * FROM STREAM(read_files('/x', format => 'csv', header => true))", "SELECT * FROM STREAM read_files('/x', format => 'csv', header => TRUE)"},
		{"SELECT * FROM READ_FILES('/x') f", "SELECT * FROM read_files('/x') AS f"},
		{"SELECT * FROM `left`('/x')", "SELECT * FROM `left`('/x')"},
		{"SELECT * FROM (SELECT a FROM t) sub", "SELECT * FROM (SELECT a FROM t) AS sub"},
		{"SELECT * FROM ((SELECT a FROM t)) AS sub", "SELECT * FROM (SELECT a FROM t) AS sub"},
		{"SELECT * FROM (SELECT a FROM t)", "SELECT * FROM (SELECT a FROM t)"},

		// Time travel.
		{"SELECT * FROM t AT (VERSION => 2)", "SELECT * FROM t AT (VERSION => 2)"},
		{"SELECT * FROM s.t at (version => 2) o", "SELECT * FROM s.t AT (VERSION => 2) AS o"},
		{"SELECT * FROM t AT (TIMESTAMP => '2026-12-01 10:00:00') AS o", "SELECT * FROM t AT (TIMESTAMP => '2026-12-01 10:00:00') AS o"},
		{"SELECT * FROM t AT (Tag => 'release')", "SELECT * FROM t AT (TAG => 'release')"},
		{"SELECT * FROM t at", "SELECT * FROM t AS at"},
		{"SELECT * FROM t AT JOIN u ON x", "SELECT * FROM t AS AT INNER JOIN u ON x"},
		{"SELECT * FROM table_changes('t', 2, 5) c", "SELECT * FROM table_changes('t', 2, 5) AS c"},

		// Joins.
		{"SELECT * FROM a JOIN b ON a.id = b.id", "SELECT * FROM a INNER JOIN b ON a.id = b.id"},
		{"SELECT * FROM a INNER JOIN b ON a.id = b.id AND a.x > 1", "SELECT * FROM a INNER JOIN b ON a.id = b.id AND a.x > 1"},
		{"SELECT * FROM a LEFT OUTER JOIN b USING (id)", "SELECT * FROM a LEFT JOIN b USING (id)"},
		{"SELECT * FROM a LEFT JOIN b ON true", "SELECT * FROM a LEFT JOIN b ON TRUE"},
		{"SELECT * FROM a RIGHT OUTER JOIN b ON x", "SELECT * FROM a RIGHT JOIN b ON x"},
		{"SELECT * FROM a FULL OUTER JOIN b ON x", "SELECT * FROM a FULL JOIN b ON x"},
		{"SELECT * FROM a FULL JOIN b ON x", "SELECT * FROM a FULL JOIN b ON x"},
		{"SELECT * FROM a LEFT SEMI JOIN b ON x", "SELECT * FROM a LEFT SEMI JOIN b ON x"},
		{"SELECT * FROM a LEFT ANTI JOIN b ON x", "SELECT * FROM a LEFT ANTI JOIN b ON x"},
		{"SELECT * FROM a SEMI JOIN b ON x", "SELECT * FROM a LEFT SEMI JOIN b ON x"},
		{"SELECT * FROM a semi", "SELECT * FROM a AS semi"},
		{"SELECT * FROM a CROSS JOIN b", "SELECT * FROM a CROSS JOIN b"},
		{"SELECT * FROM a, b", "SELECT * FROM a CROSS JOIN b"},
		{"SELECT * FROM a x JOIN b y ON x.k = y.k LEFT JOIN c z ON z.k = y.k",
			"SELECT * FROM a AS x INNER JOIN b AS y ON x.k = y.k LEFT JOIN c AS z ON z.k = y.k"},
		{"SELECT * FROM a JOIN (b JOIN c ON b.k = c.k) ON a.k = b.k",
			"SELECT * FROM a INNER JOIN (b INNER JOIN c ON b.k = c.k) ON a.k = b.k"},
		{"SELECT * FROM (a JOIN b ON x) JOIN c ON y", "SELECT * FROM a INNER JOIN b ON x INNER JOIN c ON y"},
		{"SELECT * FROM a, b JOIN c ON y", "SELECT * FROM a CROSS JOIN (b INNER JOIN c ON y)"},
		{"SELECT * FROM STREAM(a) JOIN b ON a.k = b.k", "SELECT * FROM STREAM(a) INNER JOIN b ON a.k = b.k"},

		// Clauses.
		{"SELECT a FROM t WHERE b > 1 AND c IS NULL", "SELECT a FROM t WHERE b > 1 AND c IS NULL"},
		{"SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1", "SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1"},
		{"SELECT a, b, sum(c) FROM t GROUP BY 1, 2", "SELECT a, b, sum(c) FROM t GROUP BY 1, 2"},
		{"SELECT a, sum(c) FROM t GROUP BY ALL", "SELECT a, sum(c) FROM t GROUP BY ALL"},
		{"SELECT a FROM t ORDER BY a DESC, b ASC NULLS LAST, c NULLS FIRST, d DESC NULLS LAST, e DESC NULLS FIRST LIMIT 10",
			"SELECT a FROM t ORDER BY a DESC, b NULLS LAST, c, d DESC, e DESC NULLS FIRST LIMIT 10"},
		{"SELECT a FROM t LIMIT 5", "SELECT a FROM t LIMIT 5"},
		{"SELECT a FROM t QUALIFY row_number() OVER (PARTITION BY a ORDER BY b DESC) = 1",
			"SELECT a FROM t QUALIFY row_number() OVER (PARTITION BY a ORDER BY b DESC) = 1"},
		{"SELECT a FROM t x QUALIFY rn = 1", "SELECT a FROM t AS x QUALIFY rn = 1"},
		{"SELECT a FROM t WHERE b GROUP BY a HAVING c qualify d", "SELECT a FROM t WHERE b GROUP BY a HAVING c QUALIFY d"},
		{"SELECT a FROM t qualify", "SELECT a FROM t AS qualify"},

		// Window functions.
		{"SELECT *, row_number() over (partition by a, b order by c desc nulls first, d) rn FROM t",
			"SELECT *, row_number() OVER (PARTITION BY a, b ORDER BY c DESC NULLS FIRST, d) AS rn FROM t"},
		{"SELECT row_number() OVER (ORDER BY c) FROM t", "SELECT row_number() OVER (ORDER BY c) FROM t"},
		{"SELECT rank() OVER () FROM t", "SELECT rank() OVER () FROM t"},

		// Subqueries in conditions.
		{"SELECT a FROM t WHERE a IN (SELECT b FROM u) AND c NOT IN (WITH w AS (SELECT 1) SELECT * FROM w)",
			"SELECT a FROM t WHERE a IN (SELECT b FROM u) AND c NOT IN (WITH w AS (SELECT 1) SELECT * FROM w)"},
		{"SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k) OR NOT exists (select 2 from v)",
			"SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k) OR NOT EXISTS (SELECT 2 FROM v)"},
		{"SELECT exists FROM t", "SELECT exists FROM t"},

		// Set operations and CTEs.
		{"SELECT a FROM t UNION ALL SELECT a FROM u", "SELECT a FROM t UNION ALL SELECT a FROM u"},
		{"SELECT a FROM t UNION SELECT a FROM u UNION DISTINCT SELECT a FROM v", "SELECT a FROM t UNION SELECT a FROM u UNION SELECT a FROM v"},
		{"SELECT 1 UNION ALL (SELECT 2 UNION ALL SELECT 3)", "SELECT 1 UNION ALL (SELECT 2 UNION ALL SELECT 3)"},
		{"(SELECT 1 UNION ALL SELECT 2) UNION ALL SELECT 3", "SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3"},
		{"(SELECT 1) UNION ALL (SELECT 2)", "SELECT 1 UNION ALL SELECT 2"},
		{"(SELECT a FROM t LIMIT 1) UNION ALL SELECT 2", "(SELECT a FROM t LIMIT 1) UNION ALL SELECT 2"},
		{"SELECT 1 UNION ALL SELECT 2 ORDER BY 1", "SELECT 1 UNION ALL SELECT 2 ORDER BY 1"},
		{"((SELECT a FROM t))", "SELECT a FROM t"},
		{"WITH x AS (SELECT a FROM t), y (b) AS (SELECT a FROM x) SELECT b FROM y",
			"WITH x AS (SELECT a FROM t), y (b) AS (SELECT a FROM x) SELECT b FROM y"},
		{"WITH x AS (WITH y AS (SELECT 1) SELECT * FROM y) SELECT * FROM x",
			"WITH x AS (WITH y AS (SELECT 1) SELECT * FROM y) SELECT * FROM x"},
		{"SELECT * FROM (WITH y AS (SELECT 1) SELECT * FROM y) z", "SELECT * FROM (WITH y AS (SELECT 1) SELECT * FROM y) AS z"},
		{"SELECT 1;", "SELECT 1"},
	}
	for _, tt := range tests {
		q := mustQuery(t, tt.src)
		if got := ast.String(q); got != tt.want {
			t.Errorf("ParseQuery(%q)\n got %s\nwant %s", tt.src, got, tt.want)
			continue
		}
		roundTrip(t, mustParse(t, "CREATE MATERIALIZED VIEW v AS "+strings.TrimSuffix(tt.src, ";")))
	}
}

// TestExprs: each expression parses and prints as the canonical text. The
// printer adds parentheses only where the tree needs them, so the expected
// output also shows how the parser grouped the expression.
func TestExprs(t *testing.T) {
	tests := []struct{ src, want string }{
		// Literals.
		{"NULL", "NULL"},
		{"true", "TRUE"},
		{"False", "FALSE"},
		{"42", "42"},
		{"007", "7"},
		{"0", "0"},
		{"1.50", "1.50"},
		{".5", "0.5"},
		{"1.", "1."},
		{"1e10", "1E10"},
		{"1.5e-03", "1.5E-3"},
		{"2E+2", "2E2"},
		{"10l", "10L"},
		{"3s", "3S"},
		{"4y", "4Y"},
		{"1.5d", "1.5D"},
		{"2f", "2F"},
		{"1.25bd", "1.25BD"},
		{`'it''s'`, `'it\'s'`},
		{`"double"`, `'double'`},
		{`'back\\slash\nnew'`, `'back\\slash\nnew'`},
		{`'\%'`, `'\\%'`},
		{`r'C:\dir'`, `'C:\\dir'`},
		{`'tab	x'`, `'tab\tx'`},
		{"'\\u0001'", `'\u0001'`},
		{"DATE '2024-01-01'", "DATE '2024-01-01'"},
		{"timestamp '2024-01-01 10:00:00'", "TIMESTAMP '2024-01-01 10:00:00'"},
		{"TIMESTAMP_NTZ '2024-01-01'", "TIMESTAMP_NTZ '2024-01-01'"},
		{"TIMESTAMP_LTZ '2024-01-01'", "TIMESTAMP '2024-01-01'"},

		// Columns.
		{"a", "a"},
		{"t.a", "t.a"},
		{"s.t.a.b", "s.t.a.b"},
		{"t.`from`", "t.`from`"},
		{"t.from", "t.`from`"},
		{"day", "day"},
		{"date", "date"},
		{"keys + comment", "keys + comment"},

		// Arithmetic and precedence.
		{"a + b * c", "a + b * c"},
		{"(a + b) * c", "(a + b) * c"},
		{"a - b - c", "a - b - c"},
		{"a - (b - c)", "a - (b - c)"},
		{"((a))", "a"},
		{"a * b / c % d div e", "a * b / c % d DIV e"},
		{"a || b || 'x'", "a || b || 'x'"},
		{"a || b + c", "a || b + c"},
		{"a + (b || c)", "a + (b || c)"},
		{"-a", "-a"},
		{"- - a", "- -a"},
		{"-(-a)", "- -a"},
		{"-(a + b)", "-(a + b)"},
		{"+a", "+a"},
		{"~a & b | c ^ d", "~a & b | c ^ d"},
		{"a | b & c", "a | b & c"},
		{"(a | b) & c", "(a | b) & c"},
		{"-1 * 2", "-1 * 2"},

		// Comparisons and logic.
		{"a = 1", "a = 1"},
		{"a == 1", "a = 1"},
		{"a != 1", "a <> 1"},
		{"a <> 1", "a <> 1"},
		{"a < 1 OR a <= 2 OR a > 3 OR a >= 4 OR a <=> 5", "a < 1 OR a <= 2 OR a > 3 OR a >= 4 OR a <=> 5"},
		{"a AND b OR c", "a AND b OR c"},
		{"a AND (b OR c)", "a AND (b OR c)"},
		{"(a AND b) OR c", "a AND b OR c"},
		{"NOT a AND b", "NOT a AND b"},
		{"NOT (a AND b)", "NOT (a AND b)"},
		{"NOT a = b", "NOT a = b"},
		{"(NOT a) = b", "(NOT a) = b"},
		{"NOT NOT a", "NOT (NOT a)"},
		{"a = b = c", "a = b = c"},
		{"a = (b = c)", "a = (b = c)"},
		{"a + 1 > b * 2", "a + 1 > b * 2"},

		// Predicates.
		{"a IS NULL", "a IS NULL"},
		{"a is not null", "a IS NOT NULL"},
		{"a + 1 IS NULL", "a + 1 IS NULL"},
		{"(a = b) IS NULL", "a = b IS NULL"},
		{"a = (b IS NULL)", "a = (b IS NULL)"},
		{"NOT a IS NULL", "NOT a IS NULL"},
		{"a IN (1, 2, 3)", "a IN (1, 2, 3)"},
		{"a NOT IN ('x')", "a NOT IN ('x')"},
		{"a BETWEEN 1 AND 10", "a BETWEEN 1 AND 10"},
		{"a NOT BETWEEN b + 1 AND c * 2 AND d", "a NOT BETWEEN b + 1 AND c * 2 AND d"},
		{"a BETWEEN (b AND c) AND d", "a BETWEEN (b AND c) AND d"},
		{"a LIKE 'x%'", "a LIKE 'x%'"},
		{"a NOT LIKE 'x!_%' ESCAPE '!'", "a NOT LIKE 'x!_%' ESCAPE '!'"},
		{"a ILIKE 'X%'", "a ILIKE 'X%'"},
		{"a RLIKE '^x'", "a RLIKE '^x'"},
		{"a NOT RLIKE '^x'", "a NOT RLIKE '^x'"},
		{"a LIKE b || '%'", "a LIKE b || '%'"},
		{"a IN (1) AND b LIKE 'x' OR c BETWEEN 1 AND 2", "a IN (1) AND b LIKE 'x' OR c BETWEEN 1 AND 2"},

		// CASE.
		{"CASE WHEN a > 1 THEN 'big' WHEN a > 0 THEN 'small' ELSE 'none' END",
			"CASE WHEN a > 1 THEN 'big' WHEN a > 0 THEN 'small' ELSE 'none' END"},
		{"case a when 1 then 'one' when 2 then 'two' end", "CASE a WHEN 1 THEN 'one' WHEN 2 THEN 'two' END"},
		{"CASE WHEN a THEN b END + 1", "CASE WHEN a THEN b END + 1"},

		// Casts.
		{"CAST(a AS BIGINT)", "CAST(a AS BIGINT)"},
		{"cast(a as integer)", "CAST(a AS INT)"},
		{"a::int", "CAST(a AS INT)"},
		{"a::decimal(10,2)::string", "CAST(CAST(a AS DECIMAL(10, 2)) AS STRING)"},
		{"-a::int", "-CAST(a AS INT)"},
		{"(a + b)::double", "CAST(a + b AS DOUBLE)"},
		{"TRY_CAST(a AS DATE)", "try_cast(a AS DATE)"},
		{"CAST(a AS ARRAY<MAP<STRING, ARRAY<INT>>>)", "CAST(a AS ARRAY<MAP<STRING, ARRAY<INT>>>)"},
		{"CAST(a AS STRUCT<>)", "CAST(a AS STRUCT<>)"},

		// Function calls.
		{"count(*)", "count(*)"},
		{"COUNT(*)", "count(*)"},
		{"count(DISTINCT a)", "count(DISTINCT a)"},
		{"count(distinct a, b)", "count(DISTINCT a, b)"},
		{"count(ALL a)", "count(a)"},
		{"Sum(a) + MAX(b)", "sum(a) + max(b)"},
		{"coalesce(a, b, 0)", "coalesce(a, b, 0)"},
		{"lower(trim(name))", "lower(trim(name))"},
		{"now()", "now()"},
		{"current_timestamp", "current_timestamp()"},
		{"CURRENT_DATE", "current_date()"},
		{"current_timestamp()", "current_timestamp()"},
		{"substring(s, 1, 3)", "substring(s, 1, 3)"},
		{"substring(s FROM 2 FOR 3)", "substring(s, 2, 3)"},
		{"substr(s FROM 2)", "substr(s, 2)"},
		{"trim(s)", "trim(s)"},
		{"trim(BOTH 'x' FROM s)", "trim(BOTH 'x' FROM s)"},
		{"trim('x' FROM s)", "trim(BOTH 'x' FROM s)"},
		{"trim(LEADING FROM s)", "ltrim(s)"},
		{"trim(TRAILING '0' FROM s)", "trim(TRAILING '0' FROM s)"},
		{"trim(s, 'x')", "trim(BOTH 'x' FROM s)"},
		{"ltrim(s, 'x')", "trim(LEADING 'x' FROM s)"},
		{"extract(YEAR FROM ts)", "date_part('YEAR', ts)"},
		{"extract(month from ts)", "date_part('MONTH', ts)"},
		{"date_trunc('day', ts)", "date_trunc('day', ts)"},
		{"get_json_object(raw, '$.a.b')", "get_json_object(raw, '$.a.b')"},
		{"left(s, 2) || right(s, 2)", "left(s, 2) || right(s, 2)"},
		{"if(a > 1, 'x', 'y')", "if(a > 1, 'x', 'y')"},
		{"`my udf`(a)", "`my udf`(a)"},
		{"`MyUdf`(a)", "myudf(a)"},
		{"`select`(a)", "`select`(a)"},
		{"`left`(a)", "left(a)"},
		{"f()", "f()"},
		{"f(a => 1, b => 'x')", "f(a => 1, b => 'x')"},
		{"struct(a, b)", "struct(a, b)"},

		// Parts of nested values.
		{"xs[0]", "xs[0]"},
		{"t.body.items[i + 1].sku", "t.body.items[i + 1].sku"},
		{"m['k']", "m['k']"},
		{"from_json(raw, 'a INT').a", "from_json(raw, 'a INT').a"},
		{"(a).`b c`", "(a).`b c`"},
		{"xs[0][1]", "xs[0][1]"},
		{"-xs[0]", "-xs[0]"},
		{"explode(from_json(raw, 'ARRAY<INT>'))", "explode(from_json(raw, 'ARRAY<INT>'))"},
	}
	for _, tt := range tests {
		e := mustExpr(t, tt.src)
		if got := ast.String(e); got != tt.want {
			t.Errorf("ParseExpr(%q)\n got %s\nwant %s", tt.src, got, tt.want)
			continue
		}
		roundTrip(t, mustParse(t, "CREATE MATERIALIZED VIEW v AS SELECT "+tt.src+" AS x"))
	}
}

func TestExprTree(t *testing.T) {
	// a + b * c groups as a + (b * c).
	e := mustExpr(t, "a + b * c").(*ast.Binary)
	if e.Op != ast.OpAdd {
		t.Fatalf("top op %v", e.Op)
	}
	if m, ok := e.Y.(*ast.Binary); !ok || m.Op != ast.OpMul {
		t.Fatalf("right side %T", e.Y)
	}
	// NOT binds looser than comparison: NOT (a = b).
	n := mustExpr(t, "NOT a = b").(*ast.Unary)
	if n.Op != ast.OpNot {
		t.Fatalf("op %v", n.Op)
	}
	if _, ok := n.X.(*ast.Binary); !ok {
		t.Fatalf("NOT operand %T", n.X)
	}
	// :: binds tighter than unary minus.
	u := mustExpr(t, "-a::int").(*ast.Unary)
	if _, ok := u.X.(*ast.Cast); !ok {
		t.Fatalf("minus operand %T", u.X)
	}
	// Literal kinds.
	kinds := map[string]ast.LitKind{
		"1": ast.LitInt, "1L": ast.LitInt, "1.5": ast.LitDecimal, "1BD": ast.LitDecimal,
		"1e3": ast.LitFloat, "1D": ast.LitFloat, "'s'": ast.LitString, "NULL": ast.LitNull,
		"TRUE": ast.LitBool, "DATE '2020-01-01'": ast.LitDate, "TIMESTAMP '2020-01-01'": ast.LitTimestamp,
	}
	for src, want := range kinds {
		if got := mustExpr(t, src).(*ast.Literal).Kind; got != want {
			t.Errorf("%s: kind %v, want %v", src, got, want)
		}
	}
	// count(*) and DISTINCT.
	c := mustExpr(t, "count(*)").(*ast.FuncCall)
	if !c.Star || len(c.Args) != 0 {
		t.Fatalf("count(*): %+v", c)
	}
	d := mustExpr(t, "count(DISTINCT x)").(*ast.FuncCall)
	if !d.Distinct || len(d.Args) != 1 {
		t.Fatalf("count(DISTINCT x): %+v", d)
	}
	// Simple and searched CASE.
	if mustExpr(t, "CASE a WHEN 1 THEN 2 END").(*ast.Case).Operand == nil {
		t.Fatal("simple CASE has no operand")
	}
	if mustExpr(t, "CASE WHEN a THEN 2 END").(*ast.Case).Operand != nil {
		t.Fatal("searched CASE has an operand")
	}
}

func TestOrderByAndLimitAreMarked(t *testing.T) {
	f := mustParse(t, "CREATE MATERIALIZED VIEW v AS\nSELECT a FROM t\nORDER BY a\nLIMIT 10")
	q := f.Statements[0].(*ast.CreateTable).Query
	if !q.HasOrderOrLimit() {
		t.Fatal("HasOrderOrLimit = false")
	}
	if q.OrderBy.Pos().String() != "3:1" || q.Limit.Pos().String() != "4:1" {
		t.Fatalf("ORDER BY at %s, LIMIT at %s", q.OrderBy.Pos(), q.Limit.Pos())
	}
	// The binder can report the error with a caret.
	err := f.Error(q.OrderBy.Pos(), "ORDER BY has no meaning in a table definition", "remove it; sort when you read the table")
	want := "test.sql:3:1: ORDER BY has no meaning in a table definition\n 3 | ORDER BY a\n   | ^\nhint: remove it; sort when you read the table"
	if err.Error() != want {
		t.Fatalf("got\n%s\nwant\n%s", err, want)
	}
	if mustQuery(t, "SELECT a FROM t").HasOrderOrLimit() {
		t.Fatal("HasOrderOrLimit = true without ORDER BY")
	}
}

func TestSelectItem(t *testing.T) {
	tests := []struct{ src, want string }{
		{"lower(page) AS page", "lower(page) AS page"},
		{"day", "day"},
		{"a + 1 total", "a + 1 AS total"},
		{"*", "*"},
		{"* EXCEPT (op, seq)", "* EXCEPT (op, seq)"},
		{"t.*", "t.*"},
	}
	for _, tt := range tests {
		it, err := parser.ParseSelectItem("item", tt.src)
		if err != nil {
			t.Errorf("ParseSelectItem(%q): %v", tt.src, err)
			continue
		}
		if got := ast.String(it); got != tt.want {
			t.Errorf("ParseSelectItem(%q) = %s, want %s", tt.src, got, tt.want)
		}
	}
	if _, err := parser.ParseSelectItem("item", "a, b"); err == nil {
		t.Error("ParseSelectItem accepted two items")
	}
}

func TestQuoteHelpers(t *testing.T) {
	for name, want := range map[string]string{
		"a": "a", "_x9": "_x9", "from": "`from`", "FROM": "`FROM`", "9a": "`9a`",
		"a b": "`a b`", "a`b": "`a``b`", "café": "`café`", "day": "day",
	} {
		if got := ast.QuoteIdent(name); got != want {
			t.Errorf("QuoteIdent(%q) = %s, want %s", name, got, want)
		}
	}
	for s, want := range map[string]string{"it's": `'it\'s'`, "a\\b": `'a\\b'`, "\x00": `'\u0000'`, "é": "'é'"} {
		if got := ast.QuoteString(s); got != want {
			t.Errorf("QuoteString(%q) = %s, want %s", s, got, want)
		}
	}
}

func TestWatermarkAndInterval(t *testing.T) {
	file := mustParse(t, `CREATE STREAMING TABLE clicks (
  page STRING,
  WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) AS SELECT *, event_time + INTERVAL '1 hour' AS later FROM STREAM(raw)`)
	want := "CREATE STREAMING TABLE clicks (page STRING, WATERMARK FOR event_time AS event_time - INTERVAL '10 MINUTE') AS SELECT *, event_time + INTERVAL '1 hour' AS later FROM STREAM(raw);\n"
	if got := ast.String(file); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	roundTrip(t, file)
}

func TestLateralViewRoundTrip(t *testing.T) {
	for _, query := range []string{
		"SELECT t.id, e.item FROM t LATERAL VIEW explode(t.items) e AS item WHERE item > 1",
		"SELECT * FROM t LATERAL VIEW OUTER explode(m) AS k, v LATERAL VIEW explode(v) AS x",
		"SELECT * FROM t LATERAL VIEW explode(xs) x",
		"SELECT * FROM t LATERAL VIEW explode(xs) tbl item",
		"SELECT * FROM t LATERAL VIEW explode(xs)",
	} {
		file := mustParse(t, "CREATE MATERIALIZED VIEW expanded AS "+query+";")
		roundTrip(t, file)
	}
}

package parser_test

import (
	"testing"
)

// The engine fingerprints a table definition by printing it with
// ast.String. These tests check the two halves of that contract:
// formatting-only edits must print identically, and edits that change the
// meaning must not.

func printed(t *testing.T, src string) string {
	t.Helper()
	return mustParse(t, src).String()
}

func TestFormattingOnlyEditsPrintTheSame(t *testing.T) {
	groups := [][]string{
		{
			"CREATE OR REFRESH MATERIALIZED VIEW views_per_day AS SELECT day, count(*) AS views FROM page_views GROUP BY day",
			"create or refresh materialized view views_per_day as select day, COUNT(*) as views from page_views group by day",
			`-- gold table
			CREATE OR REFRESH MATERIALIZED VIEW views_per_day AS
			SELECT
			  day,            -- the day
			  count(*) views  /* implicit alias */
			FROM page_views
			GROUP BY day;`,
			"CREATE OR REFRESH MATERIALIZED VIEW `views_per_day` AS SELECT `day`, Count( * ) AS `views` FROM `page_views` GROUP BY (day)",
		},
		{
			"CREATE STREAMING TABLE s (CONSTRAINT one_per_id GATE (unique(id)) ON VIOLATION FAIL UPDATE, CONSTRAINT not_empty GATE (row_count()>=1)) AS SELECT * FROM STREAM(src)",
			"CREATE STREAMING TABLE s (\n  CONSTRAINT one_per_id GATE (unique(id)) ON VIOLATION FAIL UPDATE,\n  CONSTRAINT not_empty GATE ( row_count( ) >= 1 )\n) AS SELECT * FROM STREAM src",
			"create streaming table s ( constraint one_per_id gate ( Unique(id) ) on violation fail update, constraint not_empty gate ( Row_Count() >= 1 ) ) as (select * from stream(src))",
		},
		{
			"CREATE STREAMING TABLE s (CONSTRAINT amounts GATE (range(amount, 0, 100)) WARN AT 1 ERROR AT 0.05 THEN QUARANTINE CRITICAL AT 0.5 THEN FAIL UPDATE) AS SELECT * FROM STREAM(src)",
			"create streaming table s ( constraint amounts gate (Range(amount, 0, 100)) warn at 1 error at 0.05 then quarantine critical at 0.5 then fail update ) as select * from stream src",
		},
		{
			"CREATE STREAMING TABLE s (CONSTRAINT totals GATE (reconcile(sum(amount), raw, count(*), tolerance => 0.01)) ERROR AT 1 THEN PAUSE PIPELINE NON BLOCKING RETRIES 2) AS SELECT * FROM STREAM(src)",
			"CREATE STREAMING TABLE s (CONSTRAINT totals GATE (reconcile(SUM(amount), raw, COUNT(*), tolerance => 0.01)) BLOCKING ERROR AT 1 THEN PAUSE PIPELINE NON BLOCKING RETRIES 2) AS SELECT * FROM STREAM(src)",
		},
		{
			"CREATE STREAMING TABLE s (CONSTRAINT ok EXPECT (a IS NOT NULL AND b > 0) ON VIOLATION DROP ROW) AS SELECT * FROM STREAM(src)",
			"CREATE STREAMING TABLE s (\n  CONSTRAINT ok EXPECT ((a IS NOT NULL) AND (b > 0)) ON VIOLATION DROP ROW\n) AS SELECT * FROM STREAM src",
			"create streaming table s ( constraint ok expect ( (a is not null) and b>0 ) on violation drop row ) as (select * from stream(src))",
		},
		{
			"CREATE MATERIALIZED VIEW v AS SELECT a FROM x JOIN y ON x.k = y.k WHERE a <> 1",
			"CREATE MATERIALIZED VIEW v AS SELECT a FROM x INNER JOIN y ON (x.k == y.k) WHERE a != 1",
			"CREATE MATERIALIZED VIEW v AS SELECT a FROM (x JOIN y ON x.k = y.k) WHERE (a <> 1)",
		},
		{
			"CREATE MATERIALIZED VIEW v AS SELECT CAST(a AS BIGINT) AS a, CAST(b AS INT) AS b FROM t",
			"CREATE MATERIALIZED VIEW v AS SELECT a::long a, b::integer b FROM t",
		},
		{
			"CREATE MATERIALIZED VIEW v AS SELECT * FROM a LEFT JOIN b USING (id)",
			"CREATE MATERIALIZED VIEW v AS SELECT * FROM a LEFT OUTER JOIN b USING (id)",
		},
		{
			"CREATE MATERIALIZED VIEW v AS SELECT 'it''s' AS s, 1.5E3 AS f",
			`CREATE MATERIALIZED VIEW v AS SELECT "it's" AS s, 1.5e+03 AS f`,
			`CREATE MATERIALIZED VIEW v AS SELECT 'it\'s' AS s, 1.5E3 AS f`,
		},
		{
			"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq",
			"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq STORED AS SCD TYPE 1",
			"CREATE FLOW f AS APPLY CHANGES INTO t FROM s KEYS (id) SEQUENCE BY seq COLUMNS *",
			"CREATE FLOW f AS AUTO CDC INTO t FROM s SEQUENCE BY seq KEYS (id)",
		},
		{
			"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET a = GREATEST(target.a, source.a)",
			"CREATE FLOW f AS AUTO CDC INTO t FROM s ON UPDATE SET a = greatest(target.a,source.a) KEYS (id) SEQUENCE BY seq",
		},
		{
			"CREATE MATERIALIZED VIEW v AS SELECT a FROM t ORDER BY a",
			"CREATE MATERIALIZED VIEW v AS SELECT a FROM t ORDER BY a ASC NULLS FIRST",
		},
	}
	for _, g := range groups {
		want := printed(t, g[0])
		for _, src := range g[1:] {
			if got := printed(t, src); got != want {
				t.Errorf("formatting-only edit printed differently:\n%s\n  -> %s\nwant %s", src, got, want)
			}
		}
	}
}

func TestSemanticEditsPrintDifferently(t *testing.T) {
	pairs := [][2]string{
		// Grouping of operators.
		{"SELECT (a + b) * c AS x", "SELECT a + b * c AS x"},
		{"SELECT a - (b - c) AS x", "SELECT a - b - c AS x"},
		{"SELECT a AND (b OR c) AS x", "SELECT a AND b OR c AS x"},
		{"SELECT NOT (a AND b) AS x", "SELECT NOT a AND b AS x"},
		{"SELECT a = (b IS NULL) AS x", "SELECT a = b IS NULL AS x"},
		// Names, literals and types.
		{"SELECT a", "SELECT b"},
		{"SELECT a AS x", "SELECT a AS y"},
		{"SELECT a FROM t", "SELECT a FROM u"},
		{"SELECT 'a'", "SELECT 'A'"},
		{"SELECT 1", "SELECT 1.0"},
		{"SELECT 1", "SELECT 1L"},
		{"SELECT 1.5", "SELECT 1.50"},
		{"SELECT 1", "SELECT '1'"},
		{"SELECT CAST(a AS INT)", "SELECT CAST(a AS BIGINT)"},
		{"SELECT CAST(a AS DECIMAL(10, 2))", "SELECT CAST(a AS DECIMAL(10, 3))"},
		{"SELECT CAST(a AS DATE)", "SELECT try_cast(a AS DATE)"},
		{"SELECT DATE '2024-01-01'", "SELECT '2024-01-01'"},
		{"SELECT a", "SELECT A"},
		{"SELECT t.a", "SELECT a"},
		// Operators and predicates.
		{"SELECT a = 1", "SELECT a <=> 1"},
		{"SELECT a IS NULL", "SELECT a IS NOT NULL"},
		{"SELECT a IN (1, 2)", "SELECT a NOT IN (1, 2)"},
		{"SELECT a IN (1, 2)", "SELECT a IN (2, 1)"},
		{"SELECT a LIKE 'x'", "SELECT a ILIKE 'x'"},
		{"SELECT a BETWEEN 1 AND 2", "SELECT a NOT BETWEEN 1 AND 2"},
		{"SELECT a / b", "SELECT a DIV b"},
		{"SELECT count(a)", "SELECT count(DISTINCT a)"},
		{"SELECT count(*)", "SELECT count(1)"},
		{"SELECT CASE a WHEN 1 THEN 2 END", "SELECT CASE WHEN a THEN 2 END"},
		{"SELECT trim(a)", "SELECT trim(LEADING FROM a)"},
		// Query shape.
		{"SELECT a FROM t", "SELECT DISTINCT a FROM t"},
		{"SELECT a FROM t", "SELECT a FROM STREAM(t)"},
		{"SELECT a FROM t WHERE b", "SELECT a FROM t WHERE NOT b"},
		{"SELECT a FROM t GROUP BY a", "SELECT a FROM t GROUP BY ALL"},
		{"SELECT a FROM t GROUP BY a", "SELECT a FROM t GROUP BY a HAVING a > 1"},
		{"SELECT * FROM x JOIN y ON k", "SELECT * FROM x LEFT JOIN y ON k"},
		{"SELECT * FROM x LEFT SEMI JOIN y ON k", "SELECT * FROM x LEFT ANTI JOIN y ON k"},
		{"SELECT * FROM x JOIN y USING (k)", "SELECT * FROM x JOIN y ON k"},
		{"SELECT * FROM a JOIN (b JOIN c ON p) ON q", "SELECT * FROM a JOIN b ON p JOIN c ON q"},
		{"SELECT 1 UNION ALL SELECT 2", "SELECT 1 UNION SELECT 2"},
		{"SELECT 1 UNION ALL (SELECT 2 UNION SELECT 3)", "SELECT 1 UNION ALL SELECT 2 UNION SELECT 3"},
		{"SELECT * EXCEPT (a)", "SELECT *"},
		{"SELECT a FROM t", "SELECT a FROM t LIMIT 1"},
		{"SELECT a FROM t ORDER BY a", "SELECT a FROM t ORDER BY a DESC"},
		{"SELECT a FROM t ORDER BY a", "SELECT a FROM t ORDER BY a NULLS LAST"},
		{"SELECT * FROM read_files('/a', format => 'json')", "SELECT * FROM read_files('/a', format => 'csv')"},
	}
	for _, pr := range pairs {
		a := printed(t, "CREATE MATERIALIZED VIEW v AS "+pr[0])
		b := printed(t, "CREATE MATERIALIZED VIEW v AS "+pr[1])
		if a == b {
			t.Errorf("semantic edit printed the same:\n%s\n%s\n  -> %s", pr[0], pr[1], a)
		}
	}
	stmtPairs := [][2]string{
		{"CREATE STREAMING TABLE t AS SELECT 1", "CREATE MATERIALIZED VIEW t AS SELECT 1"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c EXPECT (a))", "CREATE STREAMING TABLE t (CONSTRAINT c EXPECT (a) ON VIOLATION DROP ROW)"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c EXPECT (a) ON VIOLATION DROP ROW)", "CREATE STREAMING TABLE t (CONSTRAINT c EXPECT (a) ON VIOLATION QUARANTINE)"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)))", "CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) ON VIOLATION FAIL UPDATE)"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)))", "CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(b)))"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) WARN AT 1)", "CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) WARN AT 2)"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) ERROR AT 1)", "CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) ERROR AT 1 THEN PAUSE PIPELINE)"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) WARN AT 1)", "CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)) WARN AT 1 NON BLOCKING)"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c GATE (row_count() >= 1))", "CREATE STREAMING TABLE t (CONSTRAINT c GATE (row_count() >= 2))"},
		{"CREATE STREAMING TABLE t (CONSTRAINT c EXPECT (a))", "CREATE STREAMING TABLE t (CONSTRAINT c GATE (unique(a)))"},
		{"CREATE STREAMING TABLE t (a INT)", "CREATE STREAMING TABLE t (a INT NOT NULL)"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq", "CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq STORED AS SCD TYPE 2"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq", "CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq COLUMNS * EXCEPT (op)"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq COLUMNS (a)", "CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq COLUMNS * EXCEPT (a)"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq", "CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) IGNORE NULL UPDATES SEQUENCE BY seq"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq", "CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET a = target.a"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET a = target.a", "CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET a = source.a"},
		{"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET a = target.a, b = target.b", "CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET b = target.b, a = target.a"},
		{"CREATE FLOW f AS INSERT INTO t BY NAME SELECT 1", "CREATE FLOW f AS INSERT INTO ONCE t BY NAME SELECT 1"},
	}
	for _, pr := range stmtPairs {
		if a, b := printed(t, pr[0]), printed(t, pr[1]); a == b {
			t.Errorf("semantic edit printed the same:\n%s\n%s\n  -> %s", pr[0], pr[1], a)
		}
	}
}

func TestScalarAndOffsetPrint(t *testing.T) {
	source := "CREATE MATERIALIZED VIEW example AS SELECT (SELECT max(v) FROM s) + lag(v, 2, 0) OVER (PARTITION BY k ORDER BY v) AS result FROM t WHERE v > (SELECT min(v) FROM s)"
	if got := printed(t, source); got != source+";\n" {
		t.Fatalf("got %q", got)
	}
}

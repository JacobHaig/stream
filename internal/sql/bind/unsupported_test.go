package bind_test

import (
	"errors"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/token"
)

// TestUnsupportedSQL checks that Databricks SQL the engine does not run is
// named in the error, with a hint, rather than reported as a generic syntax
// error or a misspelling of something else.
func TestUnsupportedSQL(t *testing.T) {
	tests := []struct{ src, msg, hint string }{
		// Clauses.
		{"SELECT a FROM t QUALIFY rank() OVER (ORDER BY a) = 1", "window function rank() OVER (...) is not supported", "only row_number() OVER (PARTITION BY ... ORDER BY ...) is supported, with a filter that keeps row 1"},
		{"SELECT a FROM t GROUP BY a QUALIFY a = 1", "QUALIFY needs a window function, such as QUALIFY row_number() OVER (PARTITION BY k ORDER BY t DESC) = 1", "filter groups with HAVING"},
		{"SELECT a, row_number() OVER (PARTITION BY a ORDER BY b) AS rn FROM t", "row_number() is supported only with a filter that keeps the first row of each partition, such as WHERE rn = 1", "number the rows in a subquery and filter them in the query around it, or write QUALIFY row_number() OVER (...) = 1"},
		{"SELECT a FROM t WINDOW w AS (ORDER BY a)", "WINDOW clauses are not supported", "write the window in the OVER clause: row_number() OVER (PARTITION BY k ORDER BY t DESC)"},
		{"SELECT a FROM t LATERAL VIEW explode(xs) e AS x", "LATERAL VIEW is not supported", "write the generator as a select item instead: SELECT a, explode(xs) AS x FROM t"},
		{"SELECT * FROM t PIVOT (sum(v) FOR k IN ('a', 'b'))", "PIVOT is not supported", "write one aggregate per value: sum(CASE WHEN k = 'a' THEN v END) AS a"},
		{"SELECT * FROM t UNPIVOT (v FOR k IN (a, b))", "UNPIVOT is not supported", "UNION ALL one SELECT per column"},
		{"SELECT * FROM t TABLESAMPLE (10 PERCENT)", "TABLESAMPLE is not supported", "a pipeline table keeps every row; filter with WHERE"},
		{"SELECT * FROM STREAM(t) WATERMARK ts DELAY OF INTERVAL 5 MINUTES", "WATERMARK in a query is not supported", "declare it on the streaming table: CREATE STREAMING TABLE t (WATERMARK FOR ts AS ts - INTERVAL '5' MINUTE) AS ..."},
		{"SELECT a FROM t DISTRIBUTE BY a", "DISTRIBUTE BY is not supported", "a table is an unordered set of rows; remove it"},
		{"SELECT a FROM t SORT BY a", "SORT BY is not supported", "a table is an unordered set of rows; remove it"},
		{"SELECT a, b, count(*) FROM t GROUP BY ROLLUP (a, b)", "GROUP BY ROLLUP is not supported", "write one GROUP BY per grouping and UNION ALL the results"},
		{"SELECT a, count(*) FROM t GROUP BY CUBE (a)", "GROUP BY CUBE is not supported", "write one GROUP BY per grouping and UNION ALL the results"},
		{"SELECT a, count(*) FROM t GROUP BY GROUPING SETS ((a), ())", "GROUPING SETS is not supported", "write one GROUP BY per grouping and UNION ALL the results"},

		// Functions.
		{"SELECT window(ts, '5 minutes'), count(*) FROM t GROUP BY 1", "function window is not supported", "group by a time window: GROUP BY window(ts, '10 minutes'), and select window.start and window.end"},
		{"SELECT window, count(*) FROM t GROUP BY window(ts, '5 minutes')", "a window is two columns", "select window.start and window.end"},
		{"SELECT count(*) FROM t GROUP BY window(ts, '10 minutes', '5 minutes')", "sliding windows are not supported: the slide of a window must be its length", "use window(ts, length) for windows that follow each other"},
		{"SELECT inline(xs) FROM t", "function inline is not supported", "only explode, explode_outer, posexplode and posexplode_outer are supported"},
		{"SELECT explode(xs) + 1 FROM t", "explode is a generator: it makes rows, so it can only be a whole item of a select list", "write SELECT ..., explode(...) AS name FROM ..., and use name in an outer query"},
		{"SELECT a FROM t WHERE explode(xs) = 1", "explode is a generator: it makes rows, so it can only be a whole item of a select list", "write SELECT ..., explode(...) AS name FROM ..., and use name in an outer query"},
		{"SELECT a, explode(xs), count(*) FROM t GROUP BY a", "explode cannot be used with GROUP BY or aggregates in the same SELECT", "explode in a subquery or a table first, and aggregate over that"},
		{"SELECT collect_list(a) FROM t", "function collect_list is not supported", "arrays, maps and structs come only from from_json for now; read a part with x.field, x[0] or m['key']"},
		{"SELECT approx_count_distinct(a) FROM t", "function approx_count_distinct is not supported", "use count(DISTINCT x) for an exact count"},
		{"SELECT schema_of_json(j) FROM t", "function schema_of_json is not supported", "use from_json(column, 'a INT, ...') to read JSON text, or get_json_object(column, '$.path') for one field"},
	}
	for _, tt := range tests {
		_, err := bind.Query(nil, "q.sql", tt.src)
		var e *token.Error
		if !errors.As(err, &e) {
			t.Errorf("%s: got %v, want a *token.Error", tt.src, err)
			continue
		}
		if e.Msg != tt.msg || e.Hint != tt.hint {
			t.Errorf("%s:\n got  %q (hint %q)\n want %q (hint %q)", tt.src, e.Msg, e.Hint, tt.msg, tt.hint)
		}
	}
}

// TestClauseWordsStayNames checks that the words of unsupported clauses can
// still be used as names, because none of them is reserved.
func TestClauseWordsStayNames(t *testing.T) {
	for _, src := range []string{
		"SELECT a pivot, b sort FROM t",
		"SELECT window, rollup FROM t GROUP BY window, rollup",
		"SELECT a FROM t qualify",
		"SELECT a FROM t AS lateral",
	} {
		if _, err := bind.Query(nil, "q.sql", src); err != nil {
			t.Errorf("%s: %v", src, err)
		}
	}
}

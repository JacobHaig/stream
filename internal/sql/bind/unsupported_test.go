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
		{"SELECT a FROM t QUALIFY row_number() OVER (ORDER BY a) = 1", "QUALIFY is not supported", "QUALIFY filters on window functions, which are not supported yet"},
		{"SELECT a FROM t GROUP BY a QUALIFY a = 1", "QUALIFY is not supported", "QUALIFY filters on window functions, which are not supported yet"},
		{"SELECT a FROM t WINDOW w AS (ORDER BY a)", "WINDOW clauses are not supported", "window functions (OVER ...) are not supported yet"},
		{"SELECT a FROM t LATERAL VIEW explode(xs) e AS x", "LATERAL VIEW is not supported", "generator functions such as explode are not supported yet"},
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
		{"SELECT window(ts, '5 minutes'), count(*) FROM t GROUP BY 1", "function window is not supported", "time windows are not supported yet: group by date_trunc of the time column, and bound the state with a watermark (WATERMARK FOR)"},
		{"SELECT explode(xs) FROM t", "function explode is not supported", "generator functions are not supported yet"},
		{"SELECT collect_list(a) FROM t", "function collect_list is not supported", "arrays, maps and structs are not supported yet"},
		{"SELECT approx_count_distinct(a) FROM t", "function approx_count_distinct is not supported", "use count(DISTINCT x) for an exact count"},
		{"SELECT FROM_JSON(j, 'a INT') FROM t", "function from_json is not supported", "use get_json_object(column, '$.path') to read one field of JSON text"},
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

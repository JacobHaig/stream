package parser_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/ast"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
)

var fuzzSeeds = []string{
	planExample,
	"SELECT a, b FROM t WHERE a > 1 AND b LIKE 'x%' GROUP BY a HAVING count(*) > 2",
	"WITH x AS (SELECT * EXCEPT (a) FROM STREAM(t)) SELECT x.* FROM x LEFT ANTI JOIN y ON x.k = y.k",
	"SELECT CASE WHEN a THEN -b::int ELSE CAST(c AS DECIMAL(5,2)) END, trim(BOTH 'x' FROM s), extract(YEAR FROM ts)",
	"SELECT 1 UNION ALL (SELECT 2 UNION SELECT 3) ORDER BY 1 DESC NULLS FIRST LIMIT 5",
	"CREATE STREAMING TABLE t (a INT NOT NULL COMMENT 'x', CONSTRAINT c EXPECT (a > 0) ON VIOLATION FAIL UPDATE) TBLPROPERTIES ('k' = 'v') AS SELECT 1",
	"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) IGNORE NULL UPDATES SEQUENCE BY seq STORED AS SCD TYPE 2 TRACK HISTORY ON * EXCEPT (x)",
	"CREATE FLOW f AS AUTO CDC INTO t FROM s KEYS (id) SEQUENCE BY seq ON UPDATE SET a = target.a, b = GREATEST(target.b, source.b)",
	"SELECT 'it''s', \"q\", r'\\d', `a``b`, 1.5e-3, .5, 10L, DATE '2020-01-01' /* c */ -- d",
	"SELECT `select`(a), `a b`.`c`, t.`from`, left(s, 1), `x``y` AS `from` FROM `x y` CROSS JOIN `left`('p')",
	"SELECT a NOT BETWEEN 1 AND 2, b NOT IN (1, 2), c IS NOT NULL, NOT d, ~e & f | g ^ h, i <=> j",
}

// FuzzParse checks that the parser never panics, that every error is a
// *token.Error with a position, and that whatever parses also prints, reparses
// to an equal tree, and prints the same again.
func FuzzParse(f *testing.F) {
	for _, s := range fuzzSeeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, src string) {
		check := func(err error) {
			if err == nil {
				return
			}
			var e *token.Error
			if !errors.As(err, &e) {
				t.Fatalf("error is %T, not *token.Error: %v", err, err)
			}
			_ = e.Error()
		}
		file, err := parser.ParseFile("fuzz.sql", src)
		check(err)
		if err == nil {
			roundTrip(t, file)
		}
		q, err := parser.ParseQuery("fuzz.sql", src)
		check(err)
		if err == nil {
			roundTrip(t, mustParse(t, "CREATE MATERIALIZED VIEW v AS "+ast.String(q)))
		}
		_, err = parser.ParseExpr("fuzz.sql", src)
		check(err)
		_, err = parser.ParseSelectItem("fuzz.sql", src)
		check(err)
	})
}

// TestFuzzSeedsRoundTrip runs the seed corpus as an ordinary test.
func TestFuzzSeedsRoundTrip(t *testing.T) {
	for _, s := range fuzzSeeds {
		if strings.HasPrefix(s, "SELECT") || strings.HasPrefix(s, "WITH") {
			s = "CREATE MATERIALIZED VIEW v AS " + s
		}
		roundTrip(t, mustParse(t, s))
	}
}

func BenchmarkParseFile(b *testing.B) {
	src := strings.Repeat(planExample+`
CREATE OR REFRESH MATERIALIZED VIEW per_country AS
WITH v AS (SELECT user_id, lower(trim(page)) AS page, day FROM page_views WHERE user_id IS NOT NULL)
SELECT u.country, v.day, count(*) AS views, count(DISTINCT v.user_id) AS users,
       sum(CASE WHEN v.page LIKE '/buy%' THEN 1 ELSE 0 END) AS buys
FROM v JOIN users u ON v.user_id = u.id AND u.active
GROUP BY u.country, v.day
HAVING count(*) > 10;
`, 10)
	b.SetBytes(int64(len(src)))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := parser.ParseFile("bench.sql", src); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseExpr(b *testing.B) {
	src := "coalesce(a, 0) + b * 2 > 10 AND name LIKE 'x%' AND day BETWEEN DATE '2024-01-01' AND DATE '2024-12-31'"
	b.ReportAllocs()
	for b.Loop() {
		if _, err := parser.ParseExpr("bench", src); err != nil {
			b.Fatal(err)
		}
	}
}

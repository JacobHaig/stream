package bind_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/sql/bind"
	"github.com/uhstray-io/stream/internal/sql/parser"
	"github.com/uhstray-io/stream/internal/sql/token"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// fakeSource is a source that only has a name, for binding tests.
type fakeSource struct{ name, desc string }

func (s fakeSource) Name() string   { return s.name }
func (s fakeSource) String() string { return s.desc }
func (fakeSource) Schema(context.Context) (*row.Schema, error) {
	return nil, errors.New("fake")
}
func (fakeSource) Latest(context.Context, []byte) ([]byte, error) { return nil, errors.New("fake") }
func (fakeSource) Read(context.Context, []byte, []byte) (plan.Batch, error) {
	return plan.Batch{}, errors.New("fake")
}

type fakeSources struct{}

func (fakeSources) ReadFiles(name, url string, opts map[string]string) (plan.Source, error) {
	if opts["format"] == "" {
		return nil, errors.New("read_files needs a format")
	}
	return fakeSource{name, "files(" + url + ", " + opts["format"] + ")"}, nil
}

func (fakeSources) ReadTable(loc string) (plan.Source, error) {
	return fakeSource{loc, "table(" + loc + ")"}, nil
}

func (fakeSources) ReadTableAt(loc string, travel bind.At) (plan.Source, error) {
	if travel.Tag == "missing" {
		return nil, errors.New("no tag missing")
	}
	return fakeSource{loc + "_at", fmt.Sprintf("table(%s) at %+v", loc, travel)}, nil
}

func (fakeSources) TableChanges(loc string, first, last int64) (plan.Source, error) {
	return fakeSource{fmt.Sprintf("%s_changes_%d_%d", loc, first, last), "changes(" + loc + ")"}, nil
}

// noTravel is the time-travel half of a fake Sources that has none.
type noTravel struct{}

func (noTravel) ReadTableAt(string, bind.At) (plan.Source, error) {
	return nil, errors.New("no time travel")
}

func (noTravel) TableChanges(string, int64, int64) (plan.Source, error) {
	return nil, errors.New("no time travel")
}

func cfg() *bind.Config { return &bind.Config{Sources: fakeSources{}} }

func bindFile(t *testing.T, src string) string {
	t.Helper()
	conf := cfg()
	conf.Tables = []string{"a2"}
	f, err := parser.ParseFile("test.sql", src)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := bind.Files(conf, f)
	if err != nil {
		t.Fatal(err)
	}
	return plan.FormatPipeline(&plan.Pipeline{Tables: tables})
}

func bindQuery(t *testing.T, src string) string {
	t.Helper()
	n, err := bind.Query(cfg(), "q", src)
	if err != nil {
		t.Fatal(err)
	}
	return plan.Format(n)
}

func lines(s ...string) string { return strings.Join(s, "\n") + "\n" }

func TestQueries(t *testing.T) {
	cases := []struct{ sql, want string }{
		{"SELECT * FROM t", lines("scan t")},
		{"SELECT a, b AS c, a + 1 AS d FROM t", lines("project a, b AS c, (a + 1) AS d", "  scan t")},
		{"SELECT a AS a FROM t", lines("project a", "  scan t")},
		{"SELECT * EXCEPT (x, y) FROM t", lines("project * EXCEPT (x, y)", "  scan t")},
		{"SELECT t.* FROM t", lines("project t.*", "  scan t")},
		{"SELECT DISTINCT a FROM t", lines("distinct", "  project a", "    scan t")},
		{"SELECT * FROM t WHERE a IS NOT NULL AND b IN (1, 2)",
			lines("filter ((a IS NOT NULL) AND (b IN (1, 2)))", "  scan t")},
		{"SELECT * FROM STREAM(t) x WHERE x.a = -1.5", lines("filter (x.a = -1.5)", "  scan t AS x")},
		{"SELECT * FROM t AS t", lines("scan t")},
		{"SELECT CASE WHEN a > 0 THEN 'p' ELSE 'n' END AS s, CAST(b AS INT) AS b FROM t",
			lines("project CASE WHEN (a > 0) THEN 'p' ELSE 'n' END AS s, CAST(b AS BIGINT) AS b", "  scan t")},
		{"SELECT a FROM t WHERE s NOT LIKE 'x%' AND u ILIKE 'Y' AND v NOT BETWEEN 1 AND 2",
			lines("project a", "  filter (((s NOT LIKE 'x%') AND (u ILIKE 'Y')) AND (v NOT BETWEEN 1 AND 2))", "    scan t")},
		{"SELECT coalesce(a, 0) AS a, lcase(b) AS b, DATE '2026-01-02' AS d FROM t",
			lines("project coalesce(a, 0) AS a, lower(b) AS b, DATE '2026-01-02' AS d", "  scan t")},
		{"SELECT day, count(*) AS n FROM t GROUP BY day",
			lines("aggregate keys (day) aggs (count(*) AS n)", "  scan t")},
		{"SELECT day, count(*) FROM t GROUP BY 1",
			lines("aggregate keys (day) aggs (count(*))", "  scan t")},
		{"SELECT date_trunc('DAY', ts) AS d, sum(x) AS s FROM t GROUP BY d",
			lines("aggregate keys (date_trunc('DAY', ts) AS d) aggs (sum(x) AS s)", "  scan t")},
		{"SELECT day, count(*) AS n FROM t GROUP BY ALL",
			lines("aggregate keys (day) aggs (count(*) AS n)", "  scan t")},
		{"SELECT count(*) AS n, day FROM t GROUP BY day",
			lines("project n, day", "  aggregate keys (day) aggs (count(*) AS n)", "    scan t")},
		{"SELECT day, sum(x) / count(*) AS mean FROM t GROUP BY day",
			lines("project day, (`sum(x)` / `count(*)`) AS mean",
				"  aggregate keys (day) aggs (sum(x), count(*))", "    scan t")},
		{"SELECT day, count(*) AS n FROM t GROUP BY day HAVING count(*) > 2",
			lines("filter (n > 2)", "  aggregate keys (day) aggs (count(*) AS n)", "    scan t")},
		{"SELECT day FROM t GROUP BY day HAVING max(x) > 2",
			lines("project day", "  filter (`max(x)` > 2)", "    aggregate keys (day) aggs (max(x))", "      scan t")},
		{"SELECT count(DISTINCT u) AS users, avg(x) AS a FROM t",
			lines("aggregate keys () aggs (count(DISTINCT u) AS users, avg(x) AS a)", "  scan t")},
		{"SELECT * FROM t JOIN u ON t.id = u.id AND u.x > 1",
			lines("join INNER on ((t.id = u.id) AND (u.x > 1))", "  scan t", "  scan u")},
		{"SELECT * FROM t LEFT ANTI JOIN u ON t.id = u.id",
			lines("join LEFT ANTI on (t.id = u.id)", "  scan t", "  scan u")},
		{"SELECT * FROM t FULL OUTER JOIN u ON t.id = u.id",
			lines("join FULL on (t.id = u.id)", "  scan t", "  scan u")},
		{"SELECT a FROM t UNION ALL SELECT a FROM u UNION ALL SELECT a FROM v",
			lines("union all", "  project a", "    scan t", "  project a", "    scan u", "  project a", "    scan v")},
		{"SELECT a FROM t UNION SELECT a FROM u",
			lines("distinct", "  union all", "    project a", "      scan t", "    project a", "      scan u")},
		{"WITH c AS (SELECT a FROM t WHERE a > 1) SELECT * FROM c",
			lines("project a AS c", "  filter (a > 1)", "    scan t")},
		{"WITH c AS (SELECT * FROM t) SELECT c.a FROM c",
			lines("project c.a", "  scan t AS c")},
		{"WITH c (x) AS (SELECT a FROM t) SELECT x FROM c",
			lines("project x", "  project a AS x AS c", "    scan t")},
		{"SELECT * FROM (SELECT a FROM t)", lines("project a", "  scan t")},
		{"SELECT s.a FROM (SELECT a FROM t) s JOIN (SELECT * FROM u WHERE b > 0) AS v ON s.a = v.a",
			lines("project s.a", "  join INNER on (s.a = v.a)", "    project a AS s", "      scan t",
				"    project * AS v", "      filter (b > 0)", "        scan u")},
		{"SELECT * FROM STREAM read_files('s3://b/p/', format => 'json')",
			lines("scan source q_files = files(s3://b/p/, json)")},
		{"SELECT * FROM `s3://lake/users`", lines("scan source s3://lake/users = table(s3://lake/users)")},
		{"SELECT ts + INTERVAL '90' MINUTE AS a, ts - INTERVAL '1 hour 30 minutes' AS b, ts + INTERVAL 2 DAYS AS c FROM t",
			lines("project (ts + INTERVAL '90' MINUTE) AS a, (ts - INTERVAL '90' MINUTE) AS b, (ts + INTERVAL '2' DAY) AS c", "  scan t")},
	}
	for _, c := range cases {
		t.Run(c.sql, func(t *testing.T) {
			if got := bindQuery(t, c.sql); got != c.want {
				t.Fatalf("got\n%swant\n%s", got, c.want)
			}
		})
	}
}

func TestWatermarkStatement(t *testing.T) {
	got := bindFile(t, `
CREATE STREAMING TABLE clicks (
  CONSTRAINT has_page EXPECT (page IS NOT NULL),
  WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) AS SELECT * FROM STREAM read_files('mem://clicks/', format => 'json');

CREATE STREAMING TABLE exact (WATERMARK FOR ts AS ts) AS SELECT * FROM STREAM(clicks);

CREATE STREAMING TABLE counted (WATERMARK FOR seq AS seq - 1000);
CREATE FLOW counted_cdc AS AUTO CDC INTO counted FROM STREAM(clicks) KEYS (page) SEQUENCE BY seq;
`)
	want := lines(
		"table clicks STREAMING TABLE",
		"  expect has_page (page IS NOT NULL) on violation WARN",
		"  watermark for event_time delay 10m0s",
		"  scan source clicks_files = files(mem://clicks/, json)",
		"table counted AUTO CDC SCD1",
		"  watermark for seq delay 1000",
		"  keys (page) sequence by seq",
		"  scan clicks",
		"table exact STREAMING TABLE",
		"  watermark for ts delay 0s",
		"  scan clicks",
	)
	if got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}
}

func TestStatements(t *testing.T) {
	got := bindFile(t, `
CREATE OR REFRESH STREAMING TABLE raw
COMMENT 'raw rows'
TBLPROPERTIES ('quality' = 'bronze')
AS SELECT * FROM STREAM read_files('mem://in/', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW typed (
  id BIGINT, score DOUBLE,
  CONSTRAINT has_id EXPECT (id IS NOT NULL) ON VIOLATION FAIL UPDATE,
  CONSTRAINT positive EXPECT (score > 0)
) AS SELECT id, score FROM raw;

CREATE STREAMING TABLE all_events;
CREATE FLOW a AS INSERT INTO all_events BY NAME SELECT * FROM STREAM(raw);
CREATE FLOW b AS INSERT INTO all_events BY NAME SELECT * FROM STREAM read_files('mem://more/', format => 'csv');

CREATE STREAMING TABLE hist;
CREATE FLOW hist_cdc AS AUTO CDC INTO hist FROM STREAM(raw)
KEYS (id, region) SEQUENCE BY ts COLUMNS (id, region, v) IGNORE NULL UPDATES
ON UPDATE SET v = GREATEST(target.v, source.v) STORED AS SCD TYPE 2;
`)
	want := lines(
		"table all_events STREAMING TABLE",
		"  union all by name",
		"    scan raw",
		"    scan source b_files = files(mem://more/, csv)",
		"table hist AUTO CDC SCD2",
		"  keys (id, region) sequence by ts columns (id, region, v) ignore null updates on update set v = greatest(target.v, source.v)",
		"  scan raw",
		"table raw STREAMING TABLE",
		`  comment "raw rows"`,
		"  property quality = bronze",
		"  scan source raw_files = files(mem://in/, json)",
		"table typed MATERIALIZED VIEW",
		"  expect has_id (id IS NOT NULL) on violation FAIL UPDATE",
		"  expect positive (score > 0) on violation WARN",
		"  project CAST(id AS BIGINT) AS id, CAST(score AS DOUBLE) AS score",
		"    project id, score",
		"      scan raw",
	)
	if got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}
}

func TestErrors(t *testing.T) {
	cases := []struct{ sql, want string }{
		{"SELECT * FROM t WHERE count(*) > 1", "aggregate function count is not allowed in WHERE"},
		{"SELECT lowr(a) FROM t", "unknown function lowr"},
		{"SELECT lowr(a) FROM t", "did you mean lower?"},
		{"SELECT a, count(*) FROM t GROUP BY b", "column a must be in GROUP BY"},
		{"SELECT * FROM t ORDER BY a", "ORDER BY has no meaning in a table definition"},
		{"SELECT * FROM t LIMIT 3", "LIMIT is not supported"},
		{"SELECT * FROM t CROSS JOIN u", "CROSS JOIN is not supported"},
		{"SELECT * FROM t JOIN u USING (id)", "USING is not supported"},
		{"SELECT max(min(a)) FROM t", "cannot be nested"},
		{"SELECT lower(a, b, c) FROM t", "lower takes 1 argument"},
		{"SELECT * FROM read_files('x')", "read_files needs a format"},
		{"SELECT * FROM read_file('x')", "did you mean read_files?"},
		{"SELECT a <=> b FROM t", "operator <=> is not supported"},
		{"SELECT CAST(a AS MAP<INT, INT>) FROM t", "a map key must be a string"},
		{"SELECT *, count(*) FROM t", "* is not valid in a query with GROUP BY"},
		{"SELECT ts + INTERVAL '1' MONTH FROM t", "a month has no fixed length"},
		{"SELECT * FROM t AT (VERSION => 2)", "unknown table t"},
		{"SELECT * FROM `/lake/t` AT (VERSION => 'x')", "VERSION => takes a version number"},
		{"SELECT * FROM `/lake/t` AT (VERSION => 0)", "VERSION => takes a version number"},
		{"SELECT * FROM `/lake/t` AT (TIMESTAMP => 'noon')", "TIMESTAMP => takes a time as text"},
		{"SELECT * FROM `/lake/t` AT (TAG => 3)", "TAG => takes the name of a tag"},
		{"SELECT * FROM `/lake/t` AT (TAG => 'missing')", "no tag missing"},
		{"WITH c AS (SELECT 1 AS x) SELECT * FROM c AT (VERSION => 1)", "c is a common table expression"},
		{"SELECT * FROM table_changes('/lake/t', 2)", "table_changes takes three arguments"},
		{"SELECT * FROM table_changes('/lake/t', 5, 2)", "the last version of table_changes is before the first"},
		{"SELECT * FROM table_changes('/lake/t', 0, 2)", "a version of table_changes is a number, from 1"},
		{"SELECT * FROM table_changes(t, 1, 2)", "the first argument of table_changes is the table's name as text"},
	}
	for _, c := range cases {
		t.Run(c.sql, func(t *testing.T) {
			_, err := bind.Query(cfg(), "q.sql", c.sql)
			if err == nil {
				t.Fatalf("no error, want %q", c.want)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v\nwant it to contain %q", err, c.want)
			}
			var te *token.Error
			if !errors.As(err, &te) {
				t.Fatalf("error %T is not a *token.Error", err)
			}
		})
	}
}

// A time-travel read binds to the source Sources makes for the location
// and the version, aliased by the table's name.
func TestTimeTravel(t *testing.T) {
	cases := []struct{ sql, want string }{
		{"SELECT * FROM `/lake/t` AT (VERSION => 2)", "scan source /lake/t_at = table(/lake/t) at {Version:2 "},
		{"SELECT o.id FROM `/lake/t` AT (TAG => 'v1') o", "Tag:v1} AS o"},
		{"SELECT * FROM table_changes('/lake/t', 2, 5)", "scan source /lake/t_changes_2_5 = changes(/lake/t)"},
	}
	for _, c := range cases {
		if got := bindQuery(t, c.sql); !strings.Contains(got, c.want) {
			t.Errorf("%s binds to\n%s\nwant it to contain %q", c.sql, got, c.want)
		}
	}
}

func TestErrorHasCaret(t *testing.T) {
	_, err := bind.Expr(cfg(), "Where", "user_id IS NOT NULL AND lowr(page) = 'x'")
	if err == nil {
		t.Fatal("no error")
	}
	want := lines(
		"Where:1:25: unknown function lowr",
		" 1 | user_id IS NOT NULL AND lowr(page) = 'x'",
		"   |                         ^",
		"hint: did you mean lower?",
	)
	if got := err.Error() + "\n"; got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}
}

func TestFileErrors(t *testing.T) {
	cases := []struct{ sql, want string }{
		{"CREATE STREAMING TABLE a AS SELECT * FROM b;", "unknown table b"},
		{"CREATE STREAMING TABLE ab AS SELECT * FROM t; CREATE STREAMING TABLE c AS SELECT * FROM abb;", "did you mean ab?"},
		{"CREATE STREAMING TABLE a AS SELECT * FROM a2; CREATE STREAMING TABLE a AS SELECT * FROM a2;", "table a is defined twice"},
		{"CREATE STREAMING TABLE a;", "streaming table a has no query and no flow writes to it"},
		{"CREATE MATERIALIZED VIEW m AS SELECT 1 AS x FROM a2; CREATE FLOW f AS INSERT INTO m BY NAME SELECT * FROM a2;", "a flow can write only into a streaming table"},
		{"CREATE FLOW f AS INSERT INTO nope BY NAME SELECT * FROM a2;", "unknown target table nope"},
		{"CREATE STREAMING TABLE u AS SELECT * FROM a2; CREATE FLOW f AS AUTO CDC INTO u FROM a2 KEYS (id) SEQUENCE BY s;", "must be a streaming table with no query"},
		{"CREATE STREAMING TABLE u; CREATE FLOW f AS AUTO CDC INTO u FROM a2 KEYS (id) APPLY AS TRUNCATE WHEN x SEQUENCE BY s;", "TRUNCATE WHEN is not supported"},
		{"CREATE MATERIALIZED VIEW m (WATERMARK FOR ts AS ts) AS SELECT * FROM a2;", "WATERMARK needs a streaming table"},
		{"CREATE STREAMING TABLE s (WATERMARK FOR ts AS other - INTERVAL '1' MINUTE) AS SELECT * FROM a2;", "must be the column minus an interval"},
		{"CREATE STREAMING TABLE s (WATERMARK FOR ts AS ts + INTERVAL '1' MINUTE) AS SELECT * FROM a2;", "must be the column minus an interval"},
		{"CREATE STREAMING TABLE s (WATERMARK FOR ts AS other) AS SELECT * FROM a2;", "must be computed from ts"},
		{"CREATE STREAMING TABLE s (WATERMARK FOR ts AS ts - INTERVAL '-1' MINUTE) AS SELECT * FROM a2;", "cannot be negative"},
		{"CREATE STREAMING TABLE s (WATERMARK FOR ts AS ts - -5) AS SELECT * FROM a2;", "cannot be negative"},
		{"CREATE STREAMING TABLE s (WATERMARK FOR ts AS ts - 1.5) AS SELECT * FROM a2;", "minus an interval or a whole number"},
		{"CREATE STREAMING TABLE s AS SELECT * FROM `/lake/t` AT (VERSION => 2);", "streaming table s cannot read /lake/t AT (...)"},
		{"CREATE STREAMING TABLE s AS SELECT * FROM table_changes('/lake/t', 1, 2);", "streaming table s cannot read table_changes(...)"},
		{"CREATE STREAMING TABLE s; CREATE FLOW f AS INSERT INTO s BY NAME SELECT * FROM `/lake/t` AT (VERSION => 2);", "streaming table s cannot read"},
		{"CREATE MATERIALIZED VIEW m AS SELECT * FROM STREAM(`/lake/t`) AT (VERSION => 2);", "STREAM(/lake/t) cannot have AT (...)"},
		{"CREATE MATERIALIZED VIEW m AS SELECT * FROM a2 AT (VERSION => 2);", "a2 is a table of this pipeline"},
	}
	for _, c := range cases {
		t.Run(c.sql, func(t *testing.T) {
			f, err := parser.ParseFile("p.sql", c.sql)
			if err != nil {
				t.Fatal(err)
			}
			conf := cfg()
			conf.Tables = []string{"a2"}
			_, err = bind.Files(conf, f)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v\nwant it to contain %q", err, c.want)
			}
		})
	}
}

func TestUDFAndViews(t *testing.T) {
	f, err := plan.NewFunc("is_vip", func(country string, views int64) bool { return views > 100 })
	if err != nil {
		t.Fatal(err)
	}
	conf := cfg()
	conf.Funcs = map[string]*plan.Func{"is_vip": f}
	conf.Views = map[string]plan.Node{"recent": plan.Filter{Input: plan.Scan{Table: "t"}, Cond: plan.Gt(plan.C("d"), plan.V(1))}}
	n, err := bind.Query(conf, "q", "SELECT * FROM recent WHERE IS_VIP(country, views)")
	if err != nil {
		t.Fatal(err)
	}
	want := lines("filter is_vip(country, views)", "  project * AS recent", "    filter (d > 1)", "      scan t")
	if got := plan.Format(n); got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}
	if _, err := bind.Query(conf, "q", "SELECT is_vip(a) FROM t"); err == nil || !strings.Contains(err.Error(), "is_vip takes 2 arguments") {
		t.Fatalf("got %v", err)
	}
}

func TestSelectList(t *testing.T) {
	in := plan.Scan{Table: "t"}
	n, err := bind.SelectList(cfg(), "SelectExpr", in, []string{"lower(page) AS page", "day"})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := plan.Format(n), lines("project lower(page) AS page, day", "  scan t"); got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}
	_, err = bind.SelectList(cfg(), "SelectExpr", in, []string{"day", "lowr(page)"})
	if err == nil || !strings.Contains(err.Error(), "SelectExpr:1:1: unknown function lowr\n 1 | lowr(page)") {
		t.Fatalf("got %v", err)
	}
}

func TestLoadDir(t *testing.T) {
	p, err := bind.LoadDir("../../../testdata/medallion", cfg())
	if err != nil {
		t.Fatal(err)
	}
	if p.Name != "medallion" || len(p.Tables) != 5 {
		t.Fatalf("got %s with %d tables", p.Name, len(p.Tables))
	}
}

func TestClosest(t *testing.T) {
	if c, ok := bind.Closest("user_di", []string{"user_id", "page", "day"}); !ok || c != "user_id" {
		t.Fatalf("got %q %v", c, ok)
	}
	if _, ok := bind.Closest("zzzz", []string{"user_id", "page"}); ok {
		t.Fatal("matched a far name")
	}
}

func TestInsertIntoByName(t *testing.T) {
	got := bindFile(t, `
CREATE STREAMING TABLE t (id BIGINT, name STRING);
CREATE FLOW a AS INSERT INTO t BY NAME SELECT id, name FROM STREAM(a2);
CREATE FLOW b AS INSERT INTO t BY NAME SELECT name, id FROM STREAM(a2);
`)
	want := lines(
		"table t STREAMING TABLE",
		"  project CAST(id AS BIGINT) AS id, CAST(name AS STRING) AS name",
		"    union all by name (id, name)",
		"      project id, name",
		"        scan a2",
		"      project name, id",
		"        scan a2",
	)
	if got != want {
		t.Fatalf("got\n%swant\n%s", got, want)
	}
}

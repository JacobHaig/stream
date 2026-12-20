package stream_test

import (
	"strings"
	"testing"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
)

// medallionGo is the scenario of testdata/medallion written in Go, in small
// named steps. SQL names a read_files source after its table or flow
// (<name>_files); the Go version uses the same names.
// land is the landing URL, mem://landing in the SQL files.
func medallionGo(land string) *stream.Pipeline {
	p := stream.NewPipeline("medallion")

	// Bronze: raw page views, as they land.
	viewFiles := p.ReadFiles("page_views_raw_files", land+"/page_views/", stream.JSON)
	raw := p.StreamingTable("page_views_raw", viewFiles)

	// Silver: the columns we use, and only rows with a user.
	columns := raw.Select("user_id", "page", "day")
	hasUser := stream.Expect("has_user", stream.Col("user_id").IsNotNull(), stream.Drop)
	views := p.StreamingTable("page_views", columns, hasUser)

	// Gold: views per day.
	perDay := views.GroupBy("day").Agg(stream.Count().As("views"))
	p.MaterializedView("views_per_day", perDay)

	// Users, kept up to date from change events.
	userEvents := p.ReadFiles("users_cdc_files", land+"/users/", stream.CSV)
	users := p.AutoCDC("users", userEvents,
		stream.Keys("id"),
		stream.SequenceBy("seq"),
		stream.DeleteWhen(stream.Col("op").Eq("delete")),
		stream.Except("op", "seq"),
	)

	// Gold: views per country.
	joined := views.Join(users, stream.Col("user_id").Eq(stream.Col("id")))
	perCountry := joined.GroupBy("country").Agg(stream.Count().As("views"))
	p.MaterializedView("views_per_country", perCountry)
	return p
}

func TestGoAndSQLBuildTheSamePlan(t *testing.T) {
	goPlan, err := medallionGo("mem://landing").Plan()
	if err != nil {
		t.Fatal(err)
	}
	sqlPipeline := stream.NewPipeline("medallion")
	err = sqlPipeline.LoadSQLDir("testdata/medallion")
	if err != nil {
		t.Fatal(err)
	}
	sqlPlan, err := sqlPipeline.Plan()
	if err != nil {
		t.Fatal(err)
	}
	g, s := plan.FormatPipeline(goPlan), plan.FormatPipeline(sqlPlan)
	if g != s {
		t.Fatalf("plans differ\n--- Go\n%s--- SQL\n%s", g, s)
	}
	if goPlan.Name != sqlPlan.Name {
		t.Errorf("names: Go %q, SQL %q", goPlan.Name, sqlPlan.Name)
	}
	t.Logf("plan:\n%s", g)
}

// Each pair is the same query written with the Go API and in SQL.
func TestGoAndSQLExpressionsMatch(t *testing.T) {
	p := stream.NewPipeline("x")
	src := p.ReadTable("t")
	isVIP := stream.Func("is_vip", func(country string, views int64) bool { return views > 100 })
	p.Register(isVIP)
	col := stream.Col
	cases := []struct {
		name string
		goDF *stream.DataFrame
		sql  string
	}{
		{"select star", src.Select("*"), "SELECT * FROM t"},
		{"where", src.Where(col("user_id").IsNotNull()), "SELECT * FROM t WHERE user_id IS NOT NULL"},
		{"where text", src.Where("a > 1 AND b <> 'x'"), "SELECT * FROM t WHERE a > 1 AND b <> 'x'"},
		{"where and", src.Where(col("a").Gt(1).And(col("b").Ne("x"))), "SELECT * FROM t WHERE a > 1 AND b <> 'x'"},
		{"negative literal", src.Where(col("a").Gt(-5)), "SELECT * FROM t WHERE a > -5"},
		{"in", src.Where(col("a").In(1, 2, 3)), "SELECT * FROM t WHERE a IN (1, 2, 3)"},
		{"between", src.Where(col("a").Between(1, 9)), "SELECT * FROM t WHERE a BETWEEN 1 AND 9"},
		{"like", src.Where(col("page").Like("/p/%")), "SELECT * FROM t WHERE page LIKE '/p/%'"},
		{"arith", src.Select(col("a").Add(1).Mul(col("b")).As("c")), "SELECT (a + 1) * b AS c FROM t"},
		{"cast", src.Select(col("a").Cast(stream.Float).As("a")), "SELECT CAST(a AS DOUBLE) AS a FROM t"},
		{"cast decimal", src.Select(col("a").CastDecimal(10, 2).As("a")), "SELECT CAST(a AS DECIMAL(10, 2)) AS a FROM t"},
		{"function", src.Select(stream.F("lower", col("page")).As("page"), "day"), "SELECT lower(page) AS page, day FROM t"},
		{"select expr", src.SelectExpr("lower(page) AS page", "day"), "SELECT lower(page) AS page, day FROM t"},
		{"case", src.Select(stream.When(col("a").Gt(0), "pos").Else("neg").As("s")), "SELECT CASE WHEN a > 0 THEN 'pos' ELSE 'neg' END AS s FROM t"},
		{"qualified", src.Alias("v").Select("v.a"), "SELECT v.a FROM t v"},
		{"drop", src.Drop("op", "seq"), "SELECT * EXCEPT (op, seq) FROM t"},
		{"distinct", src.Select("a").Distinct(), "SELECT DISTINCT a FROM t"},
		{"group", src.GroupBy("day").Agg(stream.Count().As("n"), stream.Sum("x").As("total")),
			"SELECT day, count(*) AS n, sum(x) AS total FROM t GROUP BY day"},
		{"group unnamed", src.GroupBy("day").Agg(stream.Max("x")), "SELECT day, max(x) FROM t GROUP BY day"},
		{"count distinct", src.GroupBy("day").Agg(stream.CountDistinct("user_id").As("users")),
			"SELECT day, count(DISTINCT user_id) AS users FROM t GROUP BY day"},
		{"having", src.GroupBy("day").Agg(stream.Count().As("n")).Where(col("n").Gt(10)),
			"SELECT day, count(*) AS n FROM t GROUP BY day HAVING count(*) > 10"},
		{"global agg", src.SelectExpr("count(*) AS n"), "SELECT count(*) AS n FROM t"},
		{"join", src.Join(p.ReadTable("u"), col("user_id").Eq(col("id")), stream.Left),
			"SELECT * FROM t LEFT JOIN u ON user_id = id"},
		{"semi join", src.Join(p.ReadTable("u"), "user_id = id", stream.Semi),
			"SELECT * FROM t LEFT SEMI JOIN u ON user_id = id"},
		{"union", src.Union(p.ReadTable("u")), "SELECT * FROM t UNION ALL SELECT * FROM u"},
		{"udf", src.Where(isVIP.Call(col("country"), col("views"))), "SELECT * FROM t WHERE is_vip(country, views)"},
		{"udf text", src.Where("is_vip(country, views)"), "SELECT * FROM t WHERE is_vip(country, views)"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			g, err := c.goDF.Plan()
			if err != nil {
				t.Fatal(err)
			}
			s, err := p.SQL(c.name, c.sql).Plan()
			if err != nil {
				t.Fatal(err)
			}
			if plan.Format(g) != plan.Format(s) {
				t.Fatalf("plans differ\n--- Go\n%s--- SQL\n%s", plan.Format(g), plan.Format(s))
			}
		})
	}
}

// HAVING over a named aggregate becomes a filter over the aggregate in both
// front ends; check that the shape is the one documented.
func TestHavingShape(t *testing.T) {
	p := stream.NewPipeline("x")
	n, err := p.SQL("q", "SELECT day, count(*) AS n FROM t GROUP BY day HAVING count(*) > 10").Plan()
	if err != nil {
		t.Fatal(err)
	}
	f, ok := n.(plan.Filter)
	if !ok {
		t.Fatalf("got %T, want a filter over the aggregate:\n%s", n, plan.Format(n))
	}
	if _, ok := f.Input.(plan.Aggregate); !ok || !strings.Contains(f.Cond.String(), "n") {
		t.Fatalf("unexpected shape:\n%s", plan.Format(n))
	}
}

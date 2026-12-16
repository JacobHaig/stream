package stream_test

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

func TestBuildErrorsNameTheTableAndFragment(t *testing.T) {
	p := stream.NewPipeline("shop")
	raw := p.ReadTable("raw")
	p.StreamingTable("clean", raw.Where("user_id IS NOT NUL"))
	p.MaterializedView("counts", raw.GroupBy("day").Agg(stream.Sum(42)))
	p.StreamingTable("lower", raw.Select(stream.F("lowr", stream.Col("page"))))
	p.StreamingTable("cdc_opt", raw, stream.Keys("id"))
	p.AutoCDC("users", raw, stream.Keys("id"))
	p.StreamingTable("clean", raw)

	_, err := p.Plan()
	if err == nil {
		t.Fatal("no error")
	}
	msg := err.Error()
	for _, want := range []string{
		"pipeline shop",
		"table clean: Where:1:",
		"sum(...): int is not a column",
		`F("lowr"): unknown function; did you mean lower?`,
		"table cdc_opt: Keys is an AutoCDC option; this is a streaming table",
		"table users: AutoCDC needs SequenceBy(...)",
		"table clean is defined twice",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("error does not contain %q:\n%s", want, msg)
		}
	}
}

func TestSQLErrorsAtBuild(t *testing.T) {
	p := stream.NewPipeline("x")
	p.StreamingTable("a", p.ReadTable("t"))
	p.SQLFile("b.sql", "CREATE MATERIALIZED VIEW b AS SELECT * FROM aa;")
	_, err := p.Plan()
	if err == nil || !strings.Contains(err.Error(), "b.sql:1:45: unknown table aa") || !strings.Contains(err.Error(), "did you mean a?") {
		t.Fatalf("got %v", err)
	}
}

func TestMixGoAndSQL(t *testing.T) {
	p := stream.NewPipeline("mix")
	p.SQLFile("gold.sql", "CREATE MATERIALIZED VIEW per_day AS SELECT day, count(*) AS n FROM views GROUP BY day;")
	p.StreamingTable("views", p.ReadTable("s3://lake/views"))
	p.AppendFlow("views", p.SQL("more", "SELECT * FROM STREAM read_files('mem://more/', format => 'json')"))
	pl, err := p.Plan()
	if err != nil {
		t.Fatal(err)
	}
	got := plan.FormatPipeline(pl)
	for _, want := range []string{
		"table per_day MATERIALIZED VIEW\n  aggregate keys (day) aggs (count(*) AS n)\n    scan views\n",
		"scan source views\n",
		"scan source more_files = read_files('mem://more/', format => 'json')\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("plan does not contain %q:\n%s", want, got)
		}
	}
}

func TestReadFilesOptions(t *testing.T) {
	p := stream.NewPipeline("x")
	ok := p.ReadFiles("f", "mem://in/", stream.CSV, stream.Evolve(stream.Rescue), stream.Glob("*.csv"), stream.FileOption("sep", ";"))
	if _, err := ok.Plan(); err != nil {
		t.Fatal(err)
	}
	n, _ := ok.Plan()
	want := "read_files('mem://in/', format => 'csv', pathglobfilter => '*.csv', schemaevolutionmode => 'rescue', sep => ';')"
	if got := plan.Format(n); !strings.Contains(got, want) {
		t.Fatalf("got %s, want %s", got, want)
	}
	bad := p.ReadFiles("f", "mem://in/", stream.Format("xml"))
	if err := bad.Err(); err == nil || !strings.Contains(err.Error(), `unsupported format "xml"`) {
		t.Fatalf("got %v", err)
	}
	bad = p.SQL("q", "SELECT * FROM read_files('mem://in/', format => 'json', schemaEvolutionMod => 'rescue')")
	if err := bad.Err(); err == nil || !strings.Contains(err.Error(), "did you mean schemaevolutionmode?") {
		t.Fatalf("got %v", err)
	}
}

func TestExprErrorsAreKept(t *testing.T) {
	p := stream.NewPipeline("x")
	type point struct{ X int }
	df := p.ReadTable("t").Where(stream.Col("a").Eq(point{1}))
	if err := df.Err(); err == nil || !strings.Contains(err.Error(), "stream_test.point cannot be a value") {
		t.Fatalf("got %v", err)
	}
	df = p.ReadTable("t").Where(42)
	if err := df.Err(); err == nil || !strings.Contains(err.Error(), "int is not a condition") {
		t.Fatalf("got %v", err)
	}
	df = p.ReadTable("t").Select(stream.Count())
	if err := df.Err(); err == nil || !strings.Contains(err.Error(), "GroupBy(...).Agg") {
		t.Fatalf("got %v", err)
	}
}

func TestWithColumnRenameDrop(t *testing.T) {
	p := stream.NewPipeline("x")
	t0 := p.ReadTable("t")
	cases := []struct {
		df   *stream.DataFrame
		want string
	}{
		{t0.WithColumn("day", "to_date(ts)"), "project * REPLACE (to_date(ts) AS day)\n  scan t\n"},
		{t0.WithColumn("n2", stream.Col("n").Mul(2)), "project * REPLACE ((n * 2) AS n2)\n  scan t\n"},
		{t0.Rename("uid", "user_id"), "project * RENAME (uid AS user_id)\n  scan t\n"},
		{t0.Drop("op"), "project * EXCEPT (op)\n  scan t\n"},
		{t0.Join(p.ReadTable("u"), "t.id = u.id", stream.Lookup), "join INNER LOOKUP on (t.id = u.id)\n  scan t\n  scan u\n"},
	}
	for _, c := range cases {
		n, err := c.df.Plan()
		if err != nil {
			t.Fatal(err)
		}
		if got := plan.Format(n); got != c.want {
			t.Errorf("got\n%swant\n%s", got, c.want)
		}
	}
}

func call(t *testing.T, u *stream.UDF, args ...row.Value) row.Value {
	t.Helper()
	e, err := u.Call(make([]any, len(args))...).Plan()
	if err != nil {
		t.Fatal(err)
	}
	return e.(plan.UDF).Fn.Call(args)
}

func TestFuncs(t *testing.T) {
	isVIP := stream.Func("is_vip", func(country string, views int64) bool { return country == "nl" && views > 100 })
	if v := call(t, isVIP, row.String("nl"), row.Int(101)); !v.Bool() {
		t.Fatalf("got %v", v)
	}
	if v := call(t, isVIP, row.Null(), row.Int(101)); !v.IsNull() {
		t.Fatalf("NULL argument: got %v", v)
	}

	orDefault := stream.Func2("or_default", func(s *string, d string) string {
		if s == nil {
			return d
		}
		return *s
	})
	if v := call(t, orDefault, row.Null(), row.String("x")); v.Str() != "x" {
		t.Fatalf("got %v", v)
	}
	if v := call(t, orDefault, row.String("y"), row.String("x")); v.Str() != "y" {
		t.Fatalf("got %v", v)
	}

	half := stream.Func1("half", func(x float64) *float64 {
		if x == 0 {
			return nil
		}
		h := x / 2
		return &h
	})
	if v := call(t, half, row.Float(3)); v.Float() != 1.5 {
		t.Fatalf("got %v", v)
	}
	if v := call(t, half, row.Float(0)); !v.IsNull() {
		t.Fatalf("got %v", v)
	}

	day := stream.Func3("day_of", func(ts time.Time, off int64, b []byte) string {
		return ts.Add(time.Duration(off)*time.Hour).Format("2006-01-02") + string(b)
	})
	ts := time.Date(2026, 12, 7, 23, 0, 0, 0, time.UTC)
	if v := call(t, day, row.Timestamp(ts), row.Int(2), row.Bytes([]byte("!"))); v.Str() != "2026-12-08!" {
		t.Fatalf("got %v", v)
	}

	failing := stream.Func("parse", func(s string) (int64, error) { return 0, errors.New("bad") })
	if v := call(t, failing, row.String("x")); !v.IsNull() {
		t.Fatalf("an error must give NULL, got %v", v)
	}

	for _, c := range []struct {
		fn   any
		want string
	}{
		{42, "int is not a function"},
		{func(x int32) bool { return true }, "parameter 1 has type int32"},
		{func() bool { return true }, "must take 1 to 3 arguments"},
		{func(x string) (bool, bool) { return true, true }, "must return a value, or a value and an error"},
	} {
		_, err := stream.Func("f", c.fn).Call(stream.Col("a")).Plan()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("Func(%T): got %v, want %q", c.fn, err, c.want)
		}
	}
	if _, err := isVIP.Call(stream.Col("a")).Plan(); err == nil || !strings.Contains(err.Error(), "takes 2 arguments, got 1") {
		t.Errorf("got %v", err)
	}
}

func TestGet(t *testing.T) {
	s := row.MustSchema(
		row.Column{Name: "name", Kind: row.KindString},
		row.Column{Name: "views", Kind: row.KindInt},
		row.Column{Name: "country", Kind: row.KindString},
	)
	r := row.Make(row.String("ann"), row.Int(7))

	if v, err := stream.Get[int64](r, s, "views"); err != nil || v != 7 {
		t.Fatalf("got %v %v", v, err)
	}
	if v, err := stream.Get[float64](r, s, "views"); err != nil || v != 7 {
		t.Fatalf("int as float: got %v %v", v, err)
	}
	if v, err := stream.Get[*string](r, s, "country"); err != nil || v != nil {
		t.Fatalf("missing trailing column must be NULL: got %v %v", v, err)
	}
	if _, err := stream.Get[bool](r, s, "name"); err == nil || !strings.Contains(err.Error(), `column "name" is string, not bool`) {
		t.Fatalf("got %v", err)
	}
	if _, err := stream.Get[string](r, s, "nme"); !errors.Is(err, stream.ErrNoColumn) || !strings.Contains(err.Error(), "did you mean name?") {
		t.Fatalf("got %v", err)
	}

	rec := stream.Record{Row: r, Schema: s}
	if v, err := rec.Get[string]("name"); err != nil || v != "ann" {
		t.Fatalf("got %v %v", v, err)
	}
	batch := plan.Batch{Schema: s}
	batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: r, Weight: -1})
	for rec, w := range stream.Records(batch) {
		if w != -1 || rec.Value("name").Str() != "ann" {
			t.Fatalf("got %v %d", rec.Row, w)
		}
	}
}

func TestFeedName(t *testing.T) {
	for loc, want := range map[string]string{
		"s3://lake/shop/bronze/": "bronze",
		"mem://x/lake/bronze":    "bronze",
		"/data/my table":         "my_table",
		"file:///":               "table_feed",
	} {
		if got := stream.FeedName(loc); got != want {
			t.Errorf("FeedName(%q) = %q, want %q", loc, got, want)
		}
	}
}

// A table read by location compiles: its source has a valid name.
func TestReadTableByLocationCompiles(t *testing.T) {
	ctx := t.Context()
	lake, in := memURL(t), memURL(t)
	up := stream.NewPipeline("up", stream.Storage(lake))
	put(t, in, "v/1.jsonl", `{"a":1}`)
	up.StreamingTable("bronze", up.ReadFiles("files", in+"/v/", stream.JSON))
	if _, err := up.Compile(ctx); err != nil {
		t.Fatal(err)
	}
	down := stream.NewPipeline("down")
	down.MaterializedView("copy", down.ReadTable(lake+"/bronze"))
	pl, err := down.Plan()
	if err != nil {
		t.Fatal(err)
	}
	if got := plan.FormatPipeline(pl); !strings.Contains(got, "scan source bronze\n") {
		t.Fatalf("got\n%s", got)
	}
}

// TestReadTableByAbsolutePath reads a table by the absolute path the OS
// gives (C:\... on Windows): it is a location, not a table name.
func TestReadTableByAbsolutePath(t *testing.T) {
	down := stream.NewPipeline("down")
	down.MaterializedView("copy", down.ReadTable(filepath.Join(t.TempDir(), "bronze")))
	pl, err := down.Plan()
	if err != nil {
		t.Fatal(err)
	}
	if got := plan.FormatPipeline(pl); !strings.Contains(got, "scan source ") {
		t.Fatalf("got\n%s", got)
	}
}

func TestTableLocation(t *testing.T) {
	for _, c := range []struct{ storage, want string }{
		{"s3://lake/shop", "s3://lake/shop/users"},
		{"s3://lake/shop/", "s3://lake/shop/users"},
		{"s3://lake/shop?region=eu", "s3://lake/shop/users?region=eu"},
		{"", ""},
	} {
		if got := stream.TableLocation(c.storage, "users"); got != c.want {
			t.Errorf("TableLocation(%q) = %q, want %q", c.storage, got, c.want)
		}
		if got := plan.TableLocation(c.storage, "users"); got != stream.TableLocation(c.storage, "users") {
			t.Errorf("differs from plan.TableLocation: %q", got)
		}
	}
	p := stream.NewPipeline("x", stream.Storage("mem://lake"))
	p.StreamingTable("moved", p.ReadTable("t"), stream.Location("mem://elsewhere/m"))
	if got := p.TableLocation("moved"); got != "mem://elsewhere/m" {
		t.Errorf("Location option ignored: %q", got)
	}
	if got := p.TableLocation("other"); got != "mem://lake/other" {
		t.Errorf("default: %q", got)
	}
}

// TestTableLocationUsesOneSeparator checks that a storage URL that is a bare
// local path (what storage.Open reads as a directory) does not come back
// with the OS separator and '/' mixed, as it did on Windows.
func TestTableLocationUsesOneSeparator(t *testing.T) {
	lake := filepath.Join(t.TempDir(), "lake")
	loc := stream.TableLocation(lake, "orders")
	if strings.ContainsAny(loc, `\`) {
		t.Errorf("TableLocation(%q, \"orders\") = %q: backslash left in the path", lake, loc)
	}
	if want := filepath.ToSlash(lake) + "/orders"; loc != want {
		t.Errorf("TableLocation(%q, \"orders\") = %q, want %q", lake, loc, want)
	}

	// The location still opens the directory the pipeline writes to, so the
	// change is spelling only.
	b, err := storage.Open(t.Context(), loc)
	if err != nil {
		t.Fatalf("storage.Open(%q): %v", loc, err)
	}
	if err := b.Put(t.Context(), "k", strings.NewReader("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(lake, "orders", "k")); err != nil {
		t.Errorf("wrote somewhere else: %v", err)
	}

	// Windows spellings, checked on every OS through plan's rule: a trailing
	// separator must not survive either.
	if runtime.GOOS == "windows" {
		for _, c := range []struct{ storage, want string }{
			{`C:\lake`, "C:/lake/orders"},
			{`C:\lake\`, "C:/lake/orders"},
			{`C:/lake`, "C:/lake/orders"},
		} {
			if got := stream.TableLocation(c.storage, "orders"); got != c.want {
				t.Errorf("TableLocation(%q) = %q, want %q", c.storage, got, c.want)
			}
		}
	}
}

func TestEpochLimits(t *testing.T) {
	p := stream.NewPipeline("x")
	goDF := p.ReadFiles("f_files", "mem://in/", stream.JSON, stream.MaxFilesPerEpoch(10), stream.MaxBytesPerEpoch(64<<20))
	sqlDF := p.SQL("f", "SELECT * FROM STREAM read_files('mem://in/', format => 'json', maxFilesPerEpoch => 10, maxBytesPerEpoch => 67108864)")
	g, err := goDF.Plan()
	if err != nil {
		t.Fatal(err)
	}
	s, err := sqlDF.Plan()
	if err != nil {
		t.Fatal(err)
	}
	if plan.Format(g) != plan.Format(s) {
		t.Fatalf("Go and SQL differ\n%s%s", plan.Format(g), plan.Format(s))
	}
	if !strings.Contains(plan.Format(g), "maxbytesperepoch => '67108864'") {
		t.Fatalf("got %s", plan.Format(g))
	}
	for _, ok := range []string{"'128m'", "'1GiB'", "'64 MB'", "0", "1024"} {
		df := p.SQL("q", "SELECT * FROM read_files('mem://in/', format => 'json', maxBytesPerEpoch => "+ok+")")
		if err := df.Err(); err != nil {
			t.Errorf("%s: %v", ok, err)
		}
	}
	for _, bad := range []string{"'lots'", "-1", "'12x'"} {
		df := p.SQL("q", "SELECT * FROM read_files('mem://in/', format => 'json', maxBytesPerEpoch => "+bad+")")
		if err := df.Err(); err == nil || !strings.Contains(err.Error(), "maxBytesPerEpoch") {
			t.Errorf("%s: got %v", bad, err)
		}
	}
	if err := p.ReadFiles("f", "mem://in/", stream.JSON, stream.MaxFilesPerEpoch(-1)).Err(); err == nil {
		t.Error("negative maxFilesPerEpoch accepted")
	}
}

// DefaultReadOptions fills in read_files options in Go and SQL; options a
// source sets itself win.
func TestDefaultReadOptions(t *testing.T) {
	p := stream.NewPipeline("x", stream.DefaultReadOptions(stream.Evolve(stream.Rescue), stream.MaxFilesPerEpoch(5)))
	cases := []struct {
		df   *stream.DataFrame
		want string
	}{
		{p.ReadFiles("f", "mem://in/", stream.JSON),
			"read_files('mem://in/', format => 'json', maxfilesperepoch => '5', schemaevolutionmode => 'rescue')"},
		{p.ReadFiles("f", "mem://in/", stream.JSON, stream.Evolve(stream.FailOnNewColumns)),
			"read_files('mem://in/', format => 'json', maxfilesperepoch => '5', schemaevolutionmode => 'failOnNewColumns')"},
		{p.SQL("q", "SELECT * FROM read_files('mem://in/', format => 'json')"),
			"read_files('mem://in/', format => 'json', maxfilesperepoch => '5', schemaevolutionmode => 'rescue')"},
		{p.SQL("q", "SELECT * FROM read_files('mem://in/', format => 'json', schemaEvolutionMode => 'none')"),
			"read_files('mem://in/', format => 'json', maxfilesperepoch => '5', schemaevolutionmode => 'none')"},
	}
	for i, c := range cases {
		n, err := c.df.Plan()
		if err != nil {
			t.Fatal(err)
		}
		if got := plan.Format(n); !strings.Contains(got, c.want) {
			t.Errorf("case %d: got %s, want %s", i, got, c.want)
		}
	}
	bad := stream.NewPipeline("x", stream.DefaultReadOptions(stream.FileOption("bogus", "1")))
	if err := bad.ReadFiles("f", "mem://in/", stream.JSON).Err(); err == nil || !strings.Contains(err.Error(), "unknown read_files option bogus") {
		t.Fatalf("got %v", err)
	}

	// An option set to the value the source already uses describes nothing,
	// so it is left out. A loader that fills the default in (reading a
	// project through its stream.yaml does) must not change the source.
	noOp := stream.NewPipeline("x", stream.DefaultReadOptions(stream.Evolve(stream.AddNewColumns)))
	n, err := noOp.ReadFiles("f", "mem://in/", stream.JSON).Plan()
	if err != nil {
		t.Fatal(err)
	}
	if want := "read_files('mem://in/', format => 'json')"; !strings.Contains(plan.Format(n), want) {
		t.Errorf("got %s, want %s", plan.Format(n), want)
	}
}

// TestFingerprintIgnoresNoOpReadOptions checks that a table's fingerprint
// describes the pipeline and not the loader that built it: a read option
// set to the value the source already uses leaves it alone, while a real
// mode changes it.
func TestFingerprintIgnoresNoOpReadOptions(t *testing.T) {
	fingerprint := func(opts ...stream.PipelineOption) string {
		t.Helper()
		p := stream.NewPipeline("x", append([]stream.PipelineOption{stream.Storage("mem://lake")}, opts...)...)
		p.StreamingTable("t", p.ReadFiles("f", "mem://in/", stream.JSON))
		pl, err := p.Plan()
		if err != nil {
			t.Fatal(err)
		}
		prog, err := plan.Compile(t.Context(), pl)
		if err != nil {
			t.Fatal(err)
		}
		return prog.Tables()[0].Fingerprint
	}
	plain := fingerprint()
	if got := fingerprint(stream.DefaultReadOptions(stream.Evolve(stream.AddNewColumns))); got != plain {
		t.Errorf("the default evolution mode changed the fingerprint:\n%s\n%s", plain, got)
	}
	if got := fingerprint(stream.DefaultReadOptions(stream.Evolve(stream.Rescue))); got == plain {
		t.Error("evolution mode rescue did not change the fingerprint")
	}
}

func TestIngestionReadOptions(t *testing.T) {
	pipeline := stream.NewPipeline("shop", stream.DefaultReadOptions(stream.SkipBad(stream.SkipFile), stream.ChunkRetries(5)))
	fromGo := pipeline.ReadFiles("f_files", "mem://in/", stream.JSON, stream.IngestMode(stream.Permissive),
		stream.SkipBad(stream.SkipSegment), stream.ChunkRetries(0), stream.WithSchemaPolicy(stream.GrowSchemaOnce), stream.MemoryBound(64<<20))
	fromSQL := pipeline.SQL("f", "SELECT * FROM STREAM read_files('mem://in/', format => 'json', ingestMode => 'Permissive', skipMode => 'segment', chunkRetries => 0, schemaPolicy => 'growOnce', memoryBound => '64MiB')")
	var description string
	for _, frame := range []*stream.DataFrame{fromGo, fromSQL} {
		node, err := frame.Plan()
		if err != nil {
			t.Fatal(err)
		}
		got := plan.Format(node)
		if description != "" && description != got {
			t.Fatalf("Go and SQL differ\n%s%s", description, got)
		}
		description = got
		for _, want := range []string{"ingestmode => 'permissive'", "skipmode => 'segment'", "chunkretries => '0'", "schemapolicy => 'grow once'", "memorybound => '67108864'"} {
			if !strings.Contains(got, want) {
				t.Errorf("%s missing in %s", want, got)
			}
		}
	}
}

func TestInvalidIngestionReadOptions(t *testing.T) {
	pipeline := stream.NewPipeline("shop")
	for option, value := range map[string]string{"ingestMode": "'unknown'", "skipMode": "'row'", "chunkRetries": "'-1'", "schemaPolicy": "'anything'", "memoryBound": "0"} {
		frame := pipeline.SQL("f", "SELECT * FROM read_files('mem://in/', format => 'json', "+option+" => "+value+")")
		if err := frame.Err(); err == nil || !strings.Contains(err.Error(), option) {
			t.Errorf("%s: got %v", option, err)
		}
	}
	for _, option := range []stream.ReadOption{stream.IngestMode(200), stream.SkipBad(200), stream.ChunkRetries(-1), stream.WithSchemaPolicy(200), stream.MemoryBound(-1)} {
		if err := pipeline.ReadFiles("f", "mem://in/", stream.JSON, option).Err(); err == nil {
			t.Error("invalid Go option accepted")
		}
	}
}

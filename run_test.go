package stream_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
)

// runner drives a compiled program epoch by epoch without the engine, and
// keeps every table's integrated contents.
type runner struct {
	g       *dataflow.Graph
	offsets map[string][]byte
	tables  map[string]map[row.Row]int64
	schemas map[string]*row.Schema
}

func newRunner(prog *plan.Program) *runner {
	return &runner{g: prog.NewGraph(), offsets: map[string][]byte{},
		tables: map[string]map[row.Row]int64{}, schemas: map[string]*row.Schema{}}
}

func (r *runner) epoch(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	in := map[dataflow.NodeID]any{}
	for _, s := range r.g.Sources() {
		from := r.offsets[s.Name()]
		to, err := s.Latest(ctx, from)
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.Read(ctx, from, to)
		if err != nil {
			t.Fatal(err)
		}
		in[s.ID()] = b
		r.offsets[s.Name()] = to
	}
	res, err := r.g.Exec(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range r.g.Tables() {
		out, _ := res.Output(tb.ID()).(dataflow.RowBatch)
		m := r.tables[tb.Name()]
		if m == nil {
			m = map[row.Row]int64{}
			r.tables[tb.Name()] = m
		}
		if out.Schema != nil {
			r.schemas[tb.Name()] = out.Schema
		}
		for _, c := range out.Rows {
			m[c.Row] += c.Weight
			if m[c.Row] == 0 {
				delete(m, c.Row)
			}
		}
	}
}

// contents returns a table's rows as sorted text, one row per line, with
// columns named by the table's latest schema.
func (r *runner) contents(name string) string {
	s := r.schemas[name]
	var lines []string
	for rw, w := range r.tables[name] {
		var parts []string
		for i := range rw.Len() {
			v := rw.Get(i)
			col := fmt.Sprint(i)
			if s != nil && i < s.Len() {
				col = s.Column(i).Name
			}
			parts = append(parts, col+"="+v.String())
		}
		lines = append(lines, fmt.Sprintf("%s x%d", strings.Join(parts, " "), w))
	}
	slices.Sort(lines)
	return strings.Join(lines, "\n")
}

var memSeq atomic.Int64

// memURL returns a mem:// bucket URL that no other test, and no other run
// of this test (go test -count), uses: mem:// buckets live as long as the
// process.
func memURL(t *testing.T) string {
	name := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' {
			return r
		}
		return '-'
	}, t.Name())
	return fmt.Sprintf("mem://%s-%d", name, memSeq.Add(1))
}

// loadSQLDir reads every .sql file of dir into p, with "mem://landing"
// replaced by land.
func loadSQLDir(t *testing.T, p *stream.Pipeline, dir, land string) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.sql"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no SQL files in %s: %v", dir, err)
	}
	for _, path := range paths {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		p.SQLFile(filepath.Base(path), strings.ReplaceAll(string(src), "mem://landing", land))
	}
}

func put(t *testing.T, url, key, data string) {
	t.Helper()
	b, err := storage.Open(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Put(t.Context(), key, strings.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}

// The scenario of testdata/medallion, run with the Go and the SQL front end
// on the same files, gives the same tables after every epoch.
func TestGoAndSQLGiveTheSameResults(t *testing.T) {
	land := memURL(t)
	put(t, land, "page_views/day1.jsonl",
		`{"user_id":1,"page":"/home","day":"d1"}`+"\n"+
			`{"user_id":2,"page":"/cart","day":"d1"}`+"\n"+
			`{"user_id":null,"page":"/home","day":"d1"}`)
	put(t, land, "users/u1.csv", "id,name,country,op,seq\n1,ann,nl,upsert,1\n2,bob,de,upsert,1\n")

	goProg, err := medallionGo(land).Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	sqlP := stream.NewPipeline("medallion")
	loadSQLDir(t, sqlP, "testdata/medallion", land)
	sqlProg, err := sqlP.Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	goRun, sqlRun := newRunner(goProg), newRunner(sqlProg)
	tables := []string{"page_views_raw", "page_views", "views_per_day", "users", "views_per_country"}
	check := func(step string) {
		t.Helper()
		goRun.epoch(t)
		sqlRun.epoch(t)
		for _, tb := range tables {
			g, s := goRun.contents(tb), sqlRun.contents(tb)
			if g != s {
				t.Fatalf("%s: table %s differs\n--- Go\n%s\n--- SQL\n%s", step, tb, g, s)
			}
		}
	}
	check("day 1")
	if got, want := goRun.contents("views_per_day"), "day=d1 views=2 x1"; got != want {
		t.Fatalf("views_per_day = %q, want %q", got, want)
	}

	// Day 2: a new field (seq) appears in the page views, a user moves and
	// a user is deleted.
	put(t, land, "page_views/day2.jsonl", `{"user_id":1,"page":"/pay","day":"d2","seq":7}`)
	put(t, land, "users/u2.csv", "id,name,country,op,seq\n1,ann,be,upsert,2\n2,bob,de,delete,2\n")
	check("day 2")
	if got := goRun.contents("page_views_raw"); !strings.Contains(got, "seq=7") {
		t.Fatalf("bronze did not gain seq:\n%s", got)
	}
	if got, want := goRun.contents("views_per_country"), "country=be views=2 x1"; got != want {
		t.Fatalf("views_per_country = %q, want %q", got, want)
	}
}

func TestCompileErrorsNameTheColumn(t *testing.T) {
	land := memURL(t)
	put(t, land, "v.jsonl", `{"user_id":1,"page":"/home"}`)
	p := stream.NewPipeline("typo")
	raw := p.ReadFiles("files", land+"/", stream.JSON)
	p.StreamingTable("t", raw.Select("user_di", "page"))
	_, err := p.Compile(t.Context())
	if err == nil || !strings.Contains(err.Error(), "user_di") || !strings.Contains(err.Error(), "did you mean user_id?") ||
		!strings.Contains(err.Error(), "(table defined at run_test.go:") {
		t.Fatalf("got %v", err)
	}
	var be *plan.BindError
	if !errors.As(err, &be) || be.Table != "t" {
		t.Fatalf("not a *plan.BindError for t: %v", err)
	}

	sqlP := stream.NewPipeline("typo")
	sqlP.SQLFile("silver.sql", "CREATE STREAMING TABLE t AS\nSELECT user_di, page FROM STREAM read_files('"+land+"/', format => 'json');")
	_, err = sqlP.Compile(t.Context())
	if err == nil || !strings.Contains(err.Error(), "did you mean user_id?") || !strings.Contains(err.Error(), "(table defined at silver.sql:1:1)") ||
		!strings.Contains(err.Error(), "silver.sql:2:8: ") {
		t.Fatalf("got %v", err)
	}
}

// A SELECT * silver table follows a column that bronze gains; WithColumn
// adds a new column and replaces an existing one.
func TestLiveStarAndWithColumn(t *testing.T) {
	land := memURL(t)
	put(t, land, "v/1.jsonl", `{"user_id":1,"page":"/Home"}`)
	p := stream.NewPipeline("star")
	raw := p.StreamingTable("raw", p.ReadFiles("files", land+"/v/", stream.JSON))
	p.StreamingTable("silver", raw.Select("*"))
	lowered := raw.WithColumn("page", stream.F("lower", stream.Col("page"))).
		WithColumn("n", stream.Lit(int64(1))).
		Rename("user_id", "uid")
	p.StreamingTable("lowered", lowered)
	prog, err := p.Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(prog)
	r.epoch(t)
	if got, want := r.contents("lowered"), "uid=1 page=/home n=1 x1"; got != want {
		t.Fatalf("lowered = %q, want %q", got, want)
	}
	put(t, land, "v/2.jsonl", `{"user_id":2,"page":"/x","seq":7}`)
	r.epoch(t)
	if got := r.contents("silver"); !strings.Contains(got, "user_id=2 page=/x seq=7 x1") {
		t.Fatalf("silver did not follow the new column:\n%s", got)
	}
}

// SQL constructs that the binder rewrites (CTEs, subquery aliases, HAVING,
// expressions over aggregates, UNION ALL) compile and give the right rows.
func TestSQLShapesRun(t *testing.T) {
	land := memURL(t)
	put(t, land, "o/1.jsonl", `{"id":1,"cust":"a","amount":10}`+"\n"+`{"id":2,"cust":"a","amount":30}`+"\n"+`{"id":3,"cust":"b","amount":5}`)
	p := stream.NewPipeline("shapes")
	p.SQLFile("p.sql", strings.ReplaceAll(`
CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('LAND/o/', format => 'json');
CREATE MATERIALIZED VIEW big AS
WITH per AS (SELECT cust, sum(amount) AS total, count(*) AS n FROM orders GROUP BY cust)
SELECT c.cust, c.total / c.n AS mean FROM per c WHERE c.total > 1;
CREATE MATERIALIZED VIEW having_q AS
SELECT cust, max(amount) - min(amount) AS spread FROM orders GROUP BY cust HAVING count(*) > 1;
CREATE MATERIALIZED VIEW joined AS
SELECT o.id, s.total FROM orders o JOIN (SELECT cust, sum(amount) AS total FROM orders GROUP BY cust) s ON o.cust = s.cust;
CREATE MATERIALIZED VIEW both AS
SELECT id FROM orders WHERE cust = 'a' UNION ALL SELECT id FROM orders WHERE amount < 10;
`, "LAND", land))
	prog, err := p.Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(prog)
	r.epoch(t)
	for table, want := range map[string]string{
		"big":      "cust=a mean=20.0 x1\ncust=b mean=5.0 x1",
		"having_q": "cust=a spread=20 x1",
		"joined":   "id=1 total=40 x1\nid=2 total=40 x1\nid=3 total=5 x1",
		"both":     "id=1 x1\nid=2 x1\nid=3 x1",
	} {
		if got := r.contents(table); got != want {
			t.Errorf("%s =\n%s\nwant\n%s", table, got, want)
		}
	}
}

// The read_files wrapper forwards the optional schema methods of the file
// source, which the engine uses to report schema changes.
func TestFileSourceForwardsSchemaMethods(t *testing.T) {
	land := memURL(t)
	put(t, land, "v/1.jsonl", `{"a":1}`)
	p := stream.NewPipeline("fwd")
	n, err := p.ReadFiles("f", land+"/v/", stream.JSON).Plan()
	if err != nil {
		t.Fatal(err)
	}
	src := n.(plan.Scan).Source
	type schemaSource interface {
		SchemaAt(context.Context, []byte) (*row.Schema, error)
		SchemaChanges(context.Context, []byte, []byte) ([]row.Change, error)
	}
	ss, ok := src.(schemaSource)
	if !ok {
		t.Fatalf("%T does not forward SchemaAt and SchemaChanges", src)
	}
	to, err := src.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := ss.SchemaAt(t.Context(), to)
	if err != nil || s == nil || s.Names()[0] != "a" {
		t.Fatalf("SchemaAt = %v, %v", s, err)
	}
	if _, err := ss.SchemaChanges(t.Context(), nil, to); err != nil {
		t.Fatal(err)
	}
}

// INSERT INTO ... BY NAME and AppendFlow match columns by name: a flow
// with the columns in another order, or with fewer columns, writes the
// right values. Without a declared schema a new column is appended; with
// one, an undeclared column is an error.
func TestFlowsMatchColumnsByName(t *testing.T) {
	land := memURL(t)
	put(t, land, "u/1.jsonl", `{"id":1,"name":"ann","extra":"x"}`)
	p := stream.NewPipeline("byname")
	p.SQLFile("flows.sql", strings.ReplaceAll(`
CREATE STREAMING TABLE src AS SELECT * FROM STREAM read_files('LAND/u/', format => 'json');
CREATE STREAMING TABLE t;
CREATE FLOW a AS INSERT INTO t BY NAME SELECT id, name FROM STREAM(src);
CREATE FLOW b AS INSERT INTO t BY NAME SELECT name, id + 10 AS id FROM STREAM(src);
CREATE FLOW c AS INSERT INTO t BY NAME SELECT id + 20 AS id FROM STREAM(src);
CREATE FLOW d AS INSERT INTO t BY NAME SELECT extra, id + 30 AS id FROM STREAM(src);
CREATE STREAMING TABLE typed (id BIGINT, name STRING);
CREATE FLOW e AS INSERT INTO typed BY NAME SELECT name, id FROM STREAM(src);
`, "LAND", land))
	src := p.ReadTable("src")
	p.AppendFlow("typed", src.Select("name", stream.Col("id").Add(100).As("id")))
	prog, err := p.Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(prog)
	r.epoch(t)
	want := strings.Join([]string{
		"id=1 name=ann x1",
		"id=11 name=ann x1",
		"id=21 x1",
		"id=31 name=NULL extra=x x1",
	}, "\n")
	if got := r.contents("t"); got != want {
		t.Fatalf("t =\n%s\nwant\n%s", got, want)
	}
	if got, want := r.contents("typed"), "id=1 name=ann x1\nid=101 name=ann x1"; got != want {
		t.Fatalf("typed =\n%s\nwant\n%s", got, want)
	}

	bad := stream.NewPipeline("byname")
	bad.SQLFile("bad.sql", strings.ReplaceAll(`
CREATE STREAMING TABLE src AS SELECT * FROM STREAM read_files('LAND/u/', format => 'json');
CREATE STREAMING TABLE typed (id BIGINT, name STRING);
CREATE FLOW e AS INSERT INTO typed BY NAME SELECT id, extra FROM STREAM(src);
`, "LAND", land))
	_, err = bad.Compile(t.Context())
	if err == nil || !strings.Contains(err.Error(), "column extra") || !strings.Contains(err.Error(), "input 1 is flow e") {
		t.Fatalf("an undeclared column must be an error naming the flow, got %v", err)
	}
	t.Log(err)
}

// A source with no data yet gives plan.ErrNoColumnsYet through the root
// package's error wrapper, so tools can wait instead of failing.
func TestNoColumnsYetPassesThrough(t *testing.T) {
	p := stream.NewPipeline("empty")
	raw := p.ReadFiles("files", memURL(t)+"/v/", stream.JSON)
	p.StreamingTable("t", raw.Select("user_id"))
	_, err := p.Compile(t.Context())
	if !errors.Is(err, plan.ErrNoColumnsYet) {
		t.Fatalf("got %v, want plan.ErrNoColumnsYet", err)
	}
	var be *plan.BindError
	if !errors.As(err, &be) || be.Column != "user_id" {
		t.Fatalf("BindError not reachable or no column: %v", err)
	}
}

// maxFilesPerEpoch and maxBytesPerEpoch split a backlog over epochs.
func TestEpochLimitsSplitBacklog(t *testing.T) {
	for _, opt := range []string{"maxFilesPerEpoch => 1", "maxBytesPerEpoch => 1"} {
		land := memURL(t)
		put(t, land, "v/1.jsonl", `{"a":1}`)
		put(t, land, "v/2.jsonl", `{"a":2}`)
		p := stream.NewPipeline("limits")
		p.SQLFile("p.sql", "CREATE STREAMING TABLE t AS SELECT * FROM STREAM read_files('"+land+"/v/', format => 'json', "+opt+");")
		prog, err := p.Compile(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		r := newRunner(prog)
		r.epoch(t)
		if got := r.contents("t"); got != "a=1 x1" {
			t.Fatalf("%s: epoch 1 = %q, want one file", opt, got)
		}
		r.epoch(t)
		if got := r.contents("t"); got != "a=1 x1\na=2 x1" {
			t.Fatalf("%s: epoch 2 = %q", opt, got)
		}
	}
}

// privOpener serves the made-up scheme priv:// from the backing bucket, so
// only a pipeline with this opener can read priv:// URLs.
func privOpener(calls *atomic.Int64, backing string) storage.Opener {
	return func(ctx context.Context, url string) (storage.Bucket, error) {
		calls.Add(1)
		rest, ok := strings.CutPrefix(url, "priv://")
		if !ok {
			return nil, fmt.Errorf("privOpener: %s", url)
		}
		return storage.Open(storage.WithOpener(ctx, nil), backing+"/"+rest)
	}
}

// A pipeline's Opener is used by its file sources and table feeds, in Go
// and in SQL, with no global state.
func TestPipelineOpener(t *testing.T) {
	backing := memURL(t)
	put(t, backing, "v/1.jsonl", `{"a":1}`)
	var calls atomic.Int64
	open := privOpener(&calls, backing)

	p := stream.NewPipeline("priv", stream.Opener(open))
	if p.Opener() == nil {
		t.Fatal("Opener() is nil")
	}
	p.StreamingTable("go_t", p.ReadFiles("go_files", "priv://v/", stream.JSON))
	p.SQLFile("p.sql", "CREATE STREAMING TABLE sql_t AS SELECT * FROM STREAM read_files('priv://v/', format => 'json');")
	prog, err := p.Compile(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r := newRunner(prog)
	r.epoch(t)
	for _, tb := range []string{"go_t", "sql_t"} {
		if got := r.contents(tb); got != "a=1 x1" {
			t.Errorf("%s = %q", tb, got)
		}
	}
	if calls.Load() == 0 {
		t.Fatal("the opener was not used")
	}

	plain := stream.NewPipeline("plain")
	plain.StreamingTable("t", plain.ReadFiles("f", "priv://v/", stream.JSON))
	if _, err := plain.Compile(t.Context()); err == nil {
		t.Fatal("a pipeline without the opener read priv://")
	}
	if stream.NewPipeline("x").Opener() != nil {
		t.Fatal("default Opener() must be nil")
	}
}

// The read_files wrapper forwards Kind, Path and Backlog to the file source.
func TestFileSourceForwardsDashboardMethods(t *testing.T) {
	land := memURL(t)
	put(t, land, "v/1.jsonl", `{"a":1}`)
	put(t, land, "v/2.jsonl", `{"a":2}`)
	n, err := stream.NewPipeline("d").ReadFiles("f", land+"/v/", stream.JSON).Plan()
	if err != nil {
		t.Fatal(err)
	}
	src := n.(plan.Scan).Source
	ds, ok := src.(interface {
		Kind() string
		Path() string
		Backlog(context.Context, []byte) (int, int64, time.Time, error)
	})
	if !ok {
		t.Fatalf("%T does not forward Kind, Path and Backlog", src)
	}
	if ds.Kind() != "files" || !strings.Contains(ds.Path(), land+"/v") {
		t.Fatalf("Kind %q, Path %q", ds.Kind(), ds.Path())
	}
	files, bytes, _, err := ds.Backlog(t.Context(), nil)
	if err != nil || files != 2 || bytes == 0 {
		t.Fatalf("Backlog = %d files, %d bytes, %v", files, bytes, err)
	}
}

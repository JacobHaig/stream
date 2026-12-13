// Package bench runs end-to-end benchmarks of a medallion pipeline through
// the real engine on the local file system.
//
// The pipeline reads page views as JSON files (bronze), filters and
// projects them with an expectation (silver), counts and sums them per page
// (gold), and joins them with a users table kept up to date by AUTO CDC from
// CSV change files (gold per country). It is defined twice, once with the Go
// DataFrame API and once in SQL, and both must give the same tables.
//
// `go test ./bench/...` runs the suite at a small size and checks the
// results. `go test -bench . ./bench/...` runs it at full size (1M rows),
// and `go run ./bench/cmd/report` prints the results as a Markdown table.
package bench

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/bench/gen"
	"github.com/uhstray-io/stream/internal/sql/ast"
)

// Size is the size of a benchmark run.
type Size struct {
	Name       string
	Rows       int // page views in the initial load
	Files      int // files in the initial load
	Users      int // distinct users (page views and CDC)
	UpdateRows int // rows per incremental update file
	Updates    int // incremental updates measured (cold and warm each)
	CDCUsers   int // users in the CDC state measurement
}

// Small is the size `go test` uses: fast, and big enough to check results.
var Small = Size{Name: "small", Rows: 20_000, Files: 10, Users: 2_000, UpdateRows: 1_000, Updates: 2, CDCUsers: 20_000}

// Full is the size of the plan's targets: 1M rows in 100 files, updates of
// 10k rows, and 1M users for the state measurement.
var Full = Size{Name: "full", Rows: 1_000_000, Files: 100, Users: 100_000, UpdateRows: 10_000, Updates: 5, CDCUsers: 1_000_000}

// Stage limits how much of the medallion a pipeline defines, for measuring
// what each layer costs.
type Stage int

// The stages, cumulative.
const (
	StageBronze Stage = 1 + iota // read_files JSON into a streaming table
	StageSilver                  // + filter, projection and expectation
	StageGold                    // + GROUP BY page, device
	StageJoin                    // + AUTO CDC users and the join GROUP BY country, tier
)

func (s Stage) String() string {
	return [...]string{"", "bronze", "+silver", "+gold agg", "+cdc join"}[s]
}

// Def is a variant of the pipeline definition.
type Def struct {
	Stage Stage
	// SilverWhere is the silver filter, in SQL. Editing it makes a
	// definition change (recompute by difference).
	SilverWhere string
}

// DefaultWhere is the silver filter of the base definition, and
// EditedWhere the edited one.
const (
	DefaultWhere = "device <> 'bot'"
	EditedWhere  = "device <> 'bot' AND latency_ms < 400"
)

// FullDef is the whole pipeline with the base definition.
var FullDef = Def{Stage: StageJoin, SilverWhere: DefaultWhere}

// The table names.
const (
	TBronze  = "page_views_raw"
	TSilver  = "page_views"
	TPerPage = "views_per_page"
	TUsers   = "users"
	TPerCtry = "views_per_country"
)

// Tables returns the tables a stage defines.
func (s Stage) Tables() []string {
	all := []string{TBronze, TSilver, TPerPage, TUsers, TPerCtry}
	return all[:[...]int{0, 1, 2, 3, 5}[s]]
}

// Lake is a set of local folders: landing files, table storage and
// checkpoints.
type Lake struct {
	Root     string
	Views    string // landing folder of page-view JSON files
	UserDir  string // landing folder of user CSV files
	ViewGen  gen.PageViews
	UserGen  gen.Users
	NextRow  int               // next page-view row to write
	Campaign map[int]bool      // first rows of files written with the campaign field
	Users    [][]gen.UserEvent // the user events written
}

// NewLake writes the initial landing files for size into root.
func NewLake(root string, size Size) (*Lake, error) {
	l := &Lake{
		Root: root, Views: filepath.Join(root, "landing", "page_views"), UserDir: filepath.Join(root, "landing", "users"),
		ViewGen: gen.DefaultPageViews(size.Users), UserGen: gen.DefaultUsers(size.Users), Campaign: map[int]bool{},
	}
	per := size.Rows / size.Files
	if err := l.ViewGen.WriteFiles(l.Views, 0, size.Files, per, false); err != nil {
		return nil, err
	}
	l.NextRow = size.Files * per
	var err error
	l.Users, err = l.UserGen.WriteFiles(l.UserDir)
	return l, err
}

// AddViews writes one file of n new page views; with campaign set its rows
// carry a new field.
func (l *Lake) AddViews(n int, campaign bool) error {
	publish, err := l.PrepareViews(n, campaign)
	if err != nil {
		return err
	}
	return publish()
}

// PrepareViews writes one file of n new page views to a staging folder and
// returns a function that moves it into the landing folder, so that the
// time of an update can be measured from the moment the file appears.
func (l *Lake) PrepareViews(n int, campaign bool) (publish func() error, err error) {
	staging := filepath.Join(l.Root, "landing", ".prepared")
	name := gen.ViewFileName(l.NextRow)
	if err := l.ViewGen.WriteFile(filepath.Join(staging, name), l.NextRow, l.NextRow+n, campaign); err != nil {
		return nil, err
	}
	if campaign {
		l.Campaign[l.NextRow] = true
	}
	l.NextRow += n
	return func() error { return os.Rename(filepath.Join(staging, name), filepath.Join(l.Views, name)) }, nil
}

// Target is where one pipeline run keeps its tables and checkpoints.
type Target struct {
	Storage, Checkpoints string
	// StateBudget, above 0, keeps the keyed state of the pipeline's
	// operators on local disk under State within that many bytes of
	// memory, instead of in Go maps (engine.StateBudget).
	StateBudget int64
	State       string
}

// NewTarget makes empty folders for a run named name.
func (l *Lake) NewTarget(name string) (Target, error) {
	t := Target{
		Storage:     filepath.Join(l.Root, "runs", name, "tables"),
		Checkpoints: filepath.Join(l.Root, "runs", name, "ckpt"),
		State:       filepath.Join(l.Root, "runs", name, "state"),
	}
	if err := os.RemoveAll(filepath.Join(l.Root, "runs", name)); err != nil {
		return t, err
	}
	for _, d := range []string{t.Storage, t.Checkpoints} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return t, err
		}
	}
	return t, nil
}

// Location is the storage location of a table.
func (t Target) Location(table string) string { return filepath.Join(t.Storage, table) }

// PipelineName is the name of the medallion pipeline in both front ends.
const PipelineName = "medallion"

// GoPipeline defines the medallion with the Go DataFrame API.
func (l *Lake) GoPipeline(t Target, d Def) *stream.Pipeline {
	p := stream.NewPipeline(PipelineName, stream.Storage(t.Storage))
	col := stream.Col

	// Bronze: raw page views, as they land; new fields become columns.
	raw := p.StreamingTable(TBronze, p.ReadFiles(TBronze+"_files", l.Views, stream.JSON))
	if d.Stage < StageSilver {
		return p
	}

	// Silver: real users only (expectation), no bots (filter), and the
	// columns gold needs, with the day taken from the timestamp.
	cleaned := raw.Where(d.SilverWhere).Select("user_id", "session", "page", "device", "latency_ms",
		stream.F("substr", col("ts"), 1, 10).As("day"))
	hasUser := stream.Expect("has_user", col("user_id").IsNotNull(), stream.Drop)
	views := p.StreamingTable(TSilver, cleaned, hasUser)
	if d.Stage < StageGold {
		return p
	}

	// Gold: views and latency per page and device.
	perPage := views.GroupBy("page", "device").Agg(stream.Count().As("views"), stream.Sum("latency_ms").As("latency_total"))
	p.MaterializedView(TPerPage, perPage)
	if d.Stage < StageJoin {
		return p
	}

	// Users, from change events: latest seq per id wins, deletes remove.
	users := p.AutoCDC(TUsers, p.ReadFiles("users_cdc_files", l.UserDir, stream.CSV),
		stream.Keys("id"), stream.SequenceBy("seq"),
		stream.DeleteWhen(col("op").Eq("delete")), stream.Except("op", "seq"))

	// Gold: views per country and tier of the (current) user.
	perCountry := views.Join(users, col("user_id").Eq(col("id"))).
		GroupBy("country", "tier").Agg(stream.Count().As("views"), stream.Sum("latency_ms").As("latency_total"))
	p.MaterializedView(TPerCtry, perCountry)
	return p
}

// SQLFiles returns the medallion as SQL files (name to text).
func (l *Lake) SQLFiles(d Def) map[string]string {
	// QuoteString escapes backslashes too, as in a Windows path.
	q := ast.QuoteString
	files := map[string]string{
		"1_bronze.sql": fmt.Sprintf(`CREATE OR REFRESH STREAMING TABLE %s AS
SELECT * FROM STREAM read_files(%s, format => 'json');
`, TBronze, q(l.Views)),
	}
	if d.Stage >= StageSilver {
		files["2_silver.sql"] = fmt.Sprintf(`CREATE OR REFRESH STREAMING TABLE %s (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
) AS
SELECT user_id, session, page, device, latency_ms, substr(ts, 1, 10) AS day
FROM STREAM(%s)
WHERE %s;
`, TSilver, TBronze, d.SilverWhere)
	}
	if d.Stage >= StageGold {
		files["3_gold.sql"] = fmt.Sprintf(`CREATE OR REFRESH MATERIALIZED VIEW %s AS
SELECT page, device, count(*) AS views, sum(latency_ms) AS latency_total
FROM %s GROUP BY page, device;
`, TPerPage, TSilver)
	}
	if d.Stage >= StageJoin {
		files["4_users.sql"] = fmt.Sprintf(`CREATE OR REFRESH STREAMING TABLE %s;

CREATE FLOW users_cdc AS AUTO CDC INTO %s
FROM STREAM read_files(%s, format => 'csv')
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 1;
`, TUsers, TUsers, q(l.UserDir))
		files["5_country.sql"] = fmt.Sprintf(`CREATE OR REFRESH MATERIALIZED VIEW %s AS
SELECT country, tier, count(*) AS views, sum(latency_ms) AS latency_total
FROM %s JOIN %s ON user_id = id
GROUP BY country, tier;
`, TPerCtry, TSilver, TUsers)
	}
	return files
}

// SQLPipeline defines the medallion from the SQL files of SQLFiles.
func (l *Lake) SQLPipeline(t Target, d Def) *stream.Pipeline {
	p := stream.NewPipeline(PipelineName, stream.Storage(t.Storage))
	files := l.SQLFiles(d)
	for _, name := range []string{"1_bronze.sql", "2_silver.sql", "3_gold.sql", "4_users.sql", "5_country.sql"} {
		if src, ok := files[name]; ok {
			p.SQLFile(name, src)
		}
	}
	return p
}

// CDCPipeline is a pipeline with only the AUTO CDC users table, for
// measuring CDC throughput and state per user.
func CDCPipeline(t Target, usersDir string) *stream.Pipeline {
	p := stream.NewPipeline("users_only", stream.Storage(t.Storage))
	p.AutoCDC(TUsers, p.ReadFiles("users_cdc_files", usersDir, stream.CSV),
		stream.Keys("id"), stream.SequenceBy("seq"),
		stream.DeleteWhen(stream.Col("op").Eq("delete")), stream.Except("op", "seq"))
	return p
}

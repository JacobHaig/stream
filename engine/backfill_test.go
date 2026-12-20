package engine

import (
	"bytes"
	"fmt"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// backfillLake is a landing area with a folder per day.
type backfillLake struct {
	test                   *testing.T
	landing, storage, ckpt string
	files                  int
}

func newBackfillLake(t *testing.T) *backfillLake {
	return &backfillLake{test: t, landing: memURL("landing"), storage: memURL("lake"), ckpt: memURL("ckpt")}
}

// folder returns the URL of one day's folder.
func (lake *backfillLake) folder(day string) string { return lake.landing + "/" + day + "/" }

// drop writes one JSON Lines file into a day's folder.
func (lake *backfillLake) drop(day string, lines ...string) {
	lake.test.Helper()
	bucket, err := storage.Open(lake.test.Context(), lake.folder(day))
	if err != nil {
		lake.test.Fatal(err)
	}
	lake.files++
	key := fmt.Sprintf("part-%03d.json", lake.files)
	if err := bucket.Put(lake.test.Context(), key, strings.NewReader(strings.Join(lines, "\n")+"\n")); err != nil {
		lake.test.Fatal(err)
	}
}

// shop reads one day's folder into a streaming table, and sums it by
// region in a materialized view.
func (lake *backfillLake) shop(day string, options ...dyn.PipelineOption) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("shop", append([]dyn.PipelineOption{dyn.Storage(lake.storage)}, options...)...)
	pipeline.SQLFile("shop.sql", fmt.Sprintf(`
CREATE STREAMING TABLE orders AS SELECT * FROM STREAM read_files('%s', format => 'json');
CREATE MATERIALIZED VIEW totals AS SELECT region, SUM(amount) AS total, COUNT(*) AS orders FROM orders GROUP BY region;`,
		lake.folder(day)))
	return pipeline
}

// backfill is shop for another day, as a backfill.
func (lake *backfillLake) backfill(day string) *dyn.Pipeline {
	return lake.shop(day, dyn.Backfill("backfill "+day, map[string]string{"orders_files": "orders_files__backfill_" + day}))
}

func (lake *backfillLake) ends() map[string][]byte {
	lake.test.Helper()
	checkpoint, err := ReadCheckpoint(lake.test.Context(), lake.ckpt, "shop")
	if err != nil {
		lake.test.Fatal(err)
	}
	return checkpoint.Ends
}

func (lake *backfillLake) rows(table string) map[string]int64 {
	lake.test.Helper()
	got, _ := readRows(lake.test, plan.TableLocation(lake.storage, table))
	return got
}

func allUnchanged(t *testing.T, engine *Engine) {
	t.Helper()
	for table, decision := range decisionsOf(t, engine, "shop") {
		if decision != DecisionUnchanged {
			t.Errorf("table %s: decision %s, want unchanged", table, decision)
		}
	}
}

// TestBackfillKeepsThePipelinesOffsets runs backfills of three days
// between updates of the pipeline's own day. Each backfill adds its day's
// rows to both tables as new data, nothing is recomputed on the way in or
// back, the pipeline's own source keeps its offsets, and a day read once
// is not read again.
func TestBackfillKeepsThePipelinesOffsets(t *testing.T) {
	lake := newBackfillLake(t)
	lake.drop("today", `{"id":1,"region":"eu","amount":10}`, `{"id":2,"region":"us","amount":5}`)
	engine := serving(t, lake.ckpt, []Pipeline{lake.shop("today")})
	mustUpdate(t, engine, "shop", RunOptions{})
	own := lake.ends()["orders_files"]
	if own == nil {
		t.Fatal("no offset for the pipeline's source after its first update")
	}

	days := []string{"2026-12-01", "2026-12-02", "2026-12-03"}
	for index, day := range days {
		lake.drop(day, fmt.Sprintf(`{"id":%d,"region":"eu","amount":%d}`, 10+index, 100*(index+1)))
	}
	for _, day := range days {
		mustReplace(t, engine, lake.backfill(day))
		mustUpdate(t, engine, "shop", RunOptions{})
		allUnchanged(t, engine)
		ends := lake.ends()
		if !bytes.Equal(ends["orders_files"], own) {
			t.Fatalf("backfill of %s moved the pipeline's offsets", day)
		}
		if ends["orders_files__backfill_"+day] == nil {
			t.Fatalf("backfill of %s kept no offsets of its own: %v", day, slicesOfKeys(ends))
		}
	}
	wantTotals := map[string]int64{"region=eu:string total=610:int orders=4:int": 1, "region=us:string total=5:int orders=1:int": 1}
	if got := lake.rows("totals"); !maps.Equal(got, wantTotals) {
		t.Fatalf("totals after the backfills = %v, want %v", got, wantTotals)
	}
	if got := len(lake.rows("orders")); got != 5 {
		t.Fatalf("orders has %d rows, want 5", got)
	}

	// The pipeline's own definition comes back unchanged, and goes on from
	// its own offsets: it reads only the file that is new in its folder.
	mustReplace(t, engine, lake.shop("today"))
	lake.drop("today", `{"id":3,"region":"us","amount":1}`)
	mustUpdate(t, engine, "shop", RunOptions{})
	allUnchanged(t, engine)
	wantTotals = map[string]int64{"region=eu:string total=610:int orders=4:int": 1, "region=us:string total=6:int orders=2:int": 1}
	if got := lake.rows("totals"); !maps.Equal(got, wantTotals) {
		t.Fatalf("totals after the pipeline's own update = %v, want %v", got, wantTotals)
	}
	ends := lake.ends()
	for _, day := range days {
		if ends["orders_files__backfill_"+day] == nil {
			t.Fatalf("the pipeline's own update dropped the offsets of the backfill of %s", day)
		}
	}

	// A day read once is not read again.
	mustReplace(t, engine, lake.backfill(days[0]))
	mustUpdate(t, engine, "shop", RunOptions{})
	if got := lake.rows("totals"); !maps.Equal(got, wantTotals) {
		t.Fatalf("totals after a second backfill of %s = %v, want %v", days[0], got, wantTotals)
	}
}

// TestBackfillRefusesAChangedTable: a backfill whose input would change a
// table's schema is refused before it runs, and leaves the pipeline as it
// was.
func TestBackfillRefusesAChangedTable(t *testing.T) {
	lake := newBackfillLake(t)
	lake.drop("today", `{"id":1,"region":"eu","amount":10}`)
	engine := serving(t, lake.ckpt, []Pipeline{lake.shop("today")})
	mustUpdate(t, engine, "shop", RunOptions{})
	lake.drop("2026-12-01", `{"id":2,"region":"eu","amount":3,"coupon":"x"}`)
	err := engine.Replace(t.Context(), "shop", lake.backfill("2026-12-01"))
	if err == nil || !strings.Contains(err.Error(), "a backfill must leave every table as the pipeline defines it") {
		t.Fatalf("Replace = %v, want the backfill refused", err)
	}
	mustUpdate(t, engine, "shop", RunOptions{})
	if got := len(lake.rows("orders")); got != 1 {
		t.Fatalf("orders has %d rows, want 1", got)
	}
}

// TestBackfillNeedsACommit: a backfill of a pipeline that never committed
// an update fails without reading anything.
func TestBackfillNeedsACommit(t *testing.T) {
	lake := newBackfillLake(t)
	lake.drop("2026-12-01", `{"id":2,"region":"eu","amount":3}`)
	engine := serving(t, lake.ckpt, []Pipeline{lake.backfill("2026-12-01")})
	_, err := engine.RunPipeline(t.Context(), "shop", RunOptions{})
	if err == nil || !strings.Contains(err.Error(), "has not committed an update yet") {
		t.Fatalf("update = %v, want the backfill refused", err)
	}
}

func slicesOfKeys(ends map[string][]byte) []string {
	var names []string
	for name := range maps.Keys(ends) {
		names = append(names, name)
	}
	return names
}

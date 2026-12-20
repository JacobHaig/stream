package engine

import (
	"strings"
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
)

// clickCounts is a streaming table of clicks with a watermark ten minutes
// behind, and an hourly count of them per page.
func clickCounts(testLake *lake) *dyn.Pipeline {
	pipeline := dyn.NewPipeline("clicks", dyn.Storage(testLake.storage))
	pipeline.StreamingTable("clicks", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON).
		SelectExpr("CAST(ts AS TIMESTAMP) AS ts", "page"),
		dyn.Watermark("ts", 10*time.Minute))
	pipeline.MaterializedView("per_hour", pipeline.ReadTable("clicks").
		GroupBy(dyn.F("date_trunc", dyn.Lit("hour"), dyn.Col("ts")).As("hour"), "page").Agg(dyn.Count().As("clicks")))
	return pipeline
}

// TestWatermarkAcrossRuns runs a watermarked pipeline twice: the second
// run starts from the saved watermark, so the click that is late against
// it is dropped and counted, and the hour the watermark passed is closed.
func TestWatermarkAcrossRuns(t *testing.T) {
	testLake := newLake(t)
	testLake.drop(`{"ts":"2026-12-01T10:30:00Z","page":"a"}`, `{"ts":"2026-12-01T12:30:00Z","page":"a"}`)
	testLake.mustRun(clickCounts(testLake))
	testLake.drop(`{"ts":"2026-12-01T10:40:00Z","page":"a"}`, `{"ts":"2026-12-01T12:25:00Z","page":"a"}`)
	testLake.mustRun(clickCounts(testLake))

	rows, _ := testLake.rows("clicks")
	if total := sumCounts(rows); total != 3 {
		t.Errorf("clicks holds %d rows, want 3: %v", total, rows)
	}
	committed := lastCommit(t, testLake.ckpt, "clicks")
	var late, expired int64
	for _, node := range committed.Nodes {
		late += node.LateRows
		expired += node.StateRowsExpired
	}
	if late != 1 {
		t.Errorf("the last epoch counted %d late rows, want 1", late)
	}
	if expired != 0 {
		t.Errorf("the last epoch closed %d groups, want 0: the 10:00 hour closed in the first run", expired)
	}
	perHour, _ := testLake.rows("per_hour")
	if len(perHour) != 2 {
		t.Errorf("per_hour = %v, want the 10:00 and 12:00 hours", perHour)
	}
}

// TestLateRowsToQuarantine routes the rows that come too late, and a row
// with no time, to the table's quarantine table under the rule
// "watermark", where a run with the default would drop them. They stay
// out of the table and of the tables downstream, and are counted as late.
func TestLateRowsToQuarantine(t *testing.T) {
	testLake := newLake(t)
	clicks := func() *dyn.Pipeline {
		pipeline := dyn.NewPipeline("clicks", dyn.Storage(testLake.storage))
		pipeline.StreamingTable("clicks", pipeline.ReadFiles("raw", testLake.landing, dyn.JSON).
			SelectExpr("CAST(ts AS TIMESTAMP) AS ts", "page"),
			dyn.Watermark("ts", 10*time.Minute), dyn.Property(plan.LateRowsProperty, "quarantine"),
			dyn.Expect("has_page", "page IS NOT NULL", dyn.Fail))
		pipeline.MaterializedView("per_page", pipeline.ReadTable("clicks").GroupBy("page").Agg(dyn.Count().As("clicks")))
		return pipeline
	}
	testLake.drop(`{"ts":"2026-12-01T12:30:00Z","page":"a"}`)
	testLake.mustRun(clicks())
	// The late row has no page either: it goes to the quarantine table
	// before the expectation that would fail the epoch sees it.
	testLake.drop(`{"ts":"2026-12-01T10:40:00Z"}`, `{"ts":null,"page":"b"}`, `{"ts":"2026-12-01T12:25:00Z","page":"c"}`)
	testLake.mustRun(clicks())

	rows, _ := testLake.rows("clicks")
	if total := sumCounts(rows); total != 2 {
		t.Errorf("clicks holds %d rows, want 2: %v", total, rows)
	}
	held := quarantineRows(t, testLake, "clicks")
	if total := sumCounts(held); total != 2 {
		t.Fatalf("the quarantine table holds %v, want the two late rows", held)
	}
	for text := range held {
		if !strings.Contains(text, "watermark") {
			t.Errorf("quarantined row %q does not name the watermark", text)
		}
	}
	committed := lastCommit(t, testLake.ckpt, "clicks")
	var late int64
	for _, node := range committed.Nodes {
		late += node.LateRows
	}
	if late != 2 {
		t.Errorf("the last epoch counted %d late rows, want 2", late)
	}
	perPage, _ := testLake.rows("per_page")
	if len(perPage) != 2 {
		t.Errorf("per_page = %v, want pages a and c", perPage)
	}
}

func sumCounts(rows map[string]int64) int64 {
	var total int64
	for _, count := range rows {
		total += count
	}
	return total
}

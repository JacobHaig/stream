package engine

import (
	"testing"
	"time"

	dyn "github.com/uhstray-io/stream"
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

func sumCounts(rows map[string]int64) int64 {
	var total int64
	for _, count := range rows {
		total += count
	}
	return total
}

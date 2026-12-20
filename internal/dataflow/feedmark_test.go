package dataflow

import (
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The source node of a feed with a watermark drops the late changes with
// their origins, counts the late rows with a positive weight, and moves
// the watermark only up.
func TestFeedMarkDropsLateChanges(t *testing.T) {
	schema := row.MustSchema(row.Column{Name: "ts", Kind: row.KindTimestamp, Nullable: true}, row.Column{Name: "n", Kind: row.KindInt, Nullable: true})
	minute := func(minutes int) int64 { return time.Date(2026, 12, 1, 10, minutes, 0, 0, time.UTC).UnixMicro() }
	click := func(minutes int, count int64) row.Row {
		return row.Make(row.TimestampMicros(minute(minutes)), row.Int(count))
	}
	mark := &Watermark{}
	node := NewRowSource("clicks", schema, nil, nil, nil).WithWatermark("ts", 0, mark)
	node.tracks = true
	file := &SourceFile{}
	batch := RowBatch{Schema: schema,
		Rows: zset.Batch[row.Row]{{Row: click(5, 1), Weight: 1}, {Row: click(30, 2), Weight: 1},
			{Row: click(4, 3), Weight: -1}, {Row: row.Make(row.Null(), row.Int(4)), Weight: 2}},
		Origins:    []Origin{{File: file, Offset: 1}, {File: file, Offset: 2}, {File: file, Offset: 3}, {File: file, Offset: 4}},
		Watermarks: &FeedWatermarks{Judged: map[string]int64{"ts": minute(10)}, Next: map[string]int64{"ts": minute(20)}}}
	out, err := node.Step(t.Context(), []any{batch})
	if err != nil {
		t.Fatal(err)
	}
	kept := out.(RowBatch)
	if len(kept.Rows) != 1 || kept.Rows[0].Row != click(30, 2) || len(kept.Origins) != 1 || kept.Origins[0].Offset != 2 {
		t.Errorf("kept %v with origins %v, want the click at 10:30 and its origin", kept.Rows, kept.Origins)
	}
	if kept.Watermarks != nil {
		t.Error("the watermarks go on past the source")
	}
	if node.LateRows() != 3 {
		t.Errorf("%d late rows, want 3: the insert at 10:05 and the two without a time", node.LateRows())
	}
	if micros, known := mark.Load(); !known || micros != minute(20) {
		t.Errorf("the watermark is %d %v, want 10:20", micros, known)
	}
	lower := RowBatch{Schema: schema, Watermarks: &FeedWatermarks{Next: map[string]int64{"ts": minute(15)}}}
	if _, err := node.Step(t.Context(), []any{lower}); err != nil {
		t.Fatal(err)
	}
	if micros, _ := mark.Load(); micros != minute(20) {
		t.Errorf("the watermark went down to %d", micros)
	}
	if node.LateRows() != 0 {
		t.Errorf("the late count of the last step is %d, want 0", node.LateRows())
	}
}

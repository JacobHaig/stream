package table_test

import (
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// watermarkAt returns a watermark on ts at minutes past ten.
func watermarkAt(minutes int) *table.Watermark {
	return &table.Watermark{Column: "ts", Micros: time.Date(2026, 12, 1, 10, minutes, 0, 0, time.UTC).UnixMicro()}
}

// A writer records the watermark it was given in each commit until it is
// given another or none; maintenance commits record none, and the table's
// watermark is that of the newest commit a writer made.
func TestCommitsRecordAWatermark(t *testing.T) {
	ctx, location := t.Context(), "mem://watermark-commits/clicks"
	schema := row.MustSchema(col("ts", row.KindTimestamp))
	writer := mustOpen(t, location, writerA)
	clickAt := func(minutes int) zset.Batch[row.Row] {
		return zset.Insert(row.Make(row.Timestamp(time.Date(2026, 12, 1, 10, minutes, 0, 0, time.UTC))))
	}
	commitRows(t, writer, 1, schema, clickAt(5)) // before the table has a watermark
	writer.SetWatermark(watermarkAt(10))
	commitRows(t, writer, 2, schema, clickAt(20))
	commitRows(t, writer, 3, schema, clickAt(21)) // the same watermark again
	if _, err := table.Checkpoint(ctx, location); err != nil {
		t.Fatal(err)
	}
	mark, commit, found, err := table.LatestWatermark(ctx, location)
	if err != nil || !found || mark != *watermarkAt(10) || commit.Version != 3 {
		t.Errorf("LatestWatermark past a checkpoint = %+v at version %d, %v, %v; want ts at 10:10 from version 3", mark, commit.Version, found, err)
	}
	writer.SetWatermark(nil) // the writer dropped its declaration
	commitRows(t, writer, 4, schema, clickAt(1))
	commits, err := table.Log(ctx, location)
	if err != nil {
		t.Fatal(err)
	}
	var recorded []string
	for _, commit := range commits {
		text := "-"
		if commit.Watermark != nil {
			text = commit.Watermark.Time().Format("15:04")
		}
		recorded = append(recorded, text)
	}
	if got := len(recorded); got != 5 || recorded[0] != "-" || recorded[1] != "10:10" || recorded[2] != "10:10" || recorded[3] != "-" || recorded[4] != "-" {
		t.Errorf("the commits record %v, want - 10:10 10:10 - -", recorded)
	}
	if _, _, found := table.WatermarkOf(commits); found {
		t.Error("a table whose newest write records no watermark has one")
	}
	if _, _, found := table.WatermarkOf(commits[:4]); !found {
		t.Error("the watermark of version 3 is lost behind a checkpoint")
	}
}

// The change feed carries the largest watermark it has read, as of the
// version it reads to: a reader that is behind gets the watermark of the
// version it reached, not the writer's latest, and a version without one
// leaves it where it was.
func TestFeedCarriesTheWatermarkOfItsVersion(t *testing.T) {
	ctx, location := t.Context(), "mem://watermark-feed/clicks"
	schema := row.MustSchema(col("ts", row.KindTimestamp))
	writer := mustOpen(t, location, writerA)
	for epoch, minutes := range []int{10, 20, 15, 30} {
		writer.SetWatermark(watermarkAt(minutes))
		if minutes == 15 {
			writer.SetWatermark(nil)
		}
		commitRows(t, writer, uint64(epoch+1), schema, zset.Insert(row.Make(row.Timestamp(time.Date(2026, 12, 1, 11, epoch, 0, 0, time.UTC)))))
	}
	feed := table.Rows("clicks", location, table.MaxCommitsPerEpoch(1))
	var from []byte
	var nexts []string
	for range 4 {
		to, err := feed.Latest(ctx, from)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := feed.Read(ctx, from, to)
		if err != nil {
			t.Fatal(err)
		}
		judged, next := batch.Watermarks.Judged["ts"], batch.Watermarks.Next["ts"]
		if from != nil && judged == 0 {
			t.Errorf("the batch after %s judges nothing", from)
		}
		nexts = append(nexts, time.UnixMicro(next).UTC().Format("15:04"))
		from = to
	}
	if got := nexts; got[0] != "10:10" || got[1] != "10:20" || got[2] != "10:20" || got[3] != "10:30" {
		t.Errorf("the watermarks after each version are %v, want 10:10 10:20 10:20 10:30", got)
	}
	if _, declared := feed.DeclaredWatermark(); declared {
		t.Error("a feed without the option declares a watermark")
	}
	marked := table.Rows("clicks", location, table.DeclaredWatermark("ingest", "clicks", "ts"))
	if declared, found := marked.DeclaredWatermark(); !found || declared.Pipeline != "ingest" || declared.Column != "ts" {
		t.Errorf("DeclaredWatermark = %+v, %v", declared, found)
	}
}

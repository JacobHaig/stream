package table_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// benchRows returns n rows of about ten fields, like a page view.
func benchRows(n int) (*row.Schema, zset.Batch[row.Row]) {
	s := row.MustSchema(col("id", row.KindInt), col("user_id", row.KindInt), col("page", row.KindString),
		col("referrer", row.KindString), col("country", row.KindString), col("device", row.KindString),
		col("duration", row.KindFloat), col("ts", row.KindTimestamp), col("day", row.KindDate), col("bot", row.KindBool))
	ts := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	b := make(zset.Batch[row.Row], n)
	for i := range n {
		b[i] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(i)), row.Int(int64(i%100000)),
			row.String(fmt.Sprintf("/products/item-%d", i%5000)), row.String("https://example.com/search?q=shoes"),
			row.String("DE"), row.String("mobile"), row.Float(float64(i%600)/7), row.Timestamp(ts.Add(time.Duration(i)*time.Second)),
			row.Date(20000+int64(i%30)), row.Bool(i%17 == 0)), Weight: 1}
	}
	return s, b
}

func BenchmarkRowSnapshot(b *testing.B) {
	const n = 200_000
	loc := b.TempDir()
	s, rows := benchRows(n)
	w, err := table.OpenWriter(b.Context(), loc, writerA)
	if err != nil {
		b.Fatal(err)
	}
	if _, _, err := w.CommitRows(b.Context(), 1, s, rows.Rows()); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, got, err := table.RowSnapshot(b.Context(), loc); err != nil || len(got) != n {
			b.Fatal(len(got), err)
		}
	}
	b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkCommitRows(b *testing.B) {
	const n = 200_000
	s, rows := benchRows(n)
	loc := b.TempDir()
	w, err := table.OpenWriter(b.Context(), loc, writerA)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	epoch := uint64(0)
	for b.Loop() {
		epoch++
		if _, _, err := w.CommitRows(b.Context(), epoch, s, rows.Rows()); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(n*b.N)/b.Elapsed().Seconds(), "rows/s")
}

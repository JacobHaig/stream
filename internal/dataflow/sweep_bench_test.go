package dataflow

import (
	"strconv"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Advance the watermark over tombstones. An empty epoch isolates the
// sweep from ingestion. Include compaction when the full queue drains.
func BenchmarkBoundedSweep(b *testing.B) {
	for _, test := range watermarkedCases()[:2] {
		b.Run(test.name, func(b *testing.B) {
			for _, size := range []int{10000, 100000, 1000000, 0} {
				name, count, expired := strconv.Itoa(size), size, size
				if size == 0 {
					name, count, expired = "Update1pct", 1000000, 10000
				}
				b.Run(name, func(b *testing.B) {
					events := make(zset.Batch[row.Row], count)
					for index := range events {
						events[index] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(index)), row.Int(int64(index+1)), row.Int(0), row.Int(1)), Weight: 1}
					}
					b.ReportAllocs()
					for b.Loop() {
						b.StopTimer()
						floor := int64(0)
						stage := test.build(func() (int64, bool) { return floor, true })
						if _, err := stage.step(events); err != nil {
							b.Fatal(err)
						}
						floor = int64(expired + 1)
						b.StartTimer()
						if _, err := stage.step(nil); err != nil {
							b.Fatal(err)
						}
						if got := stage.(expiringStage).stateExpired(); got != int64(expired) {
							b.Fatalf("expired %d, want %d", got, expired)
						}
					}
				})
			}
		})
	}
}

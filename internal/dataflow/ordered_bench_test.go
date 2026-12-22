package dataflow

import (
	"strconv"
	"testing"

	"github.com/uhstray-io/stream/internal/processtime"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// BenchmarkOrderedEdit alternates one insertion and one deletion in a
// retractable partition. Use an even iteration count for paired edits.
func BenchmarkOrderedEdit(b *testing.B) {
	key := func(row.Row) row.Row { return row.Row{} }
	value := func(record row.Row) row.Value { return record.Get(0) }
	missing := func(row.Row) row.Value { return row.Null() }
	for _, size := range []int{10_000, 1_000_000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			rows := make(zset.Batch[row.Row], size)
			for index := range rows {
				rows[index] = zset.Change[row.Row]{Row: row.Make(row.Int(int64(2 * index))), Weight: 1}
			}
			for _, stage := range []string{"LagLead", "TopN"} {
				b.Run(stage, func(b *testing.B) {
					var node Node
					if stage == "LagLead" {
						node = NewOffset(0, key, cmpRows, 1, []Offset{{-1, value, missing}, {1, value, missing}})
					} else {
						node = NewTopN(0, key, cmpRows, 5, 1)
					}
					if _, err := node.Step(b.Context(), []any{rows}); err != nil {
						b.Fatal(err)
					}
					for index, position := range []string{"Front", "Middle", "End"} {
						b.Run(position, func(b *testing.B) {
							change := zset.Batch[row.Row]{{Row: row.Make(row.Int(int64(index*size - 1))), Weight: 1}}
							expected := []int{3, 5, 3}[index]
							if stage == "TopN" {
								expected = []int{10, 0, 0}[index]
							}
							inputs := []any{change}
							ctx := b.Context()
							b.ReportAllocs()
							start := processtime.CPU()
							for b.Loop() {
								result, err := node.Step(ctx, inputs)
								if err != nil || len(result.(zset.Batch[row.Row])) != expected {
									b.Fatalf("expected %d changes, got %v, %v", expected, result, err)
								}
								change[0].Weight *= -1
							}
							b.ReportMetric(float64(processtime.CPU()-start)/float64(b.N), "cpu-ns/op")
							if change[0].Weight < 0 {
								if _, err := node.Step(ctx, inputs); err != nil {
									b.Fatal(err)
								}
							}
						})
					}
				})
			}
		})
	}
}

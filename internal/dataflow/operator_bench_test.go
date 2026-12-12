package dataflow

import (
	"context"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The operator benchmarks report ns a row, so a run is comparable with the
// allocation ceilings next to them in alloc_test.go. They take the shared
// benchmark lock, because unlike an allocation count a time needs a quiet
// machine.

// benchmarkRowsPerSecond reports the time an input row costs.
func benchmarkRowsPerSecond(b *testing.B, rows int, step func()) {
	b.Helper()
	b.ReportAllocs()
	for b.Loop() {
		step()
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

// BenchmarkSCD2LateEvents applies a batch of late events to keys that
// already hold a long history, which is the shape whose cost used to grow
// with the history.
func BenchmarkSCD2LateEvents(b *testing.B) {
	const (
		keys    = 200
		history = 400
		late    = 2_000
	)
	built := make(zset.Batch[row.Row], 0, keys*history)
	for key := range keys {
		for version := range history {
			built = append(built, zset.Change[row.Row]{
				Row:    row.Make(row.Int(int64(key)), row.Int(int64(version+1)*10), row.Int(int64(version%5))),
				Weight: 1,
			})
		}
	}
	lateBatch := make(zset.Batch[row.Row], late)
	for index := range lateBatch {
		lateBatch[index] = zset.Change[row.Row]{
			Row:    row.Make(row.Int(int64(index%keys)), row.Int(int64(index%history)*10+5), row.Int(2)),
			Weight: 1,
		}
	}
	benchmarkRowsPerSecond(b, late, func() {
		b.StopTimer()
		graph, source, _, _ := cdcGraph()
		if _, err := graph.Exec(context.Background(), map[NodeID]any{source: built}); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if _, err := graph.Exec(context.Background(), map[NodeID]any{source: lateBatch}); err != nil {
			b.Fatal(err)
		}
	})
}

// benchmarkJoin runs one epoch of rows rows over a graph the builder makes.
func benchmarkJoin(b *testing.B, rows int, build func() (*Graph, NodeID, NodeID)) {
	left := shapedRows(6, rows/2, max(rows/100, 1), 4, 8)
	right := shapedRows(7, rows/2, max(rows/100, 1), 4, 8)
	benchmarkRowsPerSecond(b, rows, func() {
		b.StopTimer()
		graph, leftID, rightID := build()
		b.StartTimer()
		if _, err := graph.Exec(context.Background(), map[NodeID]any{leftID: left, rightID: right}); err != nil {
			b.Fatal(err)
		}
	})
}

func BenchmarkLeftJoin(b *testing.B) {
	benchmarkJoin(b, 40_000, func() (*Graph, NodeID, NodeID) {
		graph := NewGraph("lj", 1)
		leftID := graph.Add(NewSource[row.Row]("l", nil, nil))
		rightID := graph.Add(NewSource[row.Row]("r", nil, nil))
		graph.Add(NewJoin(LeftJoin, leftID, rightID, firstCol, firstCol,
			func(left, right row.Row) row.Row { return left },
			func(left row.Row) row.Row { return left }, nil))
		return graph, leftID, rightID
	})
}

func BenchmarkSemiJoin(b *testing.B) {
	benchmarkJoin(b, 40_000, func() (*Graph, NodeID, NodeID) {
		graph := NewGraph("sj", 1)
		leftID := graph.Add(NewSource[row.Row]("l", nil, nil))
		rightID := graph.Add(NewSource[row.Row]("r", nil, nil))
		graph.Add(NewSemiJoin(false, leftID, rightID, firstCol, firstCol))
		return graph, leftID, rightID
	})
}

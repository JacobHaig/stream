package plan

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/source/files"
)

// Keep one row near the end of each file, once the reader is filling
// full-size blocks. An identity key can pin a block just like the row.
func TestSparseJSONState(t *testing.T) {
	const epochs = 160
	dir := t.TempDir()
	prefix := strings.Repeat("{\"id\":0,\"name\":\"discard this record\"}\n", 999)
	for index := range epochs {
		name := filepath.Join(dir, fmt.Sprintf("%04d.json", index))
		if err := os.WriteFile(name, []byte(prefix+fmt.Sprintf("{\"id\":%d,\"name\":\"keep\"}\n", index+1)), 0600); err != nil {
			t.Fatal(err)
		}
	}
	src := files.Rows("events", dir, files.JSON, files.MaxFilesPerEpoch(1), files.WithSchema(schema("id int, name string")))
	selected := Filter{Input: Scan{Source: src}, Cond: Gt(C("id"), V(0))}
	t.Run("distinct", func(t *testing.T) {
		checkSparseState(t, pipe(mv("unique_rows", Distinct{Input: selected})), epochs, 512<<10)
	})
	t.Run("downstream", func(t *testing.T) {
		// Fan out through a table that passes rows through. If even one
		// consumer pins each block the graph will hold over 2 MiB.
		feed := Scan{Table: "passing"}
		order := []SortKey{{Expr: C("name")}}
		partition := []Expr{C("id")}
		change := &CDC{Keys: []string{"id"}, Sequence: C("id")}
		checkSparseState(t, pipe(
			&Table{Name: "passing", Kind: StreamingTable, Query: selected},
			&Table{Name: "current", Kind: AutoCDC, Query: feed, CDC: change},
			&Table{Name: "history", Kind: AutoCDCHistory, Query: feed, CDC: change},
			&Table{Name: "rejected", Kind: StreamingTable, Query: feed, Expectations: []Expectation{{Name: "zero", Cond: Eq(C("id"), V(0)), Policy: Quarantine}}},
			mv("unique_rows", Distinct{Input: feed}),
			mv("pairs", Join{Left: Scan{Table: "passing", Alias: "a"}, Right: Scan{Table: "passing", Alias: "b"}, Kind: InnerJoin, On: Eq(C("a.id"), C("b.id"))}),
			mv("minimum", Aggregate{Input: feed, Keys: []Item{{Expr: C("id")}}, Aggs: []Agg{{Name: "first_name", Func: AggMin, Args: []Expr{C("name")}}}}),
			mv("first_row", RowNumber{Input: feed, Partition: partition, Order: order, Name: "rank", Limit: 1}),
			mv("first_two", RowNumber{Input: feed, Partition: partition, Order: order, Name: "rank", Limit: 2}),
			mv("neighbours", OffsetWindow{Input: feed, Partition: partition, Order: order, Columns: []OffsetColumn{
				{Name: "prev", Offset: 1, Value: C("name"), Default: V(nil)},
				{Name: "next", Lead: true, Offset: 1, Value: C("name"), Default: V(nil)},
			}}),
		), epochs, 1536<<10)
	})
}

func checkSparseState(t *testing.T, pipeline *Pipeline, epochs, ceiling int64) {
	graph := compileT(t, pipeline).NewGraph()
	var rejected []dataflow.Quarantined
	source := graph.Sources()[0]
	held := func() int64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return int64(stats.HeapAlloc)
	}
	var from []byte
	before := held()
	for index := range epochs {
		upto, err := source.Latest(t.Context(), from)
		if err != nil {
			t.Fatal(err)
		}
		input, err := source.Read(t.Context(), from, upto)
		if err != nil {
			t.Fatal(err)
		}
		result, err := graph.Exec(t.Context(), map[dataflow.NodeID]any{source.ID(): input})
		if err != nil {
			t.Fatal(err)
		}
		if result.Rows(source.ID()) != 1000 || result.Rows(graph.Table("unique_rows").ID()) != 1 {
			t.Fatalf("epoch %d: expected one of 1000 rows", index)
		}
		for _, node := range graph.Nodes() {
			graph.Snapshotted(node.ID())
		}
		if table := graph.Table("rejected"); table != nil {
			heldBack := table.Quarantined()
			if len(heldBack) != 1 {
				t.Fatalf("epoch %d: expected one quarantine", index)
			}
			rejected = append(rejected, heldBack...)
		}
		from = upto
	}
	grown := held() - before
	runtime.KeepAlive(graph)
	runtime.KeepAlive(rejected)
	t.Logf("%d surviving rows hold %d KiB", epochs, grown>>10)
	if grown > ceiling {
		t.Errorf("sparse state holds %d KiB, want at most %d KiB", grown>>10, ceiling>>10)
	}
}

package dataflow

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/zset"
)

func sourceNode(name string) *SourceNode[int] {
	return NewSource[int](name, nil, nil)
}

func TestExecRunsInTopologicalOrder(t *testing.T) {
	for _, par := range []int{1, 4} {
		g := NewGraph("g", par)
		src := g.Add(sourceNode("s"))
		double := g.Add(NewMap(src, func(i int) int { return 2 * i }))
		even := g.Add(NewFilter(src, func(i int) bool { return i%2 == 0 }))
		u := g.Add(NewUnion[int](double, even))
		tbl := g.Add(NewMaterializedView[int](TableConfig{Name: "t"}, u, nil))
		res, err := g.Exec(context.Background(), map[NodeID]any{src: zset.Insert(1, 2, 3)})
		if err != nil {
			t.Fatal(err)
		}
		want := zset.Batch[int]{{Row: 2, Weight: 2}, {Row: 6, Weight: 1}, {Row: 4, Weight: 1}}
		if got := res.Output(tbl); !zset.Equal(got.(zset.Batch[int]), want) {
			t.Fatalf("par %d: table = %v, want %v", par, got, want)
		}
		if res.Rows(src) != 3 {
			t.Fatalf("Rows(src) = %d", res.Rows(src))
		}
		if len(g.Sources()) != 1 || len(g.Tables()) != 1 || g.Table("t") == nil {
			t.Fatal("Sources/Tables")
		}
	}
}

func TestExecTurnsPanicsAndErrorsIntoErrors(t *testing.T) {
	for _, par := range []int{1, 4} {
		g := NewGraph("g", par)
		src := g.Add(sourceNode("s"))
		g.Add(NewMap(src, func(i int) int { panic("boom") }))
		_, err := g.Exec(context.Background(), map[NodeID]any{src: zset.Insert(1)})
		if err == nil || !strings.Contains(err.Error(), "panic: boom") {
			t.Fatalf("par %d: err = %v", par, err)
		}

		g = NewGraph("g", par)
		src = g.Add(sourceNode("s"))
		g.Add(NewMap(src, func(i int) int { return i }))
		_, err = g.Exec(context.Background(), map[NodeID]any{src: zset.Insert("wrong type")})
		if err == nil || !strings.Contains(err.Error(), "want zset.Batch[int]") {
			t.Fatalf("par %d: err = %v", par, err)
		}
	}
}

func TestAddRejectsUnknownInputs(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("Add accepted a node whose input is not in the graph")
		}
	}()
	g := NewGraph("g", 1)
	g.Add(NewMap(3, func(i int) int { return i }))
}

func TestTableChangesAndKinds(t *testing.T) {
	g := NewGraph("g", 1)
	src := g.Add(sourceNode("s"))
	id := g.Add(NewStreamingTable[int](TableConfig{Name: "t", Location: "mem://x/t"}, src, nil))
	tbl := g.Node(id).(Table)
	if tbl.TableKind() != StreamingTable || tbl.Location() != "mem://x/t" || tbl.Kind() != KindTable {
		t.Fatal("table metadata")
	}
	var sum int64
	for row, w := range tbl.Changes(zset.Batch[int]{{Row: 5, Weight: 2}}) {
		sum += int64(row.(int)) * w
	}
	if sum != 10 {
		t.Fatalf("Changes sum = %d", sum)
	}
	for range tbl.Changes(nil) {
		t.Fatal("nil delta yielded a row")
	}
	_, err := g.Exec(context.Background(), map[NodeID]any{src: zset.Delete(1)})
	if !errors.Is(err, ErrNotAppendOnly) {
		t.Fatalf("err = %v, want ErrNotAppendOnly", err)
	}
}

func TestRestoreRejectsMismatch(t *testing.T) {
	build := func(name string) *Graph {
		g := NewGraph(name, 1)
		src := g.Add(sourceNode("s"))
		g.Add(NewDistinct(src, func(i int) int { return i }))
		return g
	}
	var buf bytes.Buffer
	if err := build("a").Snapshot(&buf); err != nil {
		t.Fatal(err)
	}
	if err := build("b").Restore(bytes.NewReader(buf.Bytes())); !errors.Is(err, ErrSnapshotMismatch) {
		t.Fatalf("err = %v, want ErrSnapshotMismatch", err)
	}
	if err := build("a").Restore(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
}

func TestBagRemovalAndGrowth(t *testing.T) {
	var b bag[int]
	n := 2 * (smallBag + 2)
	for i := range n {
		b.add(i, 1)
	}
	if b.pos == nil {
		t.Fatal("large bag has no index")
	}
	for i := 0; i < n; i += 2 {
		b.add(i, -1)
	}
	if len(b.rows) != n/2 || b.total != int64(n/2) {
		t.Fatalf("len %d total %d", len(b.rows), b.total)
	}
	for i := range n {
		want := int64(i % 2)
		if got := b.weight(i); got != want {
			t.Fatalf("weight(%d) = %d, want %d", i, got, want)
		}
	}
}

func TestSourceOrigin(t *testing.T) {
	type marker struct{ loc string }
	g := NewGraph("g", 1)
	g.Add(sourceNode("s").WithOrigin(marker{"mem://a/t"}))
	if got := g.Sources()[0].Origin(); got != (marker{"mem://a/t"}) {
		t.Fatalf("Origin = %v", got)
	}
}

type plainSink struct{ commits int }

func (s *plainSink) Name() string { return "plain" }
func (s *plainSink) Commit(context.Context, uint64, zset.Batch[int]) error {
	s.commits++
	return nil
}

type resetSink struct {
	plainSink
	resets int
}

func (s *resetSink) Reset(context.Context) error {
	s.resets++
	return nil
}

func TestEraseSinkForwardsResetOnlyWhenSupported(t *testing.T) {
	ctx := context.Background()
	plain := EraseSink[int](&plainSink{})
	if _, ok := plain.(Resetter); ok {
		t.Fatal("a sink without Reset is a Resetter")
	}
	rs := &resetSink{}
	erased := EraseSink[int](rs)
	r, ok := erased.(Resetter)
	if !ok {
		t.Fatal("a sink with Reset is not a Resetter")
	}
	if err := erased.Commit(ctx, 1, zset.Insert(1)); err != nil {
		t.Fatal(err)
	}
	if err := r.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	if rs.commits != 1 || rs.resets != 1 || erased.Name() != "plain" {
		t.Fatalf("commits %d resets %d name %q", rs.commits, rs.resets, erased.Name())
	}
}

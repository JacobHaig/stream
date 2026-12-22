package dataflow

import (
	"bytes"
	"context"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// TestSCD1LargeBatches runs AUTO CDC (SCD type 1) over batches large
// enough for its shards to work at the same time, with late, repeated and
// delete events, and checks that:
//
//   - the output of every batch is the same, in the same order, with one
//     core and with all of them;
//   - the integrated output equals a reference: the latest event of each
//     key that is not a delete;
//   - a full snapshot, and a full snapshot of the middle batch followed by
//     the delta of the last, restore the live state, through the reader
//     that fills the shards at the same time.
func TestSCD1LargeBatches(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("needs two cores to compare one core with several")
	}
	ctx := context.Background()
	var mid []byte // the full state after the middle batch
	run := func(procs int) ([]zset.Batch[row.Row], *Graph, NodeID) {
		defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(procs))
		rng := rand.New(rand.NewPCG(3, 4))
		g, c, s1, _ := cdcGraph()
		var seq int64
		var outs []zset.Batch[row.Row]
		for _, n := range []int{3 * minParallelSCD1, 100, 2 * minParallelSCD1} {
			res, err := g.Exec(ctx, map[NodeID]any{c: cdcEvents(rng, n, 20_000, &seq)})
			if err != nil {
				t.Fatal(err)
			}
			out, _ := res.Output(s1).(zset.Batch[row.Row])
			outs = append(outs, slices.Clone(out))
			if n == 100 {
				var buf bytes.Buffer
				if err := g.SnapshotNode(s1, &buf, false); err != nil {
					t.Fatal(err)
				}
				mid = buf.Bytes()
				g.Snapshotted(s1) // the delta below covers the last batch only
			}
		}
		return outs, g, s1
	}
	one, _, _ := run(1)
	all, g, s1 := run(runtime.GOMAXPROCS(0))
	for i := range one {
		if !slices.Equal(one[i], all[i]) {
			t.Fatalf("batch %d: the output differs between one core (%d changes) and several (%d)", i, len(one[i]), len(all[i]))
		}
	}

	// The reference: the latest event per key (the first to arrive among
	// equal sequences), unless it is a delete (third column 0).
	rng := rand.New(rand.NewPCG(3, 4))
	var seq int64
	type latest struct {
		seq int64
		r   row.Row
	}
	want := map[row.Row]latest{}
	for _, n := range []int{3 * minParallelSCD1, 100, 2 * minParallelSCD1} {
		for _, c := range cdcEvents(rng, n, 20_000, &seq) {
			k, q := firstCol(c.Row), c.Row.Get(1).Int()
			if cur, ok := want[k]; !ok || q > cur.seq {
				want[k] = latest{q, c.Row}
			}
		}
	}
	wantRows := map[row.Row]int64{}
	for _, l := range want {
		if l.r.Get(2).Int() != 0 {
			wantRows[l.r]++
		}
	}
	got := map[row.Row]int64{}
	for _, b := range all {
		for _, c := range b {
			got[c.Row] += c.Weight
			if got[c.Row] == 0 {
				delete(got, c.Row)
			}
		}
	}
	if !reflect.DeepEqual(got, wantRows) {
		t.Fatalf("integrated output has %d rows, the reference %d", len(got), len(wantRows))
	}

	var full, delta bytes.Buffer
	if err := g.SnapshotNode(s1, &delta, true); err != nil {
		t.Fatal(err)
	}
	if err := g.SnapshotNode(s1, &full, false); err != nil {
		t.Fatal(err)
	}
	for _, files := range [][][]byte{{full.Bytes()}, {mid, delta.Bytes()}} {
		h, _, _, _ := cdcGraph()
		if err := h.RestoreNode(s1, g.Node(s1).Label(), files[0], files[1:]...); err != nil {
			t.Fatal(err)
		}
		if path, ok := equalState(reflect.ValueOf(g.Node(s1)), reflect.ValueOf(h.Node(s1)), "scd1"); !ok {
			t.Fatalf("restore of %d files: state differs at %s", len(files), path)
		}
	}
}

// A projection runs after SCD1. The state holds the winning input event,
// including a delete, but should never need to copy a losing event.
func TestSCD1CopiesOnlyWinners(t *testing.T) {
	seq := func(event row.Row) int64 { return event.Get(1).Int() }
	stage := newSCD1(firstCol, seq, func(event row.Row) bool { return seq(event) == 4 }, nil)
	inner := NewCDCTable(AutoCDC, TableConfig{Name: "latest"}, 0, nil, Project[row.Row, row.Row](stage, firstCol))
	table := NewRowTable(inner, []*row.Schema{originSchema}, originSchema, sameSchema, "")
	if !table.copyWinners() || stage.copyRow == nil {
		t.Fatal("projected SCD1 did not take ownership of winning events")
	}
	var copied []int64
	clone := stage.copyRow
	stage.copyRow = func(event row.Row) row.Row {
		copied = append(copied, seq(event))
		return clone(event)
	}
	for _, sequences := range [][]int64{{1, 3, 2}, {2, 3}, {4, 3}} {
		var events zset.Batch[row.Row]
		for _, sequence := range sequences {
			event := row.Make(row.Int(1), row.Int(sequence))
			events = append(events, zset.Change[row.Row]{Row: event, Weight: 1})
		}
		if _, err := stage.apply(events, 1); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(copied, []int64{3, 4}) {
		t.Fatalf("copied sequences %v, want [3 4]", copied)
	}
}

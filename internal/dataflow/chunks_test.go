package dataflow

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/uhstray-io/stream/zset"
)

// A parallel map gives the output of a sequential one, in the same order,
// and each part calls its own copy of the function.
func TestMapParallelIsSequential(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(8))
	in := make(zset.Batch[int], 100_000)
	for i := range in {
		in[i] = zset.Change[int]{Row: i, Weight: int64(i%3 - 1)}
	}
	var copies atomic.Int32
	// fork returns a function with scratch state that breaks when two
	// goroutines share it (the race detector also reports it).
	fork := func() func(int) int {
		copies.Add(1)
		var scratch []int
		return func(x int) int {
			scratch = append(scratch[:0], x, x)
			return scratch[0] + scratch[1]
		}
	}
	seq, err := NewMap(0, fork()).Step(context.Background(), []any{in})
	if err != nil {
		t.Fatal(err)
	}
	m := NewMap(0, fork()).Parallel(fork)
	for range 2 { // the copies are kept for the next epoch
		par, err := m.Step(context.Background(), []any{in})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(par.(zset.Batch[int]), seq.(zset.Batch[int])) {
			t.Fatal("parallel map output differs from the sequential one")
		}
	}
	if n := copies.Load(); n != 2+int32(chunks(len(in)))-1 {
		t.Fatalf("%d copies of the function made, want %d", n, 2+chunks(len(in))-1)
	}
}

// A panic in a part is reported by the graph as an error, as a panic on
// the node's own goroutine is.
func TestMapParallelPanic(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(8))
	g := NewGraph("p", 4)
	src := g.Add(sourceNode("src"))
	boom := func(i int) int {
		if i == 77_777 {
			panic("boom")
		}
		return i
	}
	g.Add(NewMap(src, boom).Parallel(func() func(int) int { return boom }))
	in := make(zset.Batch[int], 100_000)
	for i := range in {
		in[i] = zset.Change[int]{Row: i, Weight: 1}
	}
	_, err := g.Exec(context.Background(), map[NodeID]any{src: in})
	if err == nil || !strings.Contains(err.Error(), "panic: boom") {
		t.Fatalf("got %v, want the panic as an error", err)
	}
}

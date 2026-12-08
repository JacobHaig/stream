package dataflow

import (
	"context"
	"math/rand/v2"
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

// A parallel filter keeps the rows a sequential one keeps, in order.
func TestFilterParallelIsSequential(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(8))
	in := make(zset.Batch[int], 100_000)
	for i := range in {
		in[i] = zset.Change[int]{Row: i * 7919 % 1000, Weight: int64(i%5 - 2)}
	}
	for _, keep := range []func(int) bool{
		func(x int) bool { return x%3 == 0 },
		func(int) bool { return false },
		func(x int) bool { return x > 990 },
	} {
		seq, _ := NewFilter(0, keep).Step(context.Background(), []any{in})
		par, _ := NewFilter(0, keep).Parallel(func() func(int) bool { return keep }).Step(context.Background(), []any{in})
		if !slices.Equal(seq.(zset.Batch[int]), par.(zset.Batch[int])) {
			t.Fatal("parallel filter output differs from the sequential one")
		}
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

// A join that probes in parallel parts gives exactly the output of one that
// does not, in the same order, and the same state, over epochs of large
// random batches with retractions, in every join mode.
func TestJoinParallelIsSequential(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(8))
	type pair = [2]int
	funcs := func() JoinFuncs[pair, pair, int, [4]int] {
		return JoinFuncs[pair, pair, int, [4]int]{
			LeftKey:   func(l pair) int { return l[0] },
			RightKey:  func(r pair) int { return r[0] },
			Pair:      func(l, r pair) [4]int { return [4]int{l[0], l[1], r[0], r[1]} },
			LeftOnly:  func(l pair) [4]int { return [4]int{l[0], l[1], -1, -1} },
			RightOnly: func(r pair) [4]int { return [4]int{-1, -1, r[0], r[1]} },
		}
	}
	newJoin := func(mode JoinMode) *JoinNode[pair, pair, int, [4]int] {
		f := funcs()
		return NewJoin(mode, 0, 1, f.LeftKey, f.RightKey, f.Pair, f.LeftOnly, f.RightOnly)
	}
	rng := rand.New(rand.NewPCG(3, 4))
	batch := func(n, keys int, live map[pair]int) zset.Batch[pair] {
		var b zset.Batch[pair]
		for range n {
			p := pair{rng.IntN(keys), rng.IntN(50)}
			w := int64(1)
			if live[p] > 0 && rng.IntN(4) == 0 {
				w = -1
			}
			live[p] += int(w)
			b = append(b, zset.Change[pair]{Row: p, Weight: w})
		}
		return b
	}
	for _, mode := range []JoinMode{InnerJoin, LeftJoin, FullJoin} {
		seq, par := newJoin(mode), newJoin(mode).Parallel(funcs)
		ll, lr := map[pair]int{}, map[pair]int{}
		for epoch := range 4 {
			dl, dr := batch(40_000, 5_000, ll), batch(20_000*(epoch%2), 5_000, lr)
			a, err := seq.Step(context.Background(), []any{dl, dr})
			if err != nil {
				t.Fatal(err)
			}
			b, err := par.Step(context.Background(), []any{dl, dr})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(a.(zset.Batch[[4]int]), b.(zset.Batch[[4]int])) {
				t.Fatalf("mode %d epoch %d: parallel join output differs (%d vs %d changes)", mode, epoch, len(b.(zset.Batch[[4]int])), len(a.(zset.Batch[[4]int])))
			}
		}
		// The states are the same: a probe of every key on both sides
		// (on one goroutine) sees the same rows, in the same order.
		var all zset.Batch[pair]
		for k := range 5_000 {
			all = append(all, zset.Change[pair]{Row: pair{k, -7}, Weight: 1})
		}
		seq.forks, par.forks = nil, nil
		a, _ := seq.Step(context.Background(), []any{all, all})
		b, _ := par.Step(context.Background(), []any{all, all})
		if !slices.Equal(a.(zset.Batch[[4]int]), b.(zset.Batch[[4]int])) {
			t.Fatalf("mode %d: the states differ", mode)
		}
	}
}

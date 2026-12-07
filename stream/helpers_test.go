package stream_test

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/uhstray-io/stream/stream"
	"github.com/uhstray-io/stream/stream/streamtest"
	"github.com/uhstray-io/stream/stream/streamtest/ref"
	"github.com/uhstray-io/stream/zset"
)

// Property tests run every operator over random deltas, with retractions,
// for several epochs, and compare the integrated output with the reference
// evaluator applied to the integrated input.
const (
	seeds  = 25
	epochs = 8
)

// item is the left-side row of the property tests.
type item struct {
	ID  int64
	Key int64
	Val int64
}

// other is the right-side row of the property tests.
type other struct {
	ID  int64
	Key int64
	Tag string
}

func itemKey(i item) int64   { return i.Key }
func itemVal(i item) int64   { return i.Val }
func otherKey(o other) int64 { return o.Key }

// gen produces random deltas and keeps the integrated input. Retractions
// only remove rows that are present, so the input stays a multiset.
type gen[T comparable] struct {
	rng  *rand.Rand
	live map[T]int64
	make func(r *rand.Rand) T
}

func newGen[T comparable](rng *rand.Rand, mk func(*rand.Rand) T) *gen[T] {
	return &gen[T]{rng: rng, live: map[T]int64{}, make: mk}
}

func (g *gen[T]) next() zset.Batch[T] {
	var b zset.Batch[T]
	for range g.rng.IntN(6) {
		b = append(b, zset.Change[T]{Row: g.make(g.rng), Weight: 1 + int64(g.rng.IntN(2))})
	}
	// Retract some present rows (sorted, so the choice is reproducible).
	present := slices.SortedFunc(maps.Keys(g.live), func(a, b T) int {
		return compareStrings(fmt.Sprint(a), fmt.Sprint(b))
	})
	for _, r := range present {
		if g.rng.IntN(3) == 0 {
			b = append(b, zset.Change[T]{Row: r, Weight: -1 - int64(g.rng.IntN(int(g.live[r])))})
		}
	}
	g.rng.Shuffle(len(b), func(i, j int) { b[i], b[j] = b[j], b[i] })
	zset.Integrate(g.live, b)
	return b
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func randItem(r *rand.Rand) item {
	return item{ID: r.Int64N(6), Key: r.Int64N(4), Val: r.Int64N(21) - 10}
}

func randOther(r *rand.Rand) other {
	return other{ID: r.Int64N(4), Key: r.Int64N(4), Tag: string(rune('a' + r.IntN(3)))}
}

func rngFor(seed int) *rand.Rand { return rand.New(rand.NewPCG(uint64(seed), 0x5eed)) }

// checkUnary runs a one-input query incrementally and compares it with the
// reference after every epoch.
func checkUnary[O comparable](t *testing.T, build func(stream.Stream[item]) stream.Stream[O], want func(ref.Multiset[item]) ref.Multiset[O]) {
	t.Helper()
	for seed := range seeds {
		rng := rngFor(seed)
		src := streamtest.NewSource[item]("items").AllowRetractions()
		p := stream.NewPipeline("prop", stream.Parallelism(1+seed%3))
		out := p.MaterializedView("out", build(p.Read(src)))
		h := streamtest.MustNew(t, p)
		g := newGen(rng, randItem)
		for epoch := 1; epoch <= epochs; epoch++ {
			src.Push(g.next())
			h.MustStep(t)
			assertMultiset(t, fmt.Sprintf("seed %d epoch %d", seed, epoch), streamtest.Contents(h, out), want(g.live))
		}
	}
}

// checkBinary runs a two-input query incrementally and compares it with the
// reference after every epoch.
func checkBinary[O comparable](t *testing.T, build func(stream.Stream[item], stream.Stream[other]) stream.Stream[O], want func(ref.Multiset[item], ref.Multiset[other]) ref.Multiset[O]) {
	t.Helper()
	for seed := range seeds {
		rng := rngFor(seed)
		left := streamtest.NewSource[item]("left").AllowRetractions()
		right := streamtest.NewSource[other]("right").AllowRetractions()
		p := stream.NewPipeline("prop", stream.Parallelism(1+seed%3))
		out := p.MaterializedView("out", build(p.Read(left), p.Read(right)))
		h := streamtest.MustNew(t, p)
		gl, gr := newGen(rng, randItem), newGen(rng, randOther)
		for epoch := 1; epoch <= epochs; epoch++ {
			// Some epochs change only one side.
			switch rng.IntN(4) {
			case 0:
				left.Push(gl.next())
			case 1:
				right.Push(gr.next())
			default:
				left.Push(gl.next())
				right.Push(gr.next())
			}
			h.MustStep(t)
			assertMultiset(t, fmt.Sprintf("seed %d epoch %d", seed, epoch), streamtest.Contents(h, out), want(gl.live, gr.live))
		}
	}
}

func assertMultiset[T comparable](t *testing.T, where string, got, want map[T]int64) {
	t.Helper()
	if maps.Equal(got, want) {
		return
	}
	for r, w := range want {
		if got[r] != w {
			t.Errorf("%s: row %+v: got weight %d, want %d", where, r, got[r], w)
		}
	}
	for r, w := range got {
		if _, ok := want[r]; !ok {
			t.Errorf("%s: unexpected row %+v with weight %d", where, r, w)
		}
	}
	t.FailNow()
}

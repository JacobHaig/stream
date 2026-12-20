package dataflow

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
)

// Large batches of a stateless operator are split into chunks that run at
// the same time. Each chunk writes only its own part of the output, at the
// positions of its input rows, so the output is the same, in the same
// order, as a run over the whole batch on one goroutine.

// minChunk is the smallest number of rows worth a goroutine of its own.
const minChunk = 8 << 10

// chunks returns how many parts to split n rows into: 1 for a small batch.
func chunks(n int) int {
	return max(min(runtime.GOMAXPROCS(0), n/minChunk), 1)
}

// workerPanic carries a panic of a chunk to the goroutine that runs the
// node, so that Graph.step reports it as for any other panic.
type workerPanic struct {
	value any
	stack []byte
}

func (p workerPanic) String() string {
	return fmt.Sprintf("%v\n(in a worker goroutine)\n%s", p.value, p.stack)
}

// forChunks calls f(part, lo, hi) for parts parts of [0, n), at the same
// time, and returns when all are done. A panic in f is raised again in the
// calling goroutine.
func forChunks(n, parts int, f func(part, lo, hi int)) {
	if parts <= 1 {
		f(0, 0, n)
		return
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first *workerPanic
	for p := range parts {
		lo, hi := p*n/parts, (p+1)*n/parts
		wg.Go(func() {
			defer func() {
				if v := recover(); v != nil {
					mu.Lock()
					if first == nil {
						first = &workerPanic{value: v, stack: debug.Stack()}
					}
					mu.Unlock()
				}
			}()
			f(p, lo, hi)
		})
	}
	wg.Wait()
	if first != nil {
		if _, isRaised := Raised(first.value); isRaised {
			panic(first.value) // an error in the data, not a bug: see Raise
		}
		panic(first.String())
	}
}

// forks keeps one copy of a function per part, made by fork, for the
// nodes whose function holds scratch state and so cannot be called from
// two goroutines at once.
type forks[F any] struct {
	fork func() F
	fs   []F
}

// get returns the functions for parts parts; part 0 is first.
func (k *forks[F]) get(first F, parts int) []F {
	if len(k.fs) == 0 {
		k.fs = append(k.fs, first)
	}
	for len(k.fs) < parts {
		k.fs = append(k.fs, k.fork())
	}
	return k.fs[:parts]
}

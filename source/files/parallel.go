package files

import (
	"context"
	"runtime"
	"sync"
)

// The files of an epoch are decoded in parallel, but the result must be
// exactly the result of decoding them one after another: file i starts
// from the schema that file i-1 ended with, so in principle each file
// waits for the one before it.
//
// decodeOrdered breaks that chain by speculation. A worker decodes file i
// from the newest schema known when the file is started (normally the
// schema the epoch started with, because most files add no column). The
// results are accepted strictly in file order. A result is accepted only
// if it was decoded from the schema that the files before it really
// ended with; when a file changes the schema, every later file that was
// started from the old schema is started again from the new one. So every
// accepted result is one that the sequential decode would also give, and
// errors, skipped records and the final schema are those of the
// sequential decode, in the same order.
//
// The cost of a wrong guess is bounded: at most window files are started
// and not yet accepted at any time, and their bytes stay under the budget.

// unitResult is what decoding one unit gave.
type unitResult[S, R any] struct {
	out R
	end S
	err error
}

// orderedConfig sizes decodeOrdered.
type orderedConfig struct {
	workers int               // goroutines that decode at once
	window  int               // units started and not yet accepted, at most
	cost    func(i int) int64 // the bytes of unit i (nil: 0)
	budget  int64             // the bytes of units started and not yet accepted, at most (<= 0: no limit)
	// firstAlone starts unit 0 alone, and the others once it is accepted:
	// for a start state that the first unit surely changes (inferring a
	// schema from nothing), where starting the others from it is waste.
	firstAlone bool
}

// decodeWorkers is the number of files decoded at once for n files.
func decodeWorkers(n int) int { return max(min(runtime.GOMAXPROCS(0), n), 1) }

// decodeOrdered decodes units 0..n-1 as if one after another: unit i is
// decoded from the state unit i-1 ended with, starting with start. same
// reports whether two states decode the same way. accept is called for
// each unit in order, with its result, from the calling goroutine; an
// error from decode or accept stops the work and is returned. decode may be
// called more than once for a unit, and from several goroutines; only the
// result of a call whose state was the right one is accepted.
//
// decodeOrdered returns only after every goroutine it started has ended.
func decodeOrdered[S, R any](ctx context.Context, n int, cfg orderedConfig, start S, same func(a, b S) bool,
	decode func(ctx context.Context, i int, from S) unitResult[S, R], accept func(i int, out R) error) (S, error) {
	cur := start
	if cfg.workers <= 1 || n <= 1 {
		for i := range n {
			if err := ctx.Err(); err != nil {
				return cur, context.Cause(ctx)
			}
			r := decode(ctx, i, cur)
			if r.err != nil {
				return cur, r.err
			}
			if err := accept(i, r.out); err != nil {
				return cur, err
			}
			cur = r.end
		}
		return cur, nil
	}

	type task struct {
		i, gen int
		from   S
	}
	type done struct {
		i, gen int
		r      unitResult[S, R]
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	tasks := make(chan task)
	results := make(chan done)
	var wg sync.WaitGroup
	workers := min(cfg.workers, n)
	for range workers {
		wg.Go(func() {
			for t := range tasks {
				r := decode(ctx, t.i, t.from)
				select {
				case results <- done{t.i, t.gen, r}:
				case <-ctx.Done():
					return
				}
			}
		})
	}
	defer func() {
		cancel() // workers waiting to hand in a result give up
		close(tasks)
		wg.Wait()
	}()

	window := max(cfg.window, 1)
	cost := func(i int) int64 {
		if cfg.cost == nil {
			return 0
		}
		return cfg.cost(i)
	}
	var (
		from     = make([]S, n)                 // the state unit i was last started from
		gen      = make([]int, n)               // bumped when unit i is started again
		ready    = make([]*unitResult[S, R], n) // results waiting for their turn
		queued   = make([]bool, n)              // to start (again), not yet handed to a worker
		running  = make([]bool, n)              // handed to a worker, result not yet back
		next     = 0                            // units below next were started at least once
		accepted = 0                            // units below accepted are accepted
		bytes    int64                          // cost of units in [accepted, next)
	)
	// pick returns the unit to start now, if any: a unit to start again
	// (always lower than next) first, then the next new unit while the
	// window and the budget allow.
	pick := func() (int, bool) {
		for i := accepted; i < next; i++ {
			if queued[i] && !running[i] {
				return i, true
			}
		}
		if cfg.firstAlone && accepted == 0 && next > 0 {
			return 0, false
		}
		if next < n && next-accepted < window && (next == accepted || cfg.budget <= 0 || bytes+cost(next) <= cfg.budget) {
			return next, true
		}
		return 0, false
	}
	for accepted < n {
		// Accept every result that is ready, in order.
		for accepted < n && ready[accepted] != nil {
			r := ready[accepted]
			ready[accepted] = nil
			if r.err != nil {
				return cur, r.err
			}
			if err := accept(accepted, r.out); err != nil {
				return cur, err
			}
			changed := !same(r.end, cur)
			cur = r.end
			bytes -= cost(accepted)
			accepted++
			if changed {
				// Later units started from an older state must start again.
				for j := accepted; j < next; j++ {
					if !same(from[j], cur) {
						gen[j]++
						ready[j] = nil
						queued[j] = true
						from[j] = cur
					}
				}
			}
		}
		if accepted == n {
			break
		}
		var send chan task
		var t task
		if i, ok := pick(); ok {
			send = tasks
			if i == next {
				from[i] = cur
				next++
				bytes += cost(i)
			}
			t = task{i: i, gen: gen[i], from: from[i]}
		}
		select {
		case send <- t:
			queued[t.i], running[t.i] = false, true
		case d := <-results:
			running[d.i] = false
			if d.gen == gen[d.i] {
				ready[d.i] = &d.r
			}
		case <-ctx.Done():
			return cur, context.Cause(ctx)
		}
		// A unit taken by pick but not sent (a result came first) is
		// still to start: mark it queued so that pick finds it again.
		if send != nil && !running[t.i] && ready[t.i] == nil {
			queued[t.i] = true
		}
	}
	return cur, nil
}

// fileBuffers holds file buffers for reuse. A file of an epoch is read
// whole into one buffer; reusing the buffers of decoded files saves
// allocating (and the runtime mapping again) about the epoch's size in
// large objects.
var fileBuffers bufferPool

type bufferPool struct{ p sync.Pool }

// maxPooledBuffer is the largest buffer kept for reuse.
const maxPooledBuffer = 64 << 20

// get returns a buffer with room for n bytes, or nil for a large file.
func (bp *bufferPool) get(n int64) *[]byte {
	if n > maxPooledBuffer {
		return nil
	}
	if b, ok := bp.p.Get().(*[]byte); ok {
		if int64(cap(*b)) >= n {
			return b
		}
	}
	b := make([]byte, 0, n)
	return &b
}

// put gives b back; nil is ignored.
func (bp *bufferPool) put(b *[]byte) {
	if b != nil {
		bp.p.Put(b)
	}
}

func derefBuf(b *[]byte) []byte {
	if b == nil {
		return nil
	}
	return *b
}

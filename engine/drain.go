package engine

import (
	"context"
	"sync"
)

// Drain asks the engine to stop at the next safe point without cutting any
// work short: each pipeline finishes the epoch it is running, commits it,
// plans no other, and stops. A pipeline that only waits (for its next
// poll, an upstream, a free slot, memory or a retry) stops at once. Run
// then returns nil, with the stopped pipelines in StateStopped, and the
// next run starts after the last committed epoch with nothing to replay.
//
// This is the stop for a normal shutdown, such as SIGTERM. Canceling Run's
// context is the stop for when time is short: it cuts the epoch in
// progress between steps, and the next run replays it. A program can do
// both: drain first, and cancel if the drain takes too long.
//
// Drain does not wait. It may be called more than once, from any
// goroutine, and before Run. A drained engine stays drained: every later
// Run or RunPipeline stops before its first epoch.
func (engine *Engine) Drain() { engine.drain.start() }

// drainSignal is the engine's drain, made the first time it is asked for,
// so that the zero Engine needs nothing set up for it.
type drainSignal struct {
	once   sync.Once
	ctx    context.Context
	cancel context.CancelCauseFunc
}

func (signal *drainSignal) context() context.Context {
	signal.once.Do(func() { signal.ctx, signal.cancel = context.WithCancelCause(context.Background()) })
	return signal.ctx
}

func (signal *drainSignal) start() {
	signal.context()
	signal.cancel(ErrStopped)
}

// drained is closed when the engine drains.
func (runner *runner) drained() <-chan struct{} { return runner.e.drain.context().Done() }

// draining reports whether the engine drains.
func (runner *runner) draining() bool { return runner.e.drain.context().Err() != nil }

// untilDrained returns ctx, canceled also when the engine drains, for a
// wait between epochs.
func (runner *runner) untilDrained(ctx context.Context) (context.Context, context.CancelFunc) {
	waitCtx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(runner.e.drain.context(), func() { cancel(ErrStopped) })
	return waitCtx, func() {
		stop()
		cancel(nil)
	}
}

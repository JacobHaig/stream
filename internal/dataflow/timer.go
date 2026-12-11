package dataflow

import "time"

// Timer measures a short interval, for callers outside this package.
//
// On Windows the Go monotonic clock moves only at each timer interrupt, so
// time.Since reads 0 for anything shorter than about half a millisecond.
// This package already works around that for node steps (see the stopwatch
// in clock_windows.go and clock_other.go); the engine needs the same thing
// to time source reads and the stages of an epoch, which are often that
// short, and a metric that reads 0 is worse than no metric.
type Timer struct{ watch stopwatch }

// StartTimer starts a timer.
func StartTimer() Timer { return Timer{startStopwatch()} }

// Elapsed returns the time since the timer started.
func (timer Timer) Elapsed() time.Duration { return timer.watch.elapsed() }

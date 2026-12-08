//go:build !windows

package dataflow

import "time"

// stopwatch measures how long a node step takes.
type stopwatch struct{ start time.Time }

func startStopwatch() stopwatch { return stopwatch{start: time.Now()} }

// elapsed returns the time since the stopwatch started.
func (s stopwatch) elapsed() time.Duration { return time.Since(s.start) }

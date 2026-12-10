//go:build !windows

package main

import "time"

type stopwatch struct{ start time.Time }

func startStopwatch() stopwatch { return stopwatch{start: time.Now()} }

func (s stopwatch) elapsed() time.Duration { return time.Since(s.start) }

// clockName says which clock the numbers came from.
func clockName() string { return "Go monotonic clock" }

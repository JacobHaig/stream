//go:build !windows && !linux

package main

// residentBytes has no portable form. On a system without one the report
// falls back to the memory the Go runtime says it has mapped, and says so.
func residentBytes() (now, peak int64) { return 0, 0 }

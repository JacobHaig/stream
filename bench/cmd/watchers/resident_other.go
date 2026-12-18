//go:build !darwin && !linux

package main

// peakResident returns 0: this system does not say, so no resident limit
// stops a run here.
func peakResident() int64 { return 0 }

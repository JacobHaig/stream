//go:build darwin || linux

package main

import (
	"runtime"
	"syscall"
)

// peakResident returns the largest resident set of this process so far.
func peakResident() int64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return int64(usage.Maxrss)
	}
	return int64(usage.Maxrss) << 10 // Linux counts KiB
}

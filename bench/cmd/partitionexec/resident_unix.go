//go:build darwin || linux

package main

import (
	"os"
	"runtime"
	"syscall"
)

// peakResident returns the largest resident set a process that ended had, in
// bytes.
func peakResident(ended *os.ProcessState) int64 {
	usage, ok := ended.SysUsage().(*syscall.Rusage)
	if !ok {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return int64(usage.Maxrss)
	}
	return int64(usage.Maxrss) << 10 // Linux counts KiB
}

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
	return residentOf(usage)
}

// ownResident returns the largest resident set of this process so far.
func ownResident() int64 {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0
	}
	return residentOf(&usage)
}

func residentOf(usage *syscall.Rusage) int64 {
	if runtime.GOOS == "darwin" {
		return int64(usage.Maxrss)
	}
	return int64(usage.Maxrss) << 10 // Linux counts KiB
}

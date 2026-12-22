//go:build unix

package deltacopy

import (
	"syscall"
	"time"
)

// processCPU is the CPU time of the process so far, user and system, in
// every thread.
func processCPU() time.Duration {
	var usage syscall.Rusage
	if syscall.Getrusage(syscall.RUSAGE_SELF, &usage) != nil {
		return 0
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

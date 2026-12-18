//go:build windows

package processtime

import (
	"syscall"
	"time"
)

// CPU is the user and kernel CPU time this process has used so far.
func CPU() time.Duration {
	var creation, exit, kernel, user syscall.Filetime
	handle, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0
	}
	if err := syscall.GetProcessTimes(handle, &creation, &exit, &kernel, &user); err != nil {
		return 0
	}
	// A Filetime here is a duration in 100 ns units, not a point in time,
	// so its Nanoseconds method (which counts from 1601) does not apply.
	ticks := func(stamp syscall.Filetime) int64 { return int64(stamp.HighDateTime)<<32 | int64(stamp.LowDateTime) }
	return time.Duration((ticks(kernel) + ticks(user)) * 100)
}

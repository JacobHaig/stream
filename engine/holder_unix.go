//go:build unix

package engine

import (
	"errors"
	"syscall"
)

// processGone reports whether no process with the given id runs on this
// machine. Signal 0 checks that a process exists without sending anything.
// Only "no such process" counts: a process of another user, or any other
// error, may still run. A process id the system gave to a new process
// counts as running, so a reused id makes the caller wait, never take a
// hold that is still live. These systems do not record the start time, so
// started is not used.
func processGone(pid int, _ int64) bool {
	if pid <= 0 {
		return false
	}
	return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
}

// processStart is 0: the lease records no start time on these systems.
// The boot in the machine identity tells processes of two boots apart.
func processStart() int64 { return 0 }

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
// hold that is still live.
func processGone(pid int) bool {
	if pid <= 0 {
		return false
	}
	return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
}

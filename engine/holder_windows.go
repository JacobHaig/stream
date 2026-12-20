//go:build windows

package engine

import (
	"errors"
	"math"
	"syscall"
)

// The access right that lets a process read the times and exit code of
// another process, also one of another user. The syscall package does
// not name it.
const processQueryLimitedInformation = 0x1000

// stillActive is the exit code of a process that has not ended.
const stillActive = 259

// errorInvalidParameter is what OpenProcess returns when no process has
// the id.
const errorInvalidParameter = syscall.Errno(87)

// processGone reports whether the process with the given id that started
// at started (in nanoseconds since the Unix epoch, as processStart gives
// it) runs no more on this machine. Windows gives a freed process id to
// a new process soon, so the start time tells the holder from a new
// process with its id: a process with the id and another start time is a
// new one, and the holder is gone. A process that has ended but whose
// handle another process still holds counts as gone too. Any other
// answer, such as "access denied", counts as running. With no start time
// (started is 0) only "no such process" and an ended process count.
func processGone(pid int, started int64) bool {
	if pid <= 0 || int64(pid) > math.MaxUint32 {
		return false
	}
	handle, err := syscall.OpenProcess(processQueryLimitedInformation, false, uint32(pid))
	if err != nil {
		return errors.Is(err, errorInvalidParameter)
	}
	defer syscall.CloseHandle(handle)
	var creation, exit, kernel, user syscall.Filetime
	if err := syscall.GetProcessTimes(handle, &creation, &exit, &kernel, &user); err != nil {
		return false
	}
	if started != 0 && creation.Nanoseconds() != started {
		return true
	}
	var code uint32
	if err := syscall.GetExitCodeProcess(handle, &code); err != nil {
		return false
	}
	return code != stillActive
}

// processStart returns when this process started, in nanoseconds since
// the Unix epoch, or 0 when Windows does not say.
func processStart() int64 {
	self, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0
	}
	var creation, exit, kernel, user syscall.Filetime
	if err := syscall.GetProcessTimes(self, &creation, &exit, &kernel, &user); err != nil {
		return 0
	}
	return creation.Nanoseconds()
}

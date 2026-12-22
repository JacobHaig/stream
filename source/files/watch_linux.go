package files

import (
	"os"
	"strconv"
	"syscall"
)

func watchChanges(root *os.File) *os.File {
	queue, err := syscall.InotifyInit1(syscall.IN_CLOEXEC | syscall.IN_NONBLOCK)
	if err != nil {
		return nil
	}
	// Bind the watch to the open directory even if the path is replaced.
	path := "/proc/self/fd/" + strconv.Itoa(int(root.Fd()))
	const changes = syscall.IN_CREATE | syscall.IN_DELETE | syscall.IN_MOVE |
		syscall.IN_DELETE_SELF | syscall.IN_MOVE_SELF | syscall.IN_ATTRIB | syscall.IN_MODIFY
	if _, err := syscall.InotifyAddWatch(queue, path, changes); err != nil {
		syscall.Close(queue)
		return nil
	}
	return os.NewFile(uintptr(queue), "landing changes")
}

func quiet(events *os.File) bool {
	// File.Fd can put a descriptor into blocking mode. Use the raw
	// connection so the empty queue always returns immediately.
	raw, err := events.SyscallConn()
	if err != nil {
		return false
	}
	empty := false
	err = raw.Control(func(descriptor uintptr) {
		var buf [4096]byte
		_, err := syscall.Read(int(descriptor), buf[:])
		empty = err == syscall.EAGAIN
	})
	return err == nil && empty
}

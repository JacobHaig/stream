package files

import (
	"os"
	"syscall"
)

func watchChanges(root *os.File) *os.File {
	queue, err := syscall.Kqueue()
	if err != nil {
		return nil
	}
	syscall.CloseOnExec(queue)
	change := syscall.Kevent_t{
		Ident: uint64(root.Fd()), Filter: syscall.EVFILT_VNODE,
		Flags:  syscall.EV_ADD | syscall.EV_CLEAR,
		Fflags: syscall.NOTE_WRITE | syscall.NOTE_DELETE | syscall.NOTE_RENAME | syscall.NOTE_REVOKE | syscall.NOTE_ATTRIB,
	}
	if _, err := syscall.Kevent(queue, []syscall.Kevent_t{change}, nil, nil); err != nil {
		syscall.Close(queue)
		return nil
	}
	return os.NewFile(uintptr(queue), "landing changes")
}

func quiet(events *os.File) bool {
	var event [1]syscall.Kevent_t
	count, err := syscall.Kevent(int(events.Fd()), nil, event[:], &syscall.Timespec{})
	return err == nil && count == 0
}

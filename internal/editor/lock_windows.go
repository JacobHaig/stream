package editor

import (
	"fmt"
	"os"
	"syscall"
	"unsafe"
)

var lockFileEx = syscall.NewLazyDLL("kernel32.dll").NewProc("LockFileEx")

// Windows locks a byte range on a file, not a directory. Keep the file
// between sessions so all handles refer to the same range until close.
func lockProject(root *os.Root, writing bool) (*os.File, error) {
	file, err := root.OpenFile(".stream-editor.lock", os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	var flags uintptr
	if writing {
		flags = 2 // LOCKFILE_EXCLUSIVE_LOCK
	}
	var offset syscall.Overlapped
	locked, _, err := lockFileEx.Call(file.Fd(), flags, 0, 1, 0, uintptr(unsafe.Pointer(&offset)))
	if locked == 0 {
		file.Close()
		return nil, fmt.Errorf("lock editor project: %w", err)
	}
	return file, nil
}

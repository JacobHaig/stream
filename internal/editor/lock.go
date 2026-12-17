//go:build darwin || linux || freebsd || netbsd || openbsd || dragonfly

package editor

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// Lock the directory. SQL and layout files are replaced by rename, so a
// lock on either file would protect the old inode. Each open gets its own
// lock, released on close even when the server exits unexpectedly.
func lockProject(root *os.Root, writing bool) (*os.File, error) {
	folder, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	mode := syscall.LOCK_SH
	if writing {
		mode = syscall.LOCK_EX
	}
	for {
		err = syscall.Flock(int(folder.Fd()), mode)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		folder.Close()
		return nil, fmt.Errorf("lock editor project: %w", err)
	}
	return folder, nil
}

//go:build unix

package drive

import (
	"errors"
	"io/fs"
	"syscall"
)

// ignoringEINTR runs call again while a signal interrupts it.
func ignoringEINTR(call func() error) error {
	for {
		if err := call(); !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

func deviceOf(info fs.FileInfo) (device uint64, known bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return uint64(stat.Dev), true
}

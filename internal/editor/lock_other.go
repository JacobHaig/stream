//go:build !(windows || darwin || linux || freebsd || netbsd || openbsd || dragonfly)

package editor

import (
	"errors"
	"os"
)

func lockProject(root *os.Root, writing bool) (*os.File, error) {
	if writing {
		return nil, errors.New("cannot safely save on this platform without project locking")
	}
	return root.Open(".")
}

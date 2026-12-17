//go:build !darwin && !linux && !windows

package drive

import (
	"errors"
	"runtime"
)

func system(string) (fileSystem string, kind Kind, err error) {
	return "", Unknown, errors.New("drives cannot be told apart on " + runtime.GOOS)
}

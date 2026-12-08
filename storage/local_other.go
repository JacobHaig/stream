//go:build !windows

package storage

import "os"

// Every name the key rules allow is a valid file name here; a name that
// is too long fails with ENAMETOOLONG when it is used.
var localNameProblem = func(string) string { return "" }

// openRead opens path for reading. A POSIX file can be replaced or
// deleted while it is open.
func openRead(path string) (*os.File, error) { return os.Open(path) }

// rename moves src to dst, replacing dst if it exists.
func rename(src, dst string) error { return os.Rename(src, dst) }

// transientErr reports errors that only Windows returns during a race.
func transientErr(error) bool { return false }

// linkUnsupportedOS reports link errors beyond the POSIX ones in
// linkUnsupported; there are none here.
func linkUnsupportedOS(error) bool { return false }

// racePause does nothing: here the retry that follows a race wins at once.
func racePause(int) {}

// openDir opens dir so that syncFile can sync it.
func openDir(dir string) (*os.File, error) { return os.Open(dir) }

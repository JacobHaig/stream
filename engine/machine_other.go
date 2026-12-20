//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly && !windows

package engine

// systemIdentity is empty: on this system the engine does not know the
// machine well enough to check a process on it.
func systemIdentity() string { return "" }

//go:build !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package engine

// bootIdentity is empty: on this system the engine does not know the
// machine well enough to check a process on it.
func bootIdentity() string { return "" }

//go:build !linux && !darwin && !windows

package main

// freeBytes does not know the free space on this system.
func freeBytes(string) (int64, bool) { return 0, false }

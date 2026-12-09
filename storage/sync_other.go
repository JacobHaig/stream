//go:build !darwin

package storage

import "os"

// deviceSyncs is false: fsync is the durability point here, so a write in a
// sync group is synced as a durable write is, and groups need no barriers
// or flushes. (Linux has no cheaper way to order writes than fsync.)
const deviceSyncs = false

func deviceCall(string, bool) error { return nil }

// syncFile syncs a written file or directory. Every mode but best effort
// is durable here.
func syncFile(f *os.File, mode writeMode) error {
	if mode == modeBestEffort {
		return nil
	}
	stats.full.Add(1)
	return f.Sync()
}

func localDevice(string) *device { return nil }

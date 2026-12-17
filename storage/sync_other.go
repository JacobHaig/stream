//go:build !darwin

package storage

import "os"

// deviceSyncs is false: fsync is the durability point here, so a write in a
// sync group is synced as a durable write is, and groups need no barriers
// or flushes. (Linux has no cheaper way to order writes than fsync.)
const deviceSyncs = false

func deviceCall(string, bool) (refused bool, err error) { return false, nil }

// syncSupport reports whether a write can lose the sync of its folder, which
// makes a new name in it durable, without an error. Only opening the folder
// can do that: on Windows openDir returns no folder where the file system
// refuses the access. Once it is open, a sync that is refused fails the
// write, here and on every other system, so none is made to find out.
func syncSupport(folder string) (SyncSupport, error) {
	dir, err := openDir(folder)
	if err != nil {
		return SyncUnknown, err
	}
	if dir == nil {
		return SyncRefused, nil
	}
	return SyncAccepted, dir.Close()
}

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

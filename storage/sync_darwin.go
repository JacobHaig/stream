package storage

import (
	"errors"
	"os"
	"syscall"
)

// deviceSyncs is true where a plain fsync does not make data durable, so
// that sync groups need barriers and flushes.
const deviceSyncs = true

// fBarrierFsync is F_BARRIERFSYNC from <sys/fcntl.h>: fsync, then a barrier
// that makes the drive complete all earlier I/O before any later I/O.
const fBarrierFsync = 85

// fcntlSync issues F_FULLFSYNC (full) or F_BARRIERFSYNC on f. Where the file
// system does not support the call, it falls back to the next stronger one
// that works, as os.File.Sync does.
//
// The fallback from F_FULLFSYNC to plain fsync is a silent downgrade, and
// it is the one that costs a guarantee: on SMB, NFS and FUSE the epoch's
// flush then leaves the data in the drive's cache and still returns
// success, so a power loss can lose a committed epoch. This is the
// condition ADR-0011 assumes away. Nothing reports it today. See
// plans/development/2026-12-10-acid.md §7.4: the fix is to probe once in
// NewLocal and tell the caller which guarantee it is getting, which is an
// API decision, not a local one.
func fcntlSync(f *os.File, full bool) error {
	cmd := uintptr(fBarrierFsync)
	if full {
		cmd = syscall.F_FULLFSYNC
	}
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var errno syscall.Errno
	if err := rc.Control(func(fd uintptr) {
		for {
			_, _, errno = syscall.Syscall(syscall.SYS_FCNTL, fd, cmd, 0)
			if errno != syscall.EINTR {
				return
			}
		}
	}); err != nil {
		return err
	}
	if errno == 0 {
		return nil
	}
	if errors.Is(errno, syscall.ENOTSUP) || errors.Is(errno, syscall.EINVAL) || errors.Is(errno, syscall.ENOTTY) {
		if full {
			return plainFsync(f) // what os.File.Sync falls back to
		}
		stats.full.Add(1)
		return f.Sync()
	}
	return errno
}

// plainFsync calls fsync(2), which on macOS moves the data to the drive
// but not through its cache.
func plainFsync(f *os.File) error {
	stats.plain.Add(1)
	rc, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var serr error
	if err := rc.Control(func(fd uintptr) {
		for {
			serr = syscall.Fsync(int(fd))
			if !errors.Is(serr, syscall.EINTR) {
				return
			}
		}
	}); err != nil {
		return err
	}
	return serr
}

// deviceCall issues one barrier (full: one full flush) on the device of
// the directory path.
func deviceCall(path string, full bool) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	if full {
		stats.full.Add(1)
	} else {
		stats.barriers.Add(1)
	}
	err = fcntlSync(d, full)
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}

// syncFile syncs a written file or a directory for a write of the given
// mode: in full for a durable write, with a plain fsync otherwise (the
// group's barrier or flush does the rest).
func syncFile(f *os.File, mode writeMode) error {
	if mode == modeBestEffort {
		return nil
	}
	if mode == modeDurable {
		stats.full.Add(1)
		return f.Sync()
	}
	return plainFsync(f)
}

// localDevice returns the device of the directory root.
func localDevice(root string) *device {
	fi, err := os.Stat(root)
	if err != nil {
		return nil
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return nil
	}
	return deviceFor(uint64(st.Dev))
}

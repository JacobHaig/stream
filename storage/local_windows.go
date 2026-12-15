//go:build windows

package storage

import (
	"errors"
	"os"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

// On Windows a name the file system cannot hold is an invalid key.
var localNameProblem = windowsNameProblem

// Windows error numbers that package syscall does not name.
const (
	errorInvalidFunction  syscall.Errno = 1
	errorAccessDenied     syscall.Errno = 5
	errorNotSupported     syscall.Errno = 50
	errorInvalidParameter syscall.Errno = 87
	errorSharingViolation syscall.Errno = 32
)

// shareAll lets other handles read, write, rename and delete the file
// while we hold it open, as on POSIX systems. os.Open leaves out
// FILE_SHARE_DELETE, so a reader would stop Put from replacing the file
// and Delete from removing it.
const shareAll = syscall.FILE_SHARE_READ | syscall.FILE_SHARE_WRITE | syscall.FILE_SHARE_DELETE

// openRead opens path for reading. Unlike os.Open, the file can still be
// replaced or deleted while it is open; the reader keeps reading the old
// content.
func openRead(path string) (*os.File, error) {
	h, err := createFile(path, syscall.GENERIC_READ)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}

// createFile opens an existing file (or directory) with access and every
// sharing mode.
func createFile(path string, access uint32) (syscall.Handle, error) {
	p, err := syscall.UTF16PtrFromString(longPath(path))
	if err != nil {
		return syscall.InvalidHandle, err
	}
	// FILE_FLAG_BACKUP_SEMANTICS opens a directory too, so that opening
	// one gives a handle the caller can stat instead of "access denied".
	// FILE_FLAG_OPEN_REPARSE_POINT is not set: links are followed, as
	// os.Open follows them.
	return syscall.CreateFile(p, access, shareAll, nil, syscall.OPEN_EXISTING,
		syscall.FILE_ATTRIBUTE_NORMAL|syscall.FILE_FLAG_BACKUP_SEMANTICS, 0)
}

var procSetFileInformationByHandle = syscall.NewLazyDLL("kernel32.dll").NewProc("SetFileInformationByHandle")

// rename moves the file src to dst, replacing dst if it exists, with POSIX
// semantics: it works while dst is open (by openRead), and many writers
// can replace the same dst at once. os.Rename (MoveFileEx) fails with
// "access denied" in both cases.
//
// POSIX semantics need Windows 10 1709 or later and NTFS. Where they are
// not available (an older system, FAT, some network shares) rename falls
// back to os.Rename.
func rename(src, dst string) error {
	err := posixRename(src, dst)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, errorInvalidParameter), errors.Is(err, errorNotSupported), errors.Is(err, errorInvalidFunction):
		return os.Rename(src, dst)
	}
	return &os.LinkError{Op: "rename", Old: src, New: dst, Err: err}
}

// fileRenameInfoEx is the FileRenameInfoEx class of
// SetFileInformationByHandle, and its flags.
const (
	fileRenameInfoEx                     = 22
	fileRenameFlagReplaceIfExists        = 0x1
	fileRenameFlagPOSIXSemantics         = 0x2
	deleteAccess                  uint32 = 0x10000 // DELETE
)

func posixRename(src, dst string) error {
	h, err := createFile(src, deleteAccess|syscall.SYNCHRONIZE)
	if err != nil {
		return err
	}
	defer syscall.CloseHandle(h)
	name, err := syscall.UTF16FromString(ntPath(dst))
	if err != nil {
		return err
	}
	name = name[:len(name)-1] // FileNameLength excludes the final NUL
	// FILE_RENAME_INFO: a 4-byte Flags (a union with ReplaceIfExists), a
	// HANDLE RootDirectory, a 4-byte FileNameLength in bytes, then the name.
	// The name starts right after FileNameLength, not at the size of a
	// padded Go struct, so the buffer is laid out by hand.
	type header struct {
		flags      uint32
		root       syscall.Handle
		nameLength uint32
	}
	nameOff := unsafe.Offsetof(header{}.nameLength) + 4
	buf := make([]byte, int(nameOff)+2*len(name)+2) // + a NUL, for safety
	hdr := (*header)(unsafe.Pointer(&buf[0]))
	hdr.flags = fileRenameFlagReplaceIfExists | fileRenameFlagPOSIXSemantics
	hdr.nameLength = uint32(2 * len(name))
	copy(unsafe.Slice((*uint16)(unsafe.Pointer(&buf[nameOff])), len(name)), name)
	r, _, e := procSetFileInformationByHandle.Call(uintptr(h), fileRenameInfoEx,
		uintptr(unsafe.Pointer(&buf[0])), uintptr(len(buf)))
	if r == 0 {
		return e
	}
	return nil
}

// ntPath returns the NT form of the absolute path p, which
// FILE_RENAME_INFO needs: \??\C:\dir\file, or \??\UNC\server\share\file.
func ntPath(p string) string {
	switch {
	case strings.HasPrefix(p, `\\?\`):
		return `\??\` + p[4:]
	case strings.HasPrefix(p, `\\`):
		return `\??\UNC\` + p[2:]
	}
	return `\??\` + p
}

// longPath returns the absolute, clean path p in a form CreateFile accepts
// past MAX_PATH, as package os does for its own calls.
func longPath(p string) string {
	if len(p) < 248 || strings.HasPrefix(p, `\\?\`) {
		return p
	}
	if strings.HasPrefix(p, `\\`) {
		return `\\?\UNC\` + p[2:]
	}
	return `\\?\` + p
}

// transientErr reports whether err is "access denied" or a sharing
// violation: what Windows returns while a directory that a concurrent
// Delete is removing is still there, or while another writer holds a
// name. Put retries these, as it retries ENOENT, and so does List when it
// reads a folder.
func transientErr(err error) bool {
	return errors.Is(err, errorAccessDenied) || errors.Is(err, errorSharingViolation)
}

// linkUnsupportedOS reports a CreateHardLink error that means the file
// system has no hard links (FAT, exFAT, some network shares).
func linkUnsupportedOS(err error) bool {
	return errors.Is(err, errorInvalidFunction) || errors.Is(err, errorNotSupported)
}

// racePause waits before retry attempt+1 of a race with a concurrent
// Delete or Put. On Windows a directory being removed can still be seen
// for a moment, and retrying at once only loses the race again, so each
// retry waits a little longer.
func racePause(attempt int) {
	time.Sleep(time.Duration(attempt+1) * 50 * time.Microsecond)
}

// openDir opens dir so that syncFile can flush it. os.Open gives a handle
// that FlushFileBuffers refuses; a handle with write access flushes the
// directory, which makes a rename or a new entry in it durable. Where the
// file system refuses that access, openDir returns nil and no error, and
// the change is as durable as the file system makes it on its own.
//
// That last case is a silent downgrade, and it matters: here fsync is the
// durability point (deviceSyncs is false), so the sync of the directory is
// the only thing that makes an ordered write's name durable. On a network
// share or exFAT, where this access is refused, an ordered write is no
// longer ordered before the ones after it, and a power loss can leave a
// commit record whose table log entries are gone. Nothing reports this
// today. See plans/development/2026-12-10-acid.md §7.4: the fix is to
// probe once in NewLocal and tell the caller which guarantee it is
// getting, which is an API decision, not a local one.
func openDir(dir string) (*os.File, error) {
	h, err := createFile(dir, syscall.GENERIC_READ|syscall.GENERIC_WRITE)
	if errors.Is(err, errorAccessDenied) {
		return nil, nil
	}
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: dir, Err: err}
	}
	return os.NewFile(uintptr(h), dir), nil
}

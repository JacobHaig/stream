package drive

import (
	"io/fs"
	"os"
	"syscall"
	"unsafe"
)

var (
	kernel32                      = syscall.NewLazyDLL("kernel32.dll")
	procGetFinalPathNameByHandle  = kernel32.NewProc("GetFinalPathNameByHandleW")
	procGetVolumeInformationByHnd = kernel32.NewProc("GetVolumeInformationByHandleW")
	procGetDriveType              = kernel32.NewProc("GetDriveTypeW")
)

// The forms of a final path: with a drive letter, or with the name of the
// volume, which one with no letter has too.
const (
	volumeNameDOS  = 0
	volumeNameGUID = 1
)

// system asks about an open handle, not about the path, because a path
// can hide a share: behind a mapped letter, SUBST or a symbolic link.
func system(path string) (fileSystem string, kind Kind, err error) {
	file, err := os.Open(path)
	if err != nil {
		return "", Unknown, err
	}
	defer file.Close()
	handle := syscall.Handle(file.Fd())
	var name [syscall.MAX_PATH + 1]uint16
	got, _, nameErr := procGetVolumeInformationByHnd.Call(uintptr(handle), 0, 0, 0, 0, 0,
		uintptr(unsafe.Pointer(&name[0])), uintptr(len(name)))
	if got != 0 {
		fileSystem, nameErr = syscall.UTF16ToString(name[:]), nil
	}
	final, finalErr := finalPath(handle)
	if finalErr != nil {
		return fileSystem, Unknown, finalErr
	}
	var driveType uintptr
	if root := windowsVolumeRoot(final); root != "" {
		rootPointer, err := syscall.UTF16PtrFromString(root)
		if err != nil {
			return fileSystem, Unknown, err
		}
		driveType, _, _ = procGetDriveType.Call(uintptr(unsafe.Pointer(rootPointer)))
	}
	kind = windowsKind(final, uint32(driveType), fileSystem)
	if kind == Unknown {
		return fileSystem, kind, nameErr
	}
	return fileSystem, kind, nil
}

// finalPath returns the path of an open file or folder with every link and
// mapped letter resolved: `\\?\C:\data`, or `\\?\UNC\server\share\data`.
func finalPath(handle syscall.Handle) (string, error) {
	path, err := finalPathAs(handle, volumeNameDOS)
	if err != nil {
		return finalPathAs(handle, volumeNameGUID) // a volume with no letter
	}
	return path, nil
}

func finalPathAs(handle syscall.Handle, form uintptr) (string, error) {
	buffer := make([]uint16, syscall.MAX_PATH)
	for {
		length, _, err := procGetFinalPathNameByHandle.Call(uintptr(handle),
			uintptr(unsafe.Pointer(&buffer[0])), uintptr(len(buffer)), form)
		switch {
		case length == 0:
			return "", err
		case int(length) < len(buffer):
			return syscall.UTF16ToString(buffer[:length]), nil
		}
		buffer = make([]uint16, length+1) // too small: length is what it needs
	}
}

// deviceOf is not known here, and is not needed: a folder that is the mount
// point of another volume is not a plain folder to Go, so no walk of a
// bucket goes into it.
func deviceOf(fs.FileInfo) (device uint64, known bool) { return 0, false }

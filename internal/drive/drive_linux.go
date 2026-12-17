package drive

import "syscall"

func system(path string) (fileSystem string, kind Kind, err error) {
	var stat syscall.Statfs_t
	if err := ignoringEINTR(func() error { return syscall.Statfs(path, &stat) }); err != nil {
		return "", Unknown, err
	}
	// The type of Type differs between processors, and where it is signed
	// a number such as that of btrfs is negative.
	fileSystem, kind = linuxKind(uint32(stat.Type))
	return fileSystem, kind, nil
}

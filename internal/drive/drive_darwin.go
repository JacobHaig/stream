package drive

import "syscall"

// mntLocal is MNT_LOCAL from <sys/mount.h>: the file system is stored
// locally.
const mntLocal = 0x1000

func system(path string) (fileSystem string, kind Kind, err error) {
	var stat syscall.Statfs_t
	if err := ignoringEINTR(func() error { return syscall.Statfs(path, &stat) }); err != nil {
		return "", Unknown, err
	}
	name := make([]byte, 0, len(stat.Fstypename))
	for _, char := range stat.Fstypename {
		if char == 0 {
			break
		}
		name = append(name, byte(char))
	}
	return string(name), darwinKind(string(name), stat.Flags&mntLocal != 0), nil
}

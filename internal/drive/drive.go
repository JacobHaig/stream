// Package drive tells what kind of drive a folder is on: a disk of this
// machine, memory, or a server on the network. Package storage uses it to
// say what a local folder can promise and whether its times can be believed.
package drive

import (
	"fmt"
	"strings"
)

// Kind is the kind of drive that holds a folder.
type Kind string

const (
	// Unknown: the system did not say, or named a file system that
	// can be either, such as FUSE or an overlay. It is never a guess at
	// one of the others.
	Unknown Kind = "unknown"
	// Local: a file system on a disk of this machine. A disk that is
	// itself reached over a network but looks like a local one (iSCSI, a
	// cloud volume, a disk image stored on a share) is also local here: the
	// system does not tell them apart.
	Local Kind = "local"
	// Network: the files are served by another system, which is a
	// file server or the host of this virtual machine.
	Network Kind = "network"
	// Memory: the files are kept in memory and never reach a disk.
	Memory Kind = "memory"
)

// KindAt names the file system that holds the existing file or folder at path
// and says what kind of drive it is on. An error comes with Unknown. A
// variable so that a test can put a folder on a drive this machine does not
// have.
var KindAt = system

// DeviceOf returns the device that holds the file info describes. Two
// folders with one device are in one mounted file system. A variable so that
// a test can have a mount point inside a folder.
var DeviceOf = deviceOf

// The functions below hold what is known about each system's file systems.
// They are built everywhere, so that one machine can test all of them. A
// file system that is not listed is Unknown: a new name is a reason to
// say so, not to guess.

// darwinKind classifies a file system by its name in statfs(2) and
// whether the mount has the flag MNT_LOCAL.
func darwinKind(name string, flaggedLocal bool) Kind {
	switch name {
	case "nfs", "smbfs", "afpfs", "webdav", "ftp", "cifs":
		return Network
	case "tmpfs":
		return Memory
	case "apfs", "hfs", "exfat", "msdos", "ntfs", "udf", "ufs":
		if flaggedLocal {
			return Local
		}
	}
	// Among these are FUSE (a local disk or sshfs, with the same name),
	// autofs (nothing is mounted yet) and folders shared with a virtual
	// machine.
	return Unknown
}

// linuxFileSystem is one row of linuxFileSystems.
type linuxFileSystem struct {
	name string
	kind Kind
}

// linuxFileSystems maps the f_type of statfs(2) to a file system. The
// numbers are those of linux/magic.h and of the table in GNU stat.
//
// Listed as unknown are the ones that can be either. FUSE is ntfs-3g and
// sshfs alike, an overlay stores its files in another folder, and on a
// cluster file system the disk is shared with other machines.
var linuxFileSystems = map[uint32]linuxFileSystem{
	0xEF53:     {"ext4", Local}, // ext2 and ext3 have the same number
	0x58465342: {"xfs", Local},
	0x9123683E: {"btrfs", Local},
	0x2FC12FC1: {"zfs", Local},
	0xF2F52010: {"f2fs", Local},
	0xCA451A4E: {"bcachefs", Local},
	0x3153464A: {"jfs", Local},
	0x52654973: {"reiserfs", Local},
	0x3434:     {"nilfs2", Local},
	0x4D44:     {"vfat", Local},
	0x2011BAB0: {"exfat", Local},
	0x5346544E: {"ntfs", Local},
	0x7366746E: {"ntfs3", Local},
	0x4244:     {"hfs", Local},
	0x482B:     {"hfsplus", Local},
	0x15013346: {"udf", Local},
	0x53464846: {"wslfs", Local},

	0x01021994: {"tmpfs", Memory},
	0x858458F6: {"ramfs", Memory},

	0x6969:     {"nfs", Network},
	0x517B:     {"smb", Network},
	0xFF534D42: {"cifs", Network},
	0xFE534D42: {"smb2", Network},
	0x564C:     {"ncp", Network},
	0x5346414F: {"afs", Network},
	0x6B414653: {"kafs", Network},
	0x73757245: {"coda", Network},
	0x00C36400: {"ceph", Network},
	0x0BD00BD0: {"lustre", Network},
	0x47504653: {"gpfs", Network},
	0x19830326: {"beegfs", Network},
	0xAAD7AAEA: {"panfs", Network},
	0x01021997: {"9p", Network},
	0x786F4256: {"vboxsf", Network},
	0xBACBACBC: {"vmhgfs", Network},
	0x7C7C6673: {"prl_fs", Network},

	0x65735546: {"fuse", Unknown},
	0x794C7630: {"overlay", Unknown},
	0x61756673: {"aufs", Unknown},
	0xF15F:     {"ecryptfs", Unknown},
	0x0187:     {"autofs", Unknown},
	0x01161970: {"gfs2", Unknown},
	0x7461636F: {"ocfs2", Unknown},
}

// linuxKind classifies a file system by the f_type of statfs(2).
func linuxKind(magic uint32) (name string, kind Kind) {
	if known, listed := linuxFileSystems[magic]; listed {
		return known.name, known.kind
	}
	return fmt.Sprintf("type 0x%X", magic), Unknown
}

// The answers of GetDriveType.
const (
	windowsRemovable = 2
	windowsFixed     = 3
	windowsRemote    = 4
	windowsRAMDisk   = 6
)

// windowsKind classifies a folder by the final path of its handle (with
// links and mapped letters resolved), the GetDriveType of its volume, and
// the name of the file system.
func windowsKind(finalPath string, driveType uint32, fileSystem string) Kind {
	if driveType == windowsRemote || strings.HasPrefix(finalPath, `\\?\UNC\`) {
		return Network
	}
	switch driveType {
	case windowsRAMDisk:
		return Memory
	case windowsFixed, windowsRemovable:
		switch strings.ToUpper(fileSystem) {
		case "NTFS", "REFS", "FAT", "FAT32", "EXFAT", "UDF":
			return Local
		}
	}
	// Among these is a file system that a program provides (WinFsp). It
	// can call its drive fixed whatever is behind it.
	return Unknown
}

// windowsVolumeRoot returns the root of the volume in a final path, as
// GetDriveType takes it: `C:\`, or `\\?\Volume{...}\` for a volume with no
// letter. It returns "" for a network path and for any other form.
func windowsVolumeRoot(finalPath string) string {
	rest, found := strings.CutPrefix(finalPath, `\\?\`)
	if !found {
		return ""
	}
	volume, _, _ := strings.Cut(rest, `\`)
	switch {
	case len(volume) == 2 && volume[1] == ':':
		return volume + `\`
	case strings.HasPrefix(volume, "Volume{"):
		return `\\?\` + volume + `\`
	}
	return ""
}

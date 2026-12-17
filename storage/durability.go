package storage

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/uhstray-io/stream/internal/drive"
)

// # What a local bucket's drive can promise
//
// Every guarantee of the engine ends in a sync call: once it returns, the
// epoch is durable. Two kinds of folder accept that call and keep less than
// it promises. A network drive hands the data to a server, and only the
// server knows whether it is safe there. And some file systems refuse the
// strong form of the call, after which the local backend uses the strongest
// form that is left (see fcntlSync and openDir).
//
// DurabilityOf says which of these a bucket is in, so that a caller can
// tell its user. It is a report and changes nothing: every write is synced
// exactly as it would be without it.

// Drive is the kind of drive that holds a folder.
type Drive = drive.Kind

// The kinds of drive. See package internal/drive for what counts as which.
const (
	// DriveUnknown: the system did not say, or named a file system that
	// can be either local or not, such as FUSE or an overlay. It is never a
	// guess at one of the others.
	DriveUnknown = drive.Unknown
	// DriveLocal: a disk of this machine, or one that looks like it
	// (iSCSI, a cloud volume, a disk image stored on a share).
	DriveLocal = drive.Local
	// DriveNetwork: another system serves the files: a file server, or the
	// host of this virtual machine.
	DriveNetwork = drive.Network
	// DriveMemory: the files are kept in memory and never reach a disk.
	DriveMemory = drive.Memory
)

// SyncSupport says whether a file system takes the sync call that makes a
// commit durable: F_FULLFSYNC on macOS, and the sync of a folder elsewhere.
// What matters is a refusal that no write reports.
type SyncSupport string

const (
	// SyncUnknown: it could not be found out, and Durability.Err has the
	// cause. With no error, it is only too early: on macOS the first commit
	// of this process on the drive shows it.
	SyncUnknown SyncSupport = "unknown"
	// SyncAccepted: the file system takes the call, or fails the write that
	// makes it. That is the file system's word. No program can check what
	// the drive did.
	SyncAccepted SyncSupport = "accepted"
	// SyncRefused: the file system does not support the call. The sync that
	// ends an epoch then goes on with a weaker one that reports success. A
	// write outside a sync group may fail instead: macOS does that on
	// WebDAV.
	SyncRefused SyncSupport = "refused"
)

// Durability is what is known about how well a folder keeps a finished
// write through a power loss.
type Durability struct {
	// Path is the root of the local bucket.
	Path string
	// FileSystem is the system's name for the file system, such as "apfs",
	// "nfs" or "NTFS". It is empty when the system did not say.
	FileSystem string
	Drive      Drive
	Sync       SyncSupport
	// Err is why Drive or Sync is unknown, when an error is the reason.
	Err error
}

// DurabilityOf reports what is known about the drive under bucket. It
// returns false for a bucket that is not a local folder: its writes do not
// depend on a drive of this machine. For a folder that does not exist yet
// (see OpenReadOnly) it looks at the nearest folder above it that does.
//
// It only looks. It writes nothing and makes no sync, so it can neither
// make a later write fail nor hide that one did. It asks the system each
// time: use it when a run starts, not for each write.
func DurabilityOf(bucket Bucket) (Durability, bool) {
	switch held := bucket.(type) {
	case *Local:
		return durabilityAt(held.root, held.root), true
	case missingLocal:
		return durabilityAt(held.root, nearestFolder(held.root)), true
	case *subBucket:
		return DurabilityOf(held.parent)
	case readOnlyBucket:
		return DurabilityOf(held.Bucket)
	}
	return Durability{}, false
}

// missingLocal is the empty view of a local folder that does not exist.
type missingLocal struct {
	*Mem
	root string
}

// nearestFolder returns the nearest path above path that exists.
func nearestFolder(path string) string {
	for {
		parent := filepath.Dir(path)
		if _, err := os.Stat(parent); err == nil || parent == path {
			return parent
		}
		path = parent
	}
}

// durabilityAt reports on the bucket at root by looking at folder.
func durabilityAt(root, folder string) Durability {
	report := Durability{Path: root}
	var driveErr, syncErr error
	report.FileSystem, report.Drive, driveErr = drive.KindAt(folder)
	report.Sync, syncErr = syncSupport(folder)
	report.Err = driveErr
	if driveErr == nil {
		report.Err = syncErr
	}
	return report
}

// Warning says in one sentence what a user of the folder may lose, or ""
// when nothing is known to be wrong: a local drive that accepts the sync, or
// on which no commit has tried it yet.
func (report Durability) Warning() string {
	where := report.Path
	if report.FileSystem != "" {
		where += " (" + report.FileSystem + ")"
	}
	var warning string
	switch report.Drive {
	case DriveNetwork:
		warning = where + " is on a network drive: this machine cannot check that the server keeps a finished write, " +
			"so a power loss or a server crash may lose a committed epoch"
	case DriveMemory:
		warning = where + " is kept in memory: everything in it is lost when this machine stops"
	case DriveLocal:
		switch report.Sync {
		case SyncRefused:
			return where + " refuses the sync that makes a commit durable: a power loss may lose a committed epoch"
		case SyncUnknown:
			if report.Err == nil {
				return ""
			}
			warning = where + " could not be checked for the sync that makes a commit durable: " +
				"a power loss may lose a committed epoch"
		}
	default:
		warning = where + " is on a drive of an unknown kind: it may be a network drive, " +
			"and it is not known whether a committed epoch survives a power loss"
	}
	if warning == "" {
		return ""
	}
	if report.Sync == SyncRefused {
		warning += "; its file system also refuses the sync that makes a commit durable"
	}
	if report.Err != nil {
		warning += fmt.Sprintf(" (%v)", report.Err)
	}
	return warning
}

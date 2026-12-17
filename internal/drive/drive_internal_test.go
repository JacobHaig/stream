package drive

import (
	"path/filepath"
	"runtime"
	"testing"
)

func TestDarwinKind(t *testing.T) {
	for _, test := range []struct {
		name         string
		flaggedLocal bool
		want         Kind
	}{
		{"apfs", true, Local},
		{"hfs", true, Local},
		{"exfat", true, Local},
		{"apfs", false, Unknown}, // the name and the flag disagree
		{"nfs", false, Network},
		{"smbfs", false, Network},
		{"webdav", false, Network},
		{"smbfs", true, Network},
		{"tmpfs", true, Memory},
		{"macfuse", true, Unknown}, // FUSE can claim to be local
		{"autofs", false, Unknown},
		{"AppleVirtioFS", false, Unknown},
		{"", true, Unknown},
	} {
		if got := darwinKind(test.name, test.flaggedLocal); got != test.want {
			t.Errorf("darwinKind(%q, %v) = %s, want %s", test.name, test.flaggedLocal, got, test.want)
		}
	}
}

func TestLinuxKind(t *testing.T) {
	for _, test := range []struct {
		magic uint32
		name  string
		want  Kind
	}{
		{0xEF53, "ext4", Local},
		{0x58465342, "xfs", Local},
		{0x9123683E, "btrfs", Local},
		{0x01021994, "tmpfs", Memory},
		{0x6969, "nfs", Network},
		{0xFF534D42, "cifs", Network},
		{0xFE534D42, "smb2", Network},
		{0x01021997, "9p", Network},
		{0x65735546, "fuse", Unknown},
		{0x794C7630, "overlay", Unknown},
		{0x12345678, "type 0x12345678", Unknown},
		{0, "type 0x0", Unknown},
	} {
		name, got := linuxKind(test.magic)
		if name != test.name || got != test.want {
			t.Errorf("linuxKind(%#x) = %q, %s, want %q, %s", test.magic, name, got, test.name, test.want)
		}
	}
}

func TestWindowsKind(t *testing.T) {
	const remote, fixed, removable, ramDisk, cdrom, noRoot = 4, 3, 2, 6, 5, 1
	for _, test := range []struct {
		name       string
		finalPath  string
		driveType  uint32
		fileSystem string
		want       Kind
	}{
		{"a fixed disk", `\\?\C:\data`, fixed, "NTFS", Local},
		{"a USB stick", `\\?\E:\data`, removable, "exFAT", Local},
		{"a volume with no letter", `\\?\Volume{0b1c}\data`, fixed, "ReFS", Local},
		{"a share, or a letter mapped to one", `\\?\UNC\server\share\data`, 0, "NTFS", Network},
		{"a share that keeps its letter", `\\?\Z:\data`, remote, "NTFS", Network},
		{"a RAM disk", `\\?\R:\`, ramDisk, "NTFS", Memory},
		{"a file system from a program", `\\?\X:\data`, fixed, "FUSE-sshfs", Unknown},
		{"no name for the file system", `\\?\C:\data`, fixed, "", Unknown},
		{"a CD drive", `\\?\D:\`, cdrom, "UDF", Unknown},
		{"a root that is not one", `\\?\Q:\`, noRoot, "NTFS", Unknown},
		{"no final path", "", 0, "NTFS", Unknown},
	} {
		if got := windowsKind(test.finalPath, test.driveType, test.fileSystem); got != test.want {
			t.Errorf("%s: windowsKind = %s, want %s", test.name, got, test.want)
		}
	}
}

func TestWindowsVolumeRoot(t *testing.T) {
	for finalPath, want := range map[string]string{
		`\\?\C:\data\lake`:          `C:\`,
		`\\?\C:\`:                   `C:\`,
		`\\?\Volume{0b1c}\data`:     `\\?\Volume{0b1c}\`,
		`\\?\UNC\server\share\data`: "",
		`C:\data`:                   "",
		"":                          "",
	} {
		if got := windowsVolumeRoot(finalPath); got != want {
			t.Errorf("windowsVolumeRoot(%q) = %q, want %q", finalPath, got, want)
		}
	}
}

// TestSystem asks the real system. The folder of a test is on a disk of
// this machine or in memory, but a container's is on an overlay, so the test
// asks only for what holds everywhere, and for more on macOS.
func TestSystem(t *testing.T) {
	fileSystem, kind, err := system(t.TempDir())
	if err != nil || kind == Network || fileSystem == "" {
		t.Errorf("system of a test folder = %q, %s, %v", fileSystem, kind, err)
	}
	if _, kind, err := system(filepath.Join(t.TempDir(), "missing")); err == nil || kind != Unknown {
		t.Errorf("system of a missing folder = %s, %v, want unknown and an error", kind, err)
	}
	if runtime.GOOS != "darwin" {
		return
	}
	if fileSystem, kind, _ := system(t.TempDir()); fileSystem != "apfs" || kind != Local {
		t.Errorf("a test folder is on %q, %s, want apfs, local", fileSystem, kind)
	}
	if fileSystem, kind, _ := system("/dev"); fileSystem != "devfs" || kind != Unknown {
		t.Errorf("/dev is on %q, %s, want devfs, unknown", fileSystem, kind)
	}
}

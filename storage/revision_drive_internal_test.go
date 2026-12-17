package storage

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/uhstray-io/stream/internal/drive"
)

// putOnDrive makes every folder of the test look as if it were on a drive of
// the given kind.
func putOnDrive(t *testing.T, kind drive.Kind) {
	t.Helper()
	was := drive.KindAt
	drive.KindAt = func(string) (string, drive.Kind, error) { return "testfs", kind, nil }
	t.Cleanup(func() { drive.KindAt = was })
}

// TestRevisionsByDrive: a folder's times are believed on a local drive and
// on one of an unknown kind, as before, and never on a network drive.
func TestRevisionsByDrive(t *testing.T) {
	for _, test := range []struct {
		kind  drive.Kind
		token bool
	}{{drive.Local, true}, {drive.Memory, true}, {drive.Unknown, true}, {drive.Network, false}} {
		t.Run(string(test.kind), func(t *testing.T) {
			shortGuard(t)
			bucket, through := partitioned(t)
			settle()
			putOnDrive(t, test.kind)
			if got := revisionOf(t, bucket, ""); (got != "") != test.token {
				t.Errorf("Revision = %q, want a token: %v", got, test.token)
			}
			if got := belowOf(t, bucket, through, ""); (got != "") != test.token {
				t.Errorf("RevisionBelow = %q, want a token: %v", got, test.token)
			}
		})
	}
}

// TestRevisionsWithANetworkFolderInside: a local root can hold the mount
// point of a share. Only a token that covers the share is withheld.
func TestRevisionsWithANetworkFolderInside(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go does not walk into a mount point on Windows")
	}
	shortGuard(t)
	bucket, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writeKey(t, bucket, "a/one.jsonl")
	writeKey(t, bucket, "share/two.jsonl")
	settle()
	wasDrive, wasDevice := drive.KindAt, drive.DeviceOf
	t.Cleanup(func() { drive.KindAt, drive.DeviceOf = wasDrive, wasDevice })
	drive.KindAt = func(path string) (string, drive.Kind, error) {
		if filepath.Base(path) == "share" {
			return "nfs", drive.Network, nil
		}
		return "apfs", drive.Local, nil
	}
	drive.DeviceOf = func(info os.FileInfo) (uint64, bool) {
		if info.Name() == "share" {
			return 2, true
		}
		return 1, true
	}
	if got := revisionOf(t, bucket, ""); got != "" {
		t.Errorf("Revision over a network folder = %q, want none", got)
	}
	if got := belowOf(t, bucket, "a0", ""); got == "" {
		t.Error("RevisionBelow of the local part gave no token")
	}
	if got := belowOf(t, bucket, "share0", ""); got != "" {
		t.Errorf("RevisionBelow over a network folder = %q, want none", got)
	}
}

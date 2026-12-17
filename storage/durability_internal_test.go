package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/uhstray-io/stream/internal/drive"
)

// TestDurabilityOf checks the report of a real folder, and which buckets
// have one.
func TestDurabilityOf(t *testing.T) {
	putOnDrive(t, DriveLocal)
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sub, err := Sub(local, "orders")
	if err != nil {
		t.Fatal(err)
	}
	for name, bucket := range map[string]Bucket{"local": local, "sub": sub, "read-only view": readOnlyBucket{local}} {
		report, isLocal := DurabilityOf(bucket)
		if !isLocal || report.Path != local.Root() || report.Drive != DriveLocal || report.FileSystem != "testfs" {
			t.Errorf("%s: DurabilityOf = %+v, %v", name, report, isLocal)
		}
		if report.Sync == SyncRefused || report.Err != nil || report.Warning() != "" {
			t.Errorf("%s: sync %s, %v, warning %q, want no refusal and no warning", name, report.Sync, report.Err, report.Warning())
		}
	}
	if _, isLocal := DurabilityOf(NewMem()); isLocal {
		t.Error("an in-memory bucket has a report, want none")
	}
}

// TestDurabilityOfAMissingFolder: asking about a folder that a run has yet
// to create answers for the drive it will be on, and does not create it.
func TestDurabilityOfAMissingFolder(t *testing.T) {
	parent := t.TempDir()
	was := drive.KindAt
	t.Cleanup(func() { drive.KindAt = was })
	drive.KindAt = func(path string) (string, Drive, error) {
		if path != parent {
			t.Errorf("looked at %s, want %s", path, parent)
		}
		return "nfs", DriveNetwork, nil
	}
	root := filepath.Join(parent, "lake", "orders")
	bucket, err := OpenReadOnly(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	report, isLocal := DurabilityOf(bucket)
	if !isLocal || report.Path != root || report.Drive != DriveNetwork || report.Err != nil {
		t.Errorf("DurabilityOf = %+v, %v", report, isLocal)
	}
	if _, err := os.Stat(filepath.Dir(root)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the folder was created: %v", err)
	}
}

// onFakeDevice gives every local bucket on the test's drive a device whose
// barriers and flushes are answered by call.
func onFakeDevice(t *testing.T, call func(full bool) error) *device {
	t.Helper()
	if !deviceSyncs {
		t.Skip("no device syncs on this system")
	}
	info, err := os.Stat(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	number, _ := drive.DeviceOf(info)
	actual := deviceFor(number)
	fake := newDevice()
	fake.call = func(_ string, full bool) error { return call(full) }
	put := func(dev *device) {
		devices.Lock()
		defer devices.Unlock()
		devices.m[number] = dev
	}
	put(fake)
	t.Cleanup(func() { put(actual) })
	return fake
}

// TestDurabilityOfMakesNoSync: a report must not touch the drive. A sync of
// its own that failed for a passing reason would mark the device as failed
// for every later write, and one that met a real error could be the only
// call the system tells about it.
func TestDurabilityOfMakesNoSync(t *testing.T) {
	passing := true
	fake := onFakeDevice(t, func(bool) error {
		if passing {
			return syscall.EMFILE
		}
		return nil
	})
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	before := LocalSyncStats()
	report, _ := DurabilityOf(local)
	if cost := LocalSyncStats().Sub(before); cost != (SyncStats{}) || fake.rounds() != 0 {
		t.Errorf("the report made %d rounds and %+v, want none", fake.rounds(), cost)
	}
	if report.Sync != SyncUnknown || report.Err != nil {
		t.Errorf("before any commit: sync %s, %v, want unknown and no error", report.Sync, report.Err)
	}

	passing = false
	group := NewSyncGroup()
	if err := local.Put(group.Ordered(t.Context()), "a", strings.NewReader("x")); err != nil {
		t.Errorf("a write after the report = %v", err)
	}
	if err := group.Flush(t.Context()); err != nil {
		t.Errorf("a flush after the report = %v", err)
	}
	if report, _ := DurabilityOf(local); report.Sync != SyncAccepted {
		t.Errorf("after a commit: sync %s, want accepted", report.Sync)
	}
}

// TestDurabilityOfReportsWhatCommitsFound: the report repeats what the
// device's own flushes met, and asking neither clears nor hides a failure.
func TestDurabilityOfReportsWhatCommitsFound(t *testing.T) {
	var fake *device
	answer := error(nil)
	fake = onFakeDevice(t, func(full bool) error {
		fake.refusesFull.Store(full)
		return answer
	})
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	group := NewSyncGroup()
	write := func() error {
		if err := local.Put(group.Deferred(t.Context()), "a", strings.NewReader("x")); err != nil {
			return err
		}
		return group.Flush(t.Context())
	}
	if err := write(); err != nil {
		t.Fatal(err)
	}
	if report, _ := DurabilityOf(local); report.Sync != SyncRefused || report.Err != nil {
		t.Errorf("after a refused flush: sync %s, %v", report.Sync, report.Err)
	}

	answer = syscall.EIO
	if err := write(); !errors.Is(err, ErrSyncFailed) {
		t.Fatalf("a commit whose flush fails = %v, want %v", err, ErrSyncFailed)
	}
	answer = nil
	for range 2 {
		if report, _ := DurabilityOf(local); report.Sync != SyncUnknown || !errors.Is(report.Err, syscall.EIO) {
			t.Errorf("after a failed flush: sync %s, %v", report.Sync, report.Err)
		}
	}
	if err := write(); !errors.Is(err, ErrSyncFailed) {
		t.Errorf("a commit after the report = %v, want %v still", err, ErrSyncFailed)
	}
}

// TestDurabilityOfARemovedFolder: nothing is known, and the error says why.
func TestDurabilityOfARemovedFolder(t *testing.T) {
	gone, err := NewLocal(filepath.Join(t.TempDir(), "gone"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(gone.Root()); err != nil {
		t.Fatal(err)
	}
	report, _ := DurabilityOf(gone)
	if report.Sync != SyncUnknown || report.Drive != DriveUnknown || !errors.Is(report.Err, os.ErrNotExist) {
		t.Errorf("report of a removed folder = %+v, want unknown with the error", report)
	}
}

func TestDurabilityWarning(t *testing.T) {
	for _, test := range []struct {
		name   string
		report Durability
		want   []string // parts of the warning; none: no warning
	}{
		{"local", Durability{Drive: DriveLocal, Sync: SyncAccepted}, nil},
		{"local, refused", Durability{Drive: DriveLocal, Sync: SyncRefused},
			[]string{"/lake (testfs)", "refuses the sync", "power loss"}},
		{"local, no commit yet", Durability{Drive: DriveLocal, Sync: SyncUnknown}, nil},
		{"local, not checked", Durability{Drive: DriveLocal, Sync: SyncUnknown, Err: os.ErrPermission},
			[]string{"could not be checked", "permission denied"}},
		{"network", Durability{Drive: DriveNetwork, Sync: SyncAccepted},
			[]string{"/lake (testfs)", "network drive", "cannot check", "may lose a committed epoch"}},
		{"network, refused", Durability{Drive: DriveNetwork, Sync: SyncRefused},
			[]string{"network drive", "also refuses the sync"}},
		{"memory", Durability{Drive: DriveMemory, Sync: SyncAccepted}, []string{"kept in memory", "lost"}},
		{"unknown", Durability{Drive: DriveUnknown, Sync: SyncAccepted},
			[]string{"unknown kind", "may be a network drive", "not known"}},
		{"the zero value", Durability{}, []string{"unknown kind"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.report.Path, test.report.FileSystem = "/lake", "testfs"
			got := test.report.Warning()
			if len(test.want) == 0 && got != "" {
				t.Errorf("warning %q, want none", got)
			}
			for _, part := range test.want {
				if !strings.Contains(got, part) {
					t.Errorf("warning %q does not say %q", got, part)
				}
			}
		})
	}
}

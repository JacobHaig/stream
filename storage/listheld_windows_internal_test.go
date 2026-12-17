//go:build windows

package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"unsafe"
)

// holdExclusive opens path, a file or a folder, with no sharing at all, as
// a writer that wants the name to itself does. It returns the release.
func holdExclusive(t *testing.T, path string) func() {
	t.Helper()
	name, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := syscall.CreateFile(name, syscall.GENERIC_READ, 0, nil, syscall.OPEN_EXISTING,
		syscall.FILE_ATTRIBUTE_NORMAL|syscall.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatalf("hold %s: %v", path, err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			syscall.CloseHandle(handle)
		}
	}
	t.Cleanup(release)
	return release
}

func listKeys(t *testing.T, bucket Bucket, prefix string) ([]string, error) {
	t.Helper()
	var keys []string
	for info, err := range bucket.List(context.Background(), prefix) {
		if err != nil {
			return keys, err
		}
		keys = append(keys, info.Key)
	}
	return keys, nil
}

// TestListWaitsOutAHeldFolder holds a folder of the bucket with no sharing,
// so that Windows refuses to read it with a sharing violation, and lets it
// go on the listing's first retry. The listing must then see every object.
func TestListWaitsOutAHeldFolder(t *testing.T) {
	bucket, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"landing/a.json", "landing/b.json", "other.json"} {
		if err := bucket.Put(t.Context(), key, strings.NewReader("{}")); err != nil {
			t.Fatal(err)
		}
	}
	release := holdExclusive(t, filepath.Join(bucket.Root(), "landing"))
	if _, err := os.ReadDir(filepath.Join(bucket.Root(), "landing")); !errors.Is(err, errorSharingViolation) {
		t.Fatalf("reading the held folder: %v, want a sharing violation; the test holds nothing", err)
	}

	pauses := 0
	was := dirRetryPause
	dirRetryPause = func(attempt int) {
		pauses++
		release()
		was(attempt)
	}
	t.Cleanup(func() { dirRetryPause = was })

	keys, err := listKeys(t, bucket, "")
	if err != nil {
		t.Fatalf("list while a folder was held: %v", err)
	}
	if want := []string{"landing/a.json", "landing/b.json", "other.json"}; !slices.Equal(keys, want) {
		t.Fatalf("listed %v, want %v", keys, want)
	}
	if pauses == 0 {
		t.Fatal("the listing never waited, so it never met the held folder")
	}
}

// TestListGivesUpOnAFolderHeldForGood keeps the folder held: the listing
// retries for a bounded time, then reports the sharing violation rather
// than calling the folder empty.
func TestListGivesUpOnAFolderHeldForGood(t *testing.T) {
	bucket, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(t.Context(), "landing/a.json", strings.NewReader("{}")); err != nil {
		t.Fatal(err)
	}
	holdExclusive(t, filepath.Join(bucket.Root(), "landing"))
	if _, err := listKeys(t, bucket, "landing/"); !errors.Is(err, errorSharingViolation) {
		t.Fatalf("list of a folder held for good: %v, want the sharing violation", err)
	}
}

// TestListFromNeverMeetsAHeldFolderItSkips keeps a folder held that sorts
// below the boundary. A full listing gives up on it; a ranged one has no
// reason to open it, and must neither fail nor wait.
func TestListFromNeverMeetsAHeldFolderItSkips(t *testing.T) {
	bucket, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"day=01/a.json", "day=02/a.json"} {
		if err := bucket.Put(t.Context(), key, strings.NewReader("{}")); err != nil {
			t.Fatal(err)
		}
	}
	holdExclusive(t, filepath.Join(bucket.Root(), "day=01"))
	was := dirRetryPause
	dirRetryPause = func(int) { t.Error("the listing waited for a folder it skips") }
	t.Cleanup(func() { dirRetryPause = was })
	var keys []string
	for info, err := range ListFrom(t.Context(), bucket, "", "day=010") {
		if err != nil {
			t.Fatalf("list past a held folder: %v", err)
		}
		keys = append(keys, info.Key)
	}
	if !slices.Equal(keys, []string{"day=02/a.json"}) {
		t.Fatalf("listed %v, want day=02/a.json alone", keys)
	}
}

// TestListReadsPastAHeldFile holds a file, not a folder, with no sharing.
// Reading its folder and its attributes needs no access the holder denies,
// so the listing sees it at once.
func TestListReadsPastAHeldFile(t *testing.T) {
	bucket, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(t.Context(), "landing/a.json", strings.NewReader("{}")); err != nil {
		t.Fatal(err)
	}
	holdExclusive(t, filepath.Join(bucket.Root(), "landing", "a.json"))
	keys, err := listKeys(t, bucket, "")
	if err != nil || !slices.Equal(keys, []string{"landing/a.json"}) {
		t.Fatalf("list past a held file: %v, %v", keys, err)
	}
}

// holdDeletePending marks the file at path for deletion and keeps it open,
// as Delete does for a moment: until the handle closes, the name is still
// there and every open of it, a stat included, is refused with "access
// denied". It returns the close, after which the file is gone.
func holdDeletePending(t *testing.T, path string) func() {
	t.Helper()
	handle, err := createFile(path, deleteAccess|syscall.SYNCHRONIZE)
	if err != nil {
		t.Fatalf("open %s for delete: %v", path, err)
	}
	const fileDispositionInfo = 4
	deleteFile := uint32(1) // FILE_DISPOSITION_INFO.DeleteFile, padded
	result, _, callErr := procSetFileInformationByHandle.Call(uintptr(handle), fileDispositionInfo,
		uintptr(unsafe.Pointer(&deleteFile)), 1)
	if result == 0 {
		syscall.CloseHandle(handle)
		t.Fatalf("mark %s for delete: %v", path, callErr)
	}
	closed := false
	release := func() {
		if !closed {
			closed = true
			syscall.CloseHandle(handle)
		}
	}
	t.Cleanup(release)
	return release
}

// TestListSkipsAFileBeingDeleted lists a folder while a file in it is
// being deleted. Its stat is refused until the delete finishes; the listing
// must wait for that and then leave the file out, not fail. A Delete
// running beside a List does this under load.
func TestListSkipsAFileBeingDeleted(t *testing.T) {
	bucket, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"mix/0/going", "mix/0/staying"} {
		if err := bucket.Put(t.Context(), key, strings.NewReader("{}")); err != nil {
			t.Fatal(err)
		}
	}
	going := filepath.Join(bucket.Root(), "mix", "0", "going")
	finish := holdDeletePending(t, going)
	if _, err := os.Stat(going); !errors.Is(err, errorAccessDenied) {
		t.Fatalf("stat of the file being deleted: %v, want access denied; the test deletes nothing", err)
	}

	was := dirRetryPause
	dirRetryPause = func(attempt int) {
		finish()
		was(attempt)
	}
	t.Cleanup(func() { dirRetryPause = was })

	keys, err := listKeys(t, bucket, "mix/")
	if err != nil {
		t.Fatalf("list while a file was being deleted: %v", err)
	}
	if want := []string{"mix/0/staying"}; !slices.Equal(keys, want) {
		t.Fatalf("listed %v, want %v", keys, want)
	}
}

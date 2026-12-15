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

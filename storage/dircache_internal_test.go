package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// settleDir puts the modification time of dir in the past, as if its last
// change were long ago, so that the cache may keep its entries.
func settleDir(t *testing.T, dir string) {
	t.Helper()
	past := time.Now().Add(-time.Hour)
	if err := os.Chtimes(dir, past, past); err != nil {
		t.Fatal(err)
	}
}

func forgetCachedDirs(t *testing.T) {
	t.Helper()
	dirCache.lock.Lock()
	dirCache.dirs = nil
	dirCache.lock.Unlock()
	t.Cleanup(func() {
		dirCache.lock.Lock()
		dirCache.dirs = nil
		dirCache.lock.Unlock()
	})
}

func listedKeys(t *testing.T, bucket *Local, prefix string) []string {
	t.Helper()
	var keys []string
	for info, err := range bucket.List(t.Context(), prefix) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	return keys
}

// A bucket with one folder per pipeline, more folders than largeDir, as a
// service's checkpoints are.
func manyFolders(t *testing.T) *Local {
	t.Helper()
	bucket, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for index := range largeDir + 10 {
		folder := filepath.Join(bucket.Root(), fmt.Sprintf("p%06d", index), "commits")
		if err := os.MkdirAll(folder, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(folder, "0001.json"), []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	settleDir(t, bucket.Root())
	return bucket
}

// Listing below one folder of a large directory gives what a fresh read
// gives, both the first time and from the cache.
func TestLargeDirectoryListsFromCache(t *testing.T) {
	forgetCachedDirs(t)
	bucket := manyFolders(t)
	want := []string{"p000123/commits/0001.json"}
	for _, prefix := range []string{"p000123/", "p000123/commits/", "p000123/co", "p000123"} {
		if got := listedKeys(t, bucket, prefix); !slices.Equal(got, want) {
			t.Errorf("List(%q) = %v, want %v", prefix, got, want)
		}
	}
	dirCache.lock.Lock()
	_, cached := dirCache.dirs[bucket.Root()]
	dirCache.lock.Unlock()
	if !cached {
		t.Fatal("the large root was not cached")
	}
	// A prefix that is part of a name matches several folders, in order.
	got := listedKeys(t, bucket, "p00100")
	if len(got) != 10 || !slices.IsSorted(got) || !strings.HasPrefix(got[0], "p001000/") {
		t.Errorf("List(p00100) = %v, want the 10 folders p001000 to p001009", got)
	}
	if all := listedKeys(t, bucket, ""); len(all) != largeDir+10 {
		t.Errorf("List of everything found %d keys, want %d", len(all), largeDir+10)
	}
}

// A folder added or removed after the entries were cached is seen: the
// directory's modification time moves, and the cache is not used.
func TestLargeDirectoryCacheSeesChanges(t *testing.T) {
	forgetCachedDirs(t)
	bucket := manyFolders(t)
	if got := listedKeys(t, bucket, "zzz/"); len(got) != 0 {
		t.Fatalf("List(zzz/) = %v before it exists", got)
	}
	if err := bucket.Put(t.Context(), "zzz/0001.json", strings.NewReader("{}")); err != nil {
		t.Fatal(err)
	}
	if got := listedKeys(t, bucket, "zzz/"); !slices.Equal(got, []string{"zzz/0001.json"}) {
		t.Errorf("a folder added after caching is missing: List(zzz/) = %v", got)
	}
	settleDir(t, bucket.Root())
	listedKeys(t, bucket, "p000001/") // cache the root again
	if err := os.RemoveAll(filepath.Join(bucket.Root(), "p000001")); err != nil {
		t.Fatal(err)
	}
	if got := listedKeys(t, bucket, "p000001/"); len(got) != 0 {
		t.Errorf("a removed folder is still listed: %v", got)
	}
}

// A directory that changed within revisionGuard is not cached: a change
// in the same tick of the file system's clock could keep its time.
func TestRecentlyChangedDirectoryIsNotCached(t *testing.T) {
	forgetCachedDirs(t)
	bucket := manyFolders(t)
	now := time.Now()
	if err := os.Chtimes(bucket.Root(), now, now); err != nil {
		t.Fatal(err)
	}
	listedKeys(t, bucket, "p000001/")
	dirCache.lock.Lock()
	_, cached := dirCache.dirs[bucket.Root()]
	dirCache.lock.Unlock()
	if cached {
		t.Error("a directory that just changed was cached")
	}
}

// matchingEntries keeps exactly the entries the walk's filter keeps.
func TestMatchingEntriesAgreesWithTheFilter(t *testing.T) {
	names := []string{"a", "ab", "abc/", "abd/", "b/", "b.json", "ba/", "c"}
	var sorted []walkEntry
	for _, name := range names {
		sorted = append(sorted, walkEntry{name: strings.TrimSuffix(name, "/"), sortKey: name, isDir: strings.HasSuffix(name, "/")})
	}
	slices.SortFunc(sorted, func(left, right walkEntry) int { return strings.Compare(left.sortKey, right.sortKey) })
	for _, rest := range []string{"", "a", "ab", "abc", "abc/", "abc/x", "abc/x/y", "b", "b/", "b/c", "ba", "c", "d", "abd/q"} {
		var want []string
		for _, entry := range sorted {
			if strings.HasPrefix(entry.sortKey, rest) || entry.isDir && strings.HasPrefix(rest, entry.sortKey) {
				want = append(want, entry.sortKey)
			}
		}
		var got []string
		for _, entry := range matchingEntries(sorted, rest) {
			got = append(got, entry.sortKey)
		}
		if !slices.Equal(got, want) {
			t.Errorf("rest %q: got %v, want %v", rest, got, want)
		}
	}
}

// A folder added just after the directory was read, by a process that then
// stalls past revisionGuard before it looks at the directory's time, is
// not hidden by the cache. The time the stalled process reads is the
// added folder's, now old enough to trust, but the entries it holds were
// read before that folder came.
func TestFolderAddedDuringTheReadIsNotHidden(t *testing.T) {
	forgetCachedDirs(t)
	was := revisionGuard
	revisionGuard = 20 * time.Millisecond
	t.Cleanup(func() { revisionGuard = was })
	bucket := manyFolders(t)
	stalled := false
	read := readDir
	readDir = func(dir string) ([]os.DirEntry, error) {
		entries, err := read(dir)
		if dir == bucket.Root() && !stalled {
			stalled = true
			if err := os.Mkdir(filepath.Join(dir, "late"), 0o755); err != nil {
				t.Fatal(err)
			}
			time.Sleep(5 * revisionGuard)
		}
		return entries, err
	}
	t.Cleanup(func() { readDir = read })
	listedKeys(t, bucket, "p000001/")
	if err := os.WriteFile(filepath.Join(bucket.Root(), "late", "0001.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := listedKeys(t, bucket, "late/"); !slices.Equal(got, []string{"late/0001.json"}) {
		t.Errorf("a folder added during the read is hidden: List(late/) = %v", got)
	}
}

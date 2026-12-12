package storage_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// A ranged listing is worth having only if the keys it skips cost nothing.
// A local listing's cost is one os.Stat a file, which the package calls
// directly, so there is no counter to read: the honest observable is the
// time. The margin is large on purpose -- the skipped folder holds
// thousands of files and the listed one holds a handful -- so the test says
// "the stats did not happen" and not "the machine was quick today".
func TestLocalListFromSkipsTheStats(t *testing.T) {
	const skipped, listed = 4000, 4
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "old"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "new"), 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range skipped {
		name := filepath.Join(root, "old", strconv.Itoa(1000000+i))
		if err := os.WriteFile(name, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for i := range listed {
		name := filepath.Join(root, "new", strconv.Itoa(i))
		if err := os.WriteFile(name, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	bucket, err := storage.NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	count := func(after string) (int, time.Duration) {
		started := time.Now()
		found := 0
		for _, err := range storage.ListFrom(t.Context(), bucket, "", after) {
			if err != nil {
				t.Fatal(err)
			}
			found++
		}
		return found, time.Since(started)
	}
	if got, _ := count(""); got != skipped+listed {
		t.Fatalf("a full listing found %d objects, want %d", got, skipped+listed)
	}
	// Warm whatever the file system caches, so the comparison is between
	// two warm walks and not between a cold one and a warm one.
	whole, _ := count("")
	_, wholeTook := count("")
	// "new/" sorts below "old/", so the boundary names the end of "new/"
	// and the listing is the whole of "old/".
	ranged, rangedTook := count("new/\xff")
	if ranged != skipped {
		t.Fatalf("ListFrom found %d objects, want the %d under old/", ranged, skipped)
	}
	// The other way round: skip the big folder, keep the small one.
	fewer, fewerTook := count("old/\xff")
	if fewer != 0 {
		t.Fatalf("ListFrom past old/ found %d objects, want 0", fewer)
	}
	t.Logf("%d objects: whole %v, from new/ %v (%d), past old/ %v (%d)",
		whole, wholeTook, rangedTook, ranged, fewerTook, fewer)
	if fewerTook*10 > wholeTook {
		t.Errorf("skipping %d of %d files took %v against %v for the whole listing: the stats were not skipped",
			skipped, skipped+listed, fewerTook, wholeTook)
	}
}

// Sub translates the boundary as well as the prefix, or a caller that lists
// a view from a key would get objects it has already dealt with.
func TestSubListFrom(t *testing.T) {
	parent := storage.NewMem()
	for _, key := range []string{"other/z", "root/a", "root/b", "root/c", "rootx/a"} {
		if err := parent.Put(t.Context(), key, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	view, err := storage.Sub(parent, "root")
	if err != nil {
		t.Fatal(err)
	}
	keys := func(after string) []string {
		var out []string
		for info, err := range storage.ListFrom(t.Context(), view, "", after) {
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, info.Key)
		}
		return out
	}
	if got := strings.Join(keys(""), ","); got != "a,b,c" {
		t.Errorf("no boundary: got %q, want \"a,b,c\"", got)
	}
	if got := strings.Join(keys("a"), ","); got != "b,c" {
		t.Errorf("after \"a\": got %q, want \"b,c\"", got)
	}
	if got := keys("c"); len(got) != 0 {
		t.Errorf("after \"c\": got %q, want none", got)
	}
}

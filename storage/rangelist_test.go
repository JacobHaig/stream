package storage_test

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// A ranged listing is worth having only if the keys it skips cost nothing.
// The folders here refuse exactly the call that must not be made, so a
// listing that made it fails instead of merely taking longer.
func TestLocalListFromTouchesNothingItSkips(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs folder permissions that the file system enforces")
	}
	root := t.TempDir()
	bucket, err := storage.NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"day=01/a", "day=01/b", "day=02/a"} {
		if err := bucket.Put(t.Context(), key, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
	}
	finished := filepath.Join(root, "day=01")
	t.Cleanup(func() { os.Chmod(finished, 0o755) })
	for _, testCase := range []struct {
		name  string
		mode  os.FileMode
		after string
	}{
		// A folder below the boundary may not be opened at all.
		{"a folder cut off whole", 0, "day=010"},
		// The boundary falls inside this one, so its names are read. They
		// can be, but a stat of any file in it is refused.
		{"the files of a folder that holds the boundary", 0o444, "day=01/b"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if err := os.Chmod(finished, testCase.mode); err != nil {
				t.Fatal(err)
			}
			refused := false
			for _, err := range bucket.List(t.Context(), "") {
				refused = refused || err != nil
			}
			if !refused {
				t.Fatal("a full listing was not refused, so this proves nothing")
			}
			var keys []string
			for info, err := range storage.ListFrom(t.Context(), bucket, "", testCase.after) {
				if err != nil {
					t.Fatalf("the listing touched what it skips: %v", err)
				}
				keys = append(keys, info.Key)
			}
			if len(keys) != 1 || keys[0] != "day=02/a" {
				t.Errorf("listed %q, want day=02/a alone", keys)
			}
		})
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

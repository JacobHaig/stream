package storage_test

import (
	"os"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/storage"
)

// TestListFailsWhenTheRootIsGone: opening a local bucket creates its root
// and nothing prunes it, so a root that has vanished means something
// removed it. Listing used to report an empty folder, and a caller that
// acts on empty (a full refresh that drops a table, a source that reports
// no backlog) would act on a lie.
func TestListFailsWhenTheRootIsGone(t *testing.T) {
	dir := t.TempDir() + "/bucket"
	bucket, err := storage.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := bucket.Put(t.Context(), "k", strings.NewReader("v")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	objects := 0
	var got error
	for _, err := range bucket.List(t.Context(), "") {
		objects++
		got = err
	}
	if got == nil {
		t.Fatalf("List of a bucket whose root is gone yielded %d objects and no error", objects)
	}
}

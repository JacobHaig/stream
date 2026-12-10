package storage

import (
	"strings"
	"testing"
	"time"
)

// shortGuard shrinks the window in which a directory's modification time is
// too fresh to trust, so a test does not have to wait seconds for it.
func shortGuard(t *testing.T) {
	t.Helper()
	was := revisionGuard
	revisionGuard = 20 * time.Millisecond
	t.Cleanup(func() { revisionGuard = was })
}

// settle waits out the guard, so that the next Revision call trusts what it
// reads.
func settle() { time.Sleep(60 * time.Millisecond) }

func revisionOf(t *testing.T, b Bucket, prev string) string {
	t.Helper()
	rev, err := Revision(t.Context(), b, "", prev)
	if err != nil {
		t.Fatal(err)
	}
	return rev
}

func writeKey(t *testing.T, b Bucket, key string) {
	t.Helper()
	if err := b.Put(t.Context(), key, strings.NewReader("x\n")); err != nil {
		t.Fatal(err)
	}
}

// TestRevisionHoldsWhileTheBucketDoes is the promise callers rely on: a
// token taken twice over an unchanged bucket is the same token, with or
// without the earlier one to go on.
func TestRevisionHoldsWhileTheBucketDoes(t *testing.T) {
	shortGuard(t)
	b, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a.jsonl", "b.jsonl", "sub/c.jsonl", "sub/deep/d.jsonl"} {
		writeKey(t, b, key)
	}
	settle()
	first := revisionOf(t, b, "")
	if first == "" {
		t.Fatal("no token for a settled folder")
	}
	if got := revisionOf(t, b, first); got != first {
		t.Errorf("token with the earlier one to go on = %q, want %q", got, first)
	}
	if got := revisionOf(t, b, ""); got != first {
		t.Errorf("token read again from scratch = %q, want %q", got, first)
	}
	if got := revisionOf(t, b, "not a token"); got != first {
		t.Errorf("token after a meaningless earlier one = %q, want %q", got, first)
	}
}

// TestRevisionMovesWhenKeysDo covers every way the set of keys can change.
// Each case must move the token, whether or not the caller offers the
// earlier one, because a caller that sees the old token skips its listing.
func TestRevisionMovesWhenKeysDo(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, b Bucket)
	}{
		{"a new file", func(t *testing.T, b Bucket) { writeKey(t, b, "new.jsonl") }},
		{"a new file in a subfolder", func(t *testing.T, b Bucket) { writeKey(t, b, "sub/new.jsonl") }},
		{"a new subfolder", func(t *testing.T, b Bucket) { writeKey(t, b, "fresh/new.jsonl") }},
		{"a deleted file", func(t *testing.T, b Bucket) {
			if err := b.Delete(t.Context(), "a.jsonl"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortGuard(t)
			b, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			writeKey(t, b, "a.jsonl")
			writeKey(t, b, "sub/b.jsonl")
			settle()
			before := revisionOf(t, b, "")
			tc.change(t, b)
			settle()
			if got := revisionOf(t, b, before); got == before {
				t.Errorf("the token did not move after %s", tc.name)
			}
			if got := revisionOf(t, b, ""); got == before {
				t.Errorf("the token read from scratch did not move after %s", tc.name)
			}
		})
	}
}

// TestRevisionIsEmptyWhileTooFresh checks the guard: a folder stamped a
// moment ago could take another change under the same stamp, so there is no
// token to stand behind until the stamp has aged.
func TestRevisionIsEmptyWhileTooFresh(t *testing.T) {
	// A whole second, so that a slow machine cannot make "just now" old
	// enough between the write and the call.
	was := revisionGuard
	revisionGuard = time.Second
	t.Cleanup(func() { revisionGuard = was })

	b, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writeKey(t, b, "a.jsonl")
	if got := revisionOf(t, b, ""); got != "" {
		t.Errorf("token %q for a folder that changed just now, want none", got)
	}
	time.Sleep(revisionGuard + 200*time.Millisecond)
	if got := revisionOf(t, b, ""); got == "" {
		t.Error("still no token once the folder has settled")
	}
}

// TestRevisionOfAPrefixedView checks that a view of a bucket (mem:// URLs
// are one) answers from the bucket underneath.
func TestRevisionOfAPrefixedView(t *testing.T) {
	shortGuard(t)
	root, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	view, err := Sub(root, "landing/orders")
	if err != nil {
		t.Fatal(err)
	}
	writeKey(t, view, "a.jsonl")
	settle()
	before := revisionOf(t, view, "")
	if before == "" {
		t.Fatal("no token for a settled view")
	}
	writeKey(t, view, "b.jsonl")
	settle()
	if got := revisionOf(t, view, before); got == before {
		t.Error("the view's token did not move after a new file")
	}
}

// TestRevisionIsEmptyWithoutTheCapability checks what callers get from a
// backend that has no cheap check: nothing, so they list.
func TestRevisionIsEmptyWithoutTheCapability(t *testing.T) {
	if got := revisionOf(t, NewMem(), ""); got != "" {
		t.Errorf("token %q from a backend with no cheap check, want none", got)
	}
}

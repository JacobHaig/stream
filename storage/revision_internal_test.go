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
	if got, err := RevisionBelow(t.Context(), NewMem(), "a", ""); err != nil || got != "" {
		t.Errorf("range token %q, %v from a backend with no cheap check, want none", got, err)
	}
}

func belowOf(t *testing.T, bucket Bucket, through, prev string) string {
	t.Helper()
	token, err := RevisionBelow(t.Context(), bucket, through, prev)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

// partitioned is the layout a seal is for: a folder per day, the last one
// still being written. The boundary is the end of the last finished day.
func partitioned(t *testing.T) (Bucket, string) {
	t.Helper()
	bucket, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"day=01/a.jsonl", "day=01/b.jsonl", "day=02/a.jsonl", "day=03/a.jsonl"} {
		writeKey(t, bucket, key)
	}
	return bucket, "day=02/a.jsonl"
}

// TestRevisionBelowIgnoresWhatIsAboveIt is the whole point: the folder a
// writer is filling must not move the token, or a check would never be
// able to skip the folders that are finished with.
func TestRevisionBelowIgnoresWhatIsAboveIt(t *testing.T) {
	shortGuard(t)
	bucket, boundary := partitioned(t)
	settle()
	before := belowOf(t, bucket, boundary, "")
	if before == "" {
		t.Fatal("no range token for a settled folder")
	}
	for _, key := range []string{"day=03/b.jsonl", "day=03/c.jsonl", "day=03/deep/c.jsonl"} {
		writeKey(t, bucket, key)
		settle()
		if got := belowOf(t, bucket, boundary, before); got != before {
			t.Errorf("%s moved the token for everything at or below %q", key, boundary)
		}
	}
}

// TestRevisionBelowMovesForANewTopFolder is the price of covering a
// folder that does not exist yet. A new folder arrives as an entry in the
// root, and the root's modification time is all there is to see it by, so
// a folder created above the boundary moves the token as surely as one
// created below it. The caller then lists once and seals again, which
// costs a listing the day a partition is created and nothing in between.
func TestRevisionBelowMovesForANewTopFolder(t *testing.T) {
	shortGuard(t)
	bucket, boundary := partitioned(t)
	settle()
	before := belowOf(t, bucket, boundary, "")
	writeKey(t, bucket, "day=04/a.jsonl")
	settle()
	if got := belowOf(t, bucket, boundary, before); got == before {
		t.Error("a new top-level folder left the token alone; a folder below the boundary would then be invisible")
	}
}

// TestRevisionBelowMovesForEveryWayAFileCanAppearUnderIt. Each case is a
// file whose key sorts at or below the boundary, which is precisely what a
// listing that starts after the boundary cannot see. If any of these left
// the token alone, that file would never be read.
func TestRevisionBelowMovesForEveryWayAFileCanAppearUnderIt(t *testing.T) {
	for _, testCase := range []struct {
		name string
		key  string
	}{
		{"beside files already there", "day=01/aa.jsonl"},
		{"in a folder that is new", "day=00/a.jsonl"},
		{"in a folder between two that are there", "day=01x/a.jsonl"},
		{"deeper inside a folder that is there", "day=01/deep/a.jsonl"},
		{"straight in the root", "a.jsonl"},
		{"at the boundary itself", "day=02/a.jsonl"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			shortGuard(t)
			bucket, boundary := partitioned(t)
			if testCase.key > boundary {
				t.Fatalf("key %q is above the boundary %q: the case proves nothing", testCase.key, boundary)
			}
			settle()
			before := belowOf(t, bucket, boundary, "")
			writeKey(t, bucket, testCase.key)
			settle()
			if got := belowOf(t, bucket, boundary, before); got == before {
				t.Errorf("a file %s, at %q, did not move the token", testCase.name, testCase.key)
			}
		})
	}
	t.Run("a deleted file", func(t *testing.T) {
		shortGuard(t)
		bucket, boundary := partitioned(t)
		settle()
		before := belowOf(t, bucket, boundary, "")
		if err := bucket.Delete(t.Context(), "day=01/a.jsonl"); err != nil {
			t.Fatal(err)
		}
		settle()
		if got := belowOf(t, bucket, boundary, before); got == before {
			t.Error("a deleted file below the boundary did not move the token")
		}
	})
}

// TestRevisionTokensOfDifferentRangesAreNotInterchangeable: an equal token
// lets a caller skip a listing, so a token must never read as equal to one
// that was taken about something else.
func TestRevisionTokensOfDifferentRangesAreNotInterchangeable(t *testing.T) {
	shortGuard(t)
	bucket, boundary := partitioned(t)
	settle()
	below := belowOf(t, bucket, boundary, "")
	whole := revisionOf(t, bucket, "")
	if below == whole {
		t.Error("the token for a range reads the same as the token for the whole bucket")
	}
	// Offered the wrong one, a backend must read the directories again
	// and answer about what it was asked.
	if got := belowOf(t, bucket, boundary, whole); got != below {
		t.Errorf("given the whole bucket's token, the range answered %q, want %q", got, below)
	}
	if got := revisionOf(t, bucket, below); got != whole {
		t.Errorf("given a range token, the whole bucket answered %q, want %q", got, whole)
	}
	// And a boundary of its own gets a token of its own.
	if other := belowOf(t, bucket, "day=01/b.jsonl", ""); other == below {
		t.Error("two boundaries share a token")
	}
}

// TestRevisionBelowIsEmptyWithoutABoundary: no boundary is no range, and a
// caller that passes one by mistake must be told to list rather than given
// something that compares equal.
func TestRevisionBelowIsEmptyWithoutABoundary(t *testing.T) {
	shortGuard(t)
	bucket, _ := partitioned(t)
	settle()
	if got := belowOf(t, bucket, "", ""); got != "" {
		t.Errorf("token %q for an empty boundary, want none", got)
	}
}

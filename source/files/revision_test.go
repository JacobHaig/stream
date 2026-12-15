package files_test

import (
	"context"
	"iter"
	"sync/atomic"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
)

// watched is a bucket with a cheap change check that the test drives, and a
// count of the listings the source asked for. A folder with ten thousand
// files costs a stat per file to list, so a source that watches a folder
// for new input has to stop doing it while nothing arrives.
type watched struct {
	storage.Bucket
	rev   atomic.Value // string; "" means "cannot tell now"
	lists atomic.Int64
}

func newWatched(rev string) *watched {
	w := &watched{Bucket: storage.NewMem()}
	w.rev.Store(rev)
	return w
}

func (w *watched) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	w.lists.Add(1)
	return w.Bucket.List(ctx, prefix)
}

func (w *watched) Revision(ctx context.Context, prefix, prev string) (string, error) {
	return w.rev.Load().(string), nil
}

// listed returns how many listings happened since the last call.
func (w *watched) listed() int64 {
	n := w.lists.Load()
	w.lists.Store(0)
	return n
}

func watchedSource(w *watched) typed.Source[order] {
	return files.Source[order]("orders", "mem://watched", format.JSONLines[order](),
		files.WithOpener(func(ctx context.Context, url string) (storage.Bucket, error) { return w, nil }))
}

// TestLatestSkipsTheListingWhileNothingArrives is the whole point of the
// cheap check: once the source has caught up with a folder, a check that
// finds the same revision reads nothing at all, and a check that finds a
// new one lists again and picks the new file up.
func TestLatestSkipsTheListingWhileNothingArrives(t *testing.T) {
	w := newWatched("rev-1")
	src := watchedSource(w)
	put(t, w.Bucket, "a.jsonl", `{"id":1,"amount":10}`)

	// Catching up lists, because there is something to find.
	off := latest(t, src, nil)
	if w.listed() == 0 {
		t.Fatal("catching up with a new file did not list the folder")
	}
	// The first check after that still lists: the source has not yet been
	// told by a listing that the folder holds nothing else.
	if got := latest(t, src, off); string(got) != string(off) {
		t.Fatalf("offset moved with no new file")
	}
	if w.listed() == 0 {
		t.Fatal("the first check after catching up did not list the folder")
	}
	// From here the revision stands for the listing.
	for range 3 {
		if got := latest(t, src, off); string(got) != string(off) {
			t.Fatalf("offset moved with no new file")
		}
	}
	if n := w.listed(); n != 0 {
		t.Errorf("%d listings while the folder did not change, want 0", n)
	}

	// A new file: the revision moves, and the source finds it.
	put(t, w.Bucket, "b.jsonl", `{"id":2,"amount":20}`)
	w.rev.Store("rev-2")
	next := latest(t, src, off)
	if string(next) == string(off) {
		t.Fatal("a new file was not found after the revision moved")
	}
	if w.listed() == 0 {
		t.Error("the folder was not listed after the revision moved")
	}
}

// TestBacklogSkipsTheListingWhileNothingArrives checks the other call the
// service makes on every check.
func TestBacklogSkipsTheListingWhileNothingArrives(t *testing.T) {
	w := newWatched("rev-1")
	src := watchedSource(w)
	bl := src.(interface {
		Backlog(ctx context.Context, from []byte) (int, int64, time.Time, error)
	})
	put(t, w.Bucket, "a.jsonl", `{"id":1,"amount":10}`)
	off := latest(t, src, nil)
	w.listed() // the listing that caught up does not count

	for range 4 {
		files, bytes, _, err := bl.Backlog(t.Context(), off)
		if err != nil {
			t.Fatal(err)
		}
		if files != 0 || bytes != 0 {
			t.Fatalf("backlog %d files, %d bytes, want nothing waiting", files, bytes)
		}
	}
	if n := w.listed(); n > 1 {
		t.Errorf("%d listings for 4 backlog checks of an unchanged folder, want at most 1", n)
	}

	put(t, w.Bucket, "b.jsonl", `{"id":2,"amount":20}`)
	w.rev.Store("rev-2")
	files, _, _, err := bl.Backlog(t.Context(), off)
	if err != nil {
		t.Fatal(err)
	}
	if files != 1 {
		t.Errorf("backlog %d files after one new file, want 1", files)
	}
}

// TestChecksListWhenTheRevisionIsUnknown covers a backend with no cheap
// check, and one that cannot tell right now: both must keep listing, or new
// files would go unnoticed.
func TestChecksListWhenTheRevisionIsUnknown(t *testing.T) {
	w := newWatched("")
	src := watchedSource(w)
	put(t, w.Bucket, "a.jsonl", `{"id":1,"amount":10}`)
	off := latest(t, src, nil)
	w.listed()
	for range 3 {
		latest(t, src, off)
	}
	if n := w.listed(); n != 3 {
		t.Errorf("%d listings in 3 checks with no revision to go on, want 3", n)
	}
	put(t, w.Bucket, "b.jsonl", `{"id":2,"amount":20}`)
	if got := latest(t, src, off); string(got) == string(off) {
		t.Error("a new file was not found by a source with no revision to go on")
	}
}

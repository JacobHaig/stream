// Package drive_test is here and not beside storage, because a file source
// brings in every storage backend and storage's own tests check what happens
// without them.
package drive_test

import (
	"context"
	"fmt"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/drive"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
)

type landed struct {
	Number int `json:"number"`
}

// landing is a local folder of day partitions that records where each
// listing of it started: "" is a complete one.
type landing struct {
	*storage.Local
	starts []string
	tick   time.Time
}

func newLanding(t *testing.T, root string) *landing {
	t.Helper()
	local, err := storage.NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	return &landing{Local: local, tick: time.Now().Add(-time.Hour)}
}

func (folder *landing) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	folder.starts = append(folder.starts, "")
	return folder.Local.List(ctx, prefix)
}

func (folder *landing) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[storage.ObjectInfo, error] {
	folder.starts = append(folder.starts, after)
	return folder.Local.ListFrom(ctx, prefix, after)
}

// listings returns where the listings since the last call started.
func (folder *landing) listings() []string {
	starts := folder.starts
	folder.starts = nil
	return starts
}

// land writes one file, and moves its time and its folders' times into the
// past, each later than the last. A time must be two seconds old to be
// believed, and the test need not wait for that.
func (folder *landing) land(t *testing.T, key string, number int) {
	t.Helper()
	if err := folder.Put(t.Context(), key, strings.NewReader(fmt.Sprintf("{\"number\":%d}\n", number))); err != nil {
		t.Fatal(err)
	}
	folder.age(t, filepath.Join(folder.Root(), filepath.FromSlash(key)))
	err := filepath.WalkDir(folder.Root(), func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return err
		}
		if info, err := entry.Info(); err != nil || time.Since(info.ModTime()) > time.Minute {
			return err
		}
		folder.age(t, path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (folder *landing) age(t *testing.T, path string) {
	t.Helper()
	folder.tick = folder.tick.Add(time.Second)
	if err := os.Chtimes(path, folder.tick, folder.tick); err != nil {
		t.Fatal(err)
	}
}

func (folder *landing) source() typed.Source[landed] {
	return files.Source[landed]("landing", "file://landing", format.JSONLines[landed](),
		files.Opener(func(context.Context, string) (storage.Bucket, error) { return folder, nil }))
}

func nextOffset(t *testing.T, source typed.Source[landed], from []byte) []byte {
	t.Helper()
	offset, err := source.Latest(t.Context(), from)
	if err != nil {
		t.Fatal(err)
	}
	return offset
}

// TestSourceListingsByDrive follows a file source over a partitioned folder
// on each kind of drive. Where folder times are believed, a check with
// nothing new lists nothing, and a new file in the current day is found by
// a listing that starts after the finished ones. On a network drive every
// listing is complete, so a file is found even when the folder it came into
// still shows its old time.
func TestSourceListingsByDrive(t *testing.T) {
	for _, test := range []struct {
		kind    drive.Kind
		trusted bool
	}{
		{drive.Local, true},
		{drive.Unknown, true},
		{drive.Network, false},
	} {
		t.Run(string(test.kind), func(t *testing.T) {
			was := drive.KindAt
			drive.KindAt = func(string) (string, drive.Kind, error) { return "testfs", test.kind, nil }
			t.Cleanup(func() { drive.KindAt = was })
			folder := newLanding(t, t.TempDir())
			followListings(t, folder, test.trusted)
		})
	}
}

func followListings(t *testing.T, folder *landing, trusted bool) {
	t.Helper()
	for day := 1; day <= 4; day++ {
		folder.land(t, fmt.Sprintf("day=%d/a.jsonl", day), day)
	}
	source := folder.source()
	var offset []byte
	for range 4 { // catch up, and let the source find its boundary
		offset = nextOffset(t, source, offset)
	}
	folder.listings()

	const checks = 3
	for range checks {
		offset = nextOffset(t, source, offset)
	}
	idle := folder.listings()
	if trusted && len(idle) != 0 {
		t.Errorf("%d listings in %d checks of an unchanged folder, want none", len(idle), checks)
	}
	if !trusted && len(idle) != checks {
		t.Errorf("%d listings in %d checks of an unchanged folder, want one for each", len(idle), checks)
	}

	for number := range 4 {
		folder.land(t, fmt.Sprintf("day=4/b%d.jsonl", number), number)
		before := offset
		if offset = nextOffset(t, source, offset); string(offset) == string(before) {
			t.Errorf("file %d of the current day was not found", number)
		}
	}
	partial := 0
	for _, start := range folder.listings() {
		if start != "" {
			partial++
		}
	}
	if (partial > 0) != trusted {
		t.Errorf("%d listings started after the finished days, want some: %v", partial, trusted)
	}

	// A file comes into a finished day, and the folder's time does not
	// move, as a share's cache can have it.
	day := filepath.Join(folder.Root(), "day=1")
	was, err := os.Stat(day)
	if err != nil {
		t.Fatal(err)
	}
	folder.land(t, "day=1/late.jsonl", 99)
	if err := os.Chtimes(day, was.ModTime(), was.ModTime()); err != nil {
		t.Fatal(err)
	}
	found := string(nextOffset(t, source, offset)) != string(offset)
	if found == trusted {
		t.Errorf("a late file behind a stale folder time: found %v, want %v", found, !trusted)
	}
}

package files

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

type entry struct {
	ID int64 `json:"id"`
}

// timedBucket is an in-memory bucket whose objects carry the modification
// time the test gave them. The read watermark orders files by modification
// time, so a test places a file in time instead of waiting for one.
type timedBucket struct {
	*storage.Mem
	mutex sync.Mutex
	times map[string]time.Time
}

func newTimedBucket() *timedBucket {
	return &timedBucket{Mem: storage.NewMem(), times: map[string]time.Time{}}
}

// write stores one JSON Lines file of one row, stamped at when.
func (bucket *timedBucket) write(t *testing.T, key string, id int64, when time.Time) {
	t.Helper()
	bucket.writeText(t, key, fmt.Sprintf(`{"id":%d}`+"\n", id), when)
}

func (bucket *timedBucket) writeText(t *testing.T, key, content string, when time.Time) {
	t.Helper()
	if err := bucket.Put(t.Context(), key, strings.NewReader(content)); err != nil {
		t.Fatal(err)
	}
	bucket.mutex.Lock()
	bucket.times[key] = when
	bucket.mutex.Unlock()
}

func (bucket *timedBucket) stamp(info storage.ObjectInfo) storage.ObjectInfo {
	bucket.mutex.Lock()
	defer bucket.mutex.Unlock()
	if when, ok := bucket.times[info.Key]; ok {
		info.ModTime = when
	}
	return info
}

func (bucket *timedBucket) List(ctx context.Context, prefix string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		for info, err := range bucket.Mem.List(ctx, prefix) {
			if !yield(bucket.stamp(info), err) {
				return
			}
		}
	}
}

// ListFrom stamps the times too. Without it the embedded Mem's own
// ListFrom would be promoted, and storage.ListFrom would take that one
// and hand back the times this bucket exists to replace: a decorator over
// a concrete backend has to cover every optional capability the backend
// has, or it is bypassed exactly where it matters.
func (bucket *timedBucket) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[storage.ObjectInfo, error] {
	return func(yield func(storage.ObjectInfo, error) bool) {
		for info, err := range bucket.Mem.ListFrom(ctx, prefix, after) {
			if !yield(bucket.stamp(info), err) {
				return
			}
		}
	}
}

func (bucket *timedBucket) Stat(ctx context.Context, key string) (storage.ObjectInfo, error) {
	info, err := bucket.Mem.Stat(ctx, key)
	if err != nil {
		return info, err
	}
	return bucket.stamp(info), nil
}

// sourceOver returns a source that reads bucket.
func sourceOver(bucket storage.Bucket, opts ...Option) typed.Source[entry] {
	opts = append(opts, WithOpener(func(context.Context, string) (storage.Bucket, error) { return bucket, nil }))
	return Source[entry]("landing", "mem://landing/", format.JSONLines[entry](), opts...)
}

func mustLatest(t *testing.T, src typed.Source[entry], from typed.Offset) typed.Offset {
	t.Helper()
	to, err := src.Latest(t.Context(), from)
	if err != nil {
		t.Fatal(err)
	}
	return to
}

func mustRead(t *testing.T, src typed.Source[entry], from, to typed.Offset) []int64 {
	t.Helper()
	batch, err := src.Read(t.Context(), from, to)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, change := range batch {
		for range change.Weight {
			ids = append(ids, change.Row.ID)
		}
	}
	return ids
}

// readOffset returns the decoded state of an offset.
func readOffset(t *testing.T, offset typed.Offset) readState {
	t.Helper()
	state, err := decodeOffset(offset)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// TestWatermarkKeepsTheOffsetSmall is the point of the watermark: an epoch
// that adds one file must leave an offset the size of one file, however
// many files the source has read before it.
func TestWatermarkKeepsTheOffsetSmall(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	start := time.Now().Add(-time.Hour)

	const epochs = 200
	var offset typed.Offset
	var sizes []int
	for i := range epochs {
		bucket.write(t, fmt.Sprintf("part-%04d.jsonl", i), int64(i), start.Add(time.Duration(i)*time.Second))
		next := mustLatest(t, src, offset)
		if got := mustRead(t, src, offset, next); len(got) != 1 || got[0] != int64(i) {
			t.Fatalf("epoch %d read %v, want [%d]", i, got, i)
		}
		offset, sizes = next, append(sizes, len(next))
	}
	state := readOffset(t, offset)
	if state.Read != epochs {
		t.Fatalf("the offset says %d files were read, want %d", state.Read, epochs)
	}
	if len(state.Recent) != 1 {
		t.Fatalf("the offset holds %d recent files, want 1: the watermark did not move", len(state.Recent))
	}
	if state.Below.Count != epochs-1 {
		t.Fatalf("the watermark covers %d files, want %d", state.Below.Count, epochs-1)
	}
	// The offset of the last epoch must be no bigger than an early one.
	// The old offset listed every file, so it grew with every epoch.
	if sizes[epochs-1] > sizes[9]+32 {
		t.Fatalf("the offset grew from %d bytes at epoch 10 to %d at epoch %d", sizes[9], sizes[epochs-1], epochs)
	}
}

// TestLateFileWithALowerKeyIsRead: the source promises that a file which
// appears later is read even when its key sorts before files already read.
// That is why the watermark orders by modification time first.
func TestLateFileWithALowerKeyIsRead(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	now := time.Now()

	bucket.write(t, "z.jsonl", 1, now.Add(-time.Hour))
	first := mustLatest(t, src, nil)
	if got := mustRead(t, src, nil, first); len(got) != 1 {
		t.Fatalf("first epoch read %v, want one row", got)
	}
	// A second file, written later, whose key sorts below the first.
	bucket.write(t, "m.jsonl", 2, now.Add(-30*time.Minute))
	second := mustLatest(t, src, first)
	if got := mustRead(t, src, first, second); len(got) != 1 || got[0] != 2 {
		t.Fatalf("second epoch read %v, want [2]", got)
	}
	// The watermark has moved past z by now, and a third file below both
	// keys is still read.
	if state := readOffset(t, second); state.Through.Key != "z.jsonl" {
		t.Fatalf("watermark at %+v, want it moved over z.jsonl", state.Through)
	}
	bucket.write(t, "a.jsonl", 3, now.Add(-10*time.Minute))
	third := mustLatest(t, src, second)
	if got := mustRead(t, src, second, third); len(got) != 1 || got[0] != 3 {
		t.Fatalf("third epoch read %v, want [3]", got)
	}
}

// TestFileAddedBelowTheWatermarkIsLoud: a writer that gives a new file a
// modification time older than files already read puts it where the
// watermark cannot name it. The source must say so rather than skip it.
func TestFileAddedBelowTheWatermarkIsLoud(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	now := time.Now()

	bucket.write(t, "b.jsonl", 1, now.Add(-time.Hour))
	first := mustLatest(t, src, nil)
	bucket.write(t, "c.jsonl", 2, now.Add(-30*time.Minute))
	second := mustLatest(t, src, first)
	if state := readOffset(t, second); state.Below.Count != 1 {
		t.Fatalf("the watermark covers %d files, want 1", state.Below.Count)
	}

	bucket.write(t, "a.jsonl", 3, now.Add(-2*time.Hour)) // back-dated
	_, err := src.Latest(t.Context(), second)
	if err == nil || !strings.Contains(err.Error(), "at or below the read watermark") {
		t.Fatalf("Latest after a back-dated file = %v, want an error naming the watermark", err)
	}
	if _, _, err := src.(interface {
		Backlog(context.Context, []byte) (int, int64, error)
	}).Backlog(t.Context(), second); err == nil {
		t.Fatal("Backlog after a back-dated file = nil, want an error")
	}
}

// TestFileChangedBelowTheWatermarkIsLoud: the changed-file rule holds for
// the whole of a file's life, below the watermark too. There the offset
// keeps a digest instead of each file, so it says that a file changed
// without saying which.
func TestFileChangedBelowTheWatermarkIsLoud(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	now := time.Now()

	bucket.write(t, "a.jsonl", 1, now.Add(-time.Hour))
	first := mustLatest(t, src, nil)
	bucket.write(t, "b.jsonl", 2, now.Add(-30*time.Minute))
	second := mustLatest(t, src, first)
	if state := readOffset(t, second); state.Through.Key != "a.jsonl" {
		t.Fatalf("watermark at %+v, want it over a.jsonl", state.Through)
	}

	bucket.writeText(t, "a.jsonl", `{"id":1}`+"\n"+`{"id":9}`+"\n", now.Add(-time.Hour))
	_, err := src.Latest(t.Context(), second)
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("Latest after a file below the watermark changed = %v, want a changed-file error", err)
	}
}

// TestHistoryReplayAfterTheWatermarkMoved: a recompute replays a source's
// whole history with Read(nil, to). The watermark does not name the files
// below it, so the source finds them by listing, which is what the
// watermark says they are.
func TestHistoryReplayAfterTheWatermarkMoved(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	start := time.Now().Add(-time.Hour)

	var offset typed.Offset
	for i := range 5 {
		bucket.write(t, fmt.Sprintf("part-%d.jsonl", i), int64(i), start.Add(time.Duration(i)*time.Minute))
		offset = mustLatest(t, src, offset)
		mustRead(t, src, nil, offset) // the replay has to work at every step
	}
	if state := readOffset(t, offset); state.Below.Count != 4 {
		t.Fatalf("the watermark covers %d files, want 4", state.Below.Count)
	}
	got := mustRead(t, src, nil, offset)
	if len(got) != 5 {
		t.Fatalf("replay of the history read %v, want all 5 rows", got)
	}
	for i, id := range got {
		if id != int64(i) {
			t.Fatalf("replay read %v, want the rows in key order", got)
		}
	}

	// A file that is gone cannot be replayed, and the engine turns that
	// into "this source cannot replay its history".
	if err := bucket.Delete(t.Context(), "part-0.jsonl"); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Read(t.Context(), nil, offset); err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("replay with a file removed = %v, want an error that the object is gone", err)
	}
}

// TestOldOffsetLoadsAndCompacts: an offset written before the watermark
// lists every file it read. It must load, those files must not be read
// again, and the first epoch after it must compact the list away.
func TestOldOffsetLoadsAndCompacts(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	start := time.Now().Add(-time.Hour)

	var old struct {
		Files []fileEntry `json:"files"`
	}
	const oldFiles = 20
	for i := range oldFiles {
		key := fmt.Sprintf("part-%02d.jsonl", i)
		bucket.write(t, key, int64(i), start.Add(time.Duration(i)*time.Minute))
		info, err := bucket.Stat(t.Context(), key)
		if err != nil {
			t.Fatal(err)
		}
		// The old format recorded the modification time only when the
		// backend had no version tag.
		old.Files = append(old.Files, fileEntry{Key: info.Key, Size: info.Size, ETag: info.ETag})
	}
	encoded, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}

	bucket.write(t, "part-99.jsonl", 99, start.Add(time.Hour))
	next := mustLatest(t, src, encoded)
	if got := mustRead(t, src, encoded, next); len(got) != 1 || got[0] != 99 {
		t.Fatalf("the epoch after an old offset read %v, want only the new file", got)
	}
	state := readOffset(t, next)
	if state.Read != oldFiles+1 {
		t.Fatalf("the converted offset says %d files were read, want %d", state.Read, oldFiles+1)
	}
	if len(state.Recent) != 1 || state.Recent[0].Key != "part-99.jsonl" {
		t.Fatalf("the converted offset holds %v, want only the new file", state.Recent)
	}
	if state.Below.Count != oldFiles {
		t.Fatalf("the watermark covers %d files, want the %d of the old offset", state.Below.Count, oldFiles)
	}
	if len(next) >= len(encoded) {
		t.Fatalf("the converted offset is %d bytes, no smaller than the old %d", len(next), len(encoded))
	}
	// Reading the whole history still gives every file the old offset held.
	if got := mustRead(t, src, nil, next); len(got) != oldFiles+1 {
		t.Fatalf("replay after conversion read %d rows, want %d", len(got), oldFiles+1)
	}
}

// TestSettleWindowHoldsTheWatermark: a file still inside its settle window
// is not read, so the watermark must stop below it. Otherwise the next
// listing would find it under the watermark and count it as read.
func TestSettleWindowHoldsTheWatermark(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket, SettleFor(time.Hour))
	now := time.Now()

	bucket.write(t, "a.jsonl", 1, now.Add(-24*time.Hour))
	first := mustLatest(t, src, nil)
	if got := mustRead(t, src, nil, first); len(got) != 1 {
		t.Fatalf("first epoch read %v, want one row", got)
	}
	// b is still being written; c has been quiet long enough to read.
	bucket.write(t, "b.jsonl", 2, now.Add(-30*time.Minute))
	bucket.write(t, "c.jsonl", 3, now.Add(-20*time.Hour))
	second := mustLatest(t, src, first)
	if got := mustRead(t, src, first, second); len(got) != 1 || got[0] != 3 {
		t.Fatalf("second epoch read %v, want only the settled file", got)
	}
	state := readOffset(t, second)
	if !state.Through.ModTime.Before(now.Add(-30 * time.Minute)) {
		t.Fatalf("the watermark reached %+v, past the file that is still settling", state.Through)
	}
	// b stops changing: its last write falls outside the window, so the
	// next listing reads it rather than skipping it.
	bucket.mutex.Lock()
	bucket.times["b.jsonl"] = now.Add(-2 * time.Hour)
	bucket.mutex.Unlock()
	third := mustLatest(t, src, second)
	if got := mustRead(t, src, second, third); len(got) != 1 || got[0] != 2 {
		t.Fatalf("third epoch read %v, want the file that finished settling", got)
	}
}

// TestWatermarkWaitsForTheClock: a file whose modification time is inside
// the guard must stay named in the offset. A file written in the same tick
// of the backend's clock, with a lower key, would otherwise land below the
// watermark and never be read.
func TestWatermarkWaitsForTheClock(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	now := time.Now()

	bucket.write(t, "z.jsonl", 1, now)
	first := mustLatest(t, src, nil)
	bucket.write(t, "y.jsonl", 2, now)
	second := mustLatest(t, src, first)
	if state := readOffset(t, second); len(state.Recent) != 2 {
		t.Fatalf("the offset holds %v, want both files: the watermark may not pass the clock", state.Recent)
	}
	// A third file in the same tick, sorting below both, is still read.
	bucket.write(t, "x.jsonl", 3, now)
	third := mustLatest(t, src, second)
	if got := mustRead(t, src, second, third); len(got) != 1 || got[0] != 3 {
		t.Fatalf("third epoch read %v, want [3]", got)
	}
}

// TestDigestIsStable pins the digest: it goes into stored offsets, so a
// release that changed it would read every file again or miss a change.
func TestDigestIsStable(t *testing.T) {
	tagged := fileEntry{Key: "part-0.jsonl", Size: 42, ETag: "abc"}
	timed := fileEntry{Key: "part-0.jsonl", Size: 42, ModTime: time.Unix(1700000000, 0).UTC()}
	for _, testCase := range []struct {
		name string
		of   fileEntry
		want uint64
	}{
		{"with an etag", tagged, 0x4e1fa3c2fcb5ab71},
		{"without one", timed, 0xbba717dc4bcbeb4f},
	} {
		if got := digestOf(testCase.of); got != testCase.want {
			t.Errorf("digestOf(%s) = %#x, want %#x", testCase.name, got, testCase.want)
		}
	}
	// The digest must separate the fields it sums, or a key and a tag
	// could trade characters without moving it.
	left := digestOf(fileEntry{Key: "ab", Size: 1, ETag: "cd"})
	right := digestOf(fileEntry{Key: "abc", Size: 1, ETag: "d"})
	if left == right {
		t.Error("two different files share a digest")
	}
}

// TestReadRangeIsChecked: Read must refuse a range whose from offset is
// not a prefix of its to offset, whatever the watermark did in between.
func TestReadRangeIsChecked(t *testing.T) {
	bucket := newTimedBucket()
	src := sourceOver(bucket)
	start := time.Now().Add(-time.Hour)

	bucket.write(t, "a.jsonl", 1, start)
	first := mustLatest(t, src, nil)
	bucket.write(t, "b.jsonl", 2, start.Add(time.Minute))
	second := mustLatest(t, src, first)
	if _, err := src.Read(t.Context(), second, first); err == nil {
		t.Fatal("Read(later, earlier) = nil, want an error")
	}
	var batch zset.Batch[entry]
	batch, err := src.Read(t.Context(), first, second)
	if err != nil || len(batch) != 1 {
		t.Fatalf("Read(first, second) = %v, %v; want one row", batch, err)
	}
}

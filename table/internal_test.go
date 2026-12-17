package table

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// faultBucket fails the next PutIfAbsent of a log entry. If apply is set,
// the write is stored before the error is returned (a lost response).
type faultBucket struct {
	storage.Bucket
	mu    sync.Mutex
	fails int
	apply bool
}

func (f *faultBucket) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	f.mu.Lock()
	fail := f.fails > 0 && strings.HasPrefix(key, logPrefix)
	if fail {
		f.fails--
	}
	f.mu.Unlock()
	if !fail {
		return f.Bucket.PutIfAbsent(ctx, key, r)
	}
	if f.apply {
		if err := f.Bucket.PutIfAbsent(ctx, key, r); err != nil {
			return err
		}
	}
	return errors.New("injected fault")
}

type item struct{ N int }

func seqOf(b zset.Batch[item]) func(func(any, int64) bool) {
	return func(yield func(any, int64) bool) {
		for r, w := range b.Rows() {
			if !yield(r, w) {
				return
			}
		}
	}
}

func newFaulty(t *testing.T, apply bool) (*faultBucket, *Writer, string) {
	t.Helper()
	dir := t.TempDir()
	b, err := storage.NewLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	fb := &faultBucket{Bucket: b, apply: apply}
	return fb, newWriter(&store{loc: dir, b: fb}, WriterID{"p", "t"}), dir
}

func dataFiles(t *testing.T, b storage.Bucket) int {
	t.Helper()
	n := 0
	for _, err := range b.List(t.Context(), dataPrefix) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	return n
}

// The process "crashes" after writing the data file and before the log
// entry: the commit fails, the data file is an orphan that readers ignore,
// and committing the epoch again works.
func TestCrashAfterDataFileBeforeLog(t *testing.T) {
	fb, w, dir := newFaulty(t, false)
	ctx := t.Context()
	if _, _, err := w.Commit(ctx, 1, seqOf(zset.Insert(item{1}))); err != nil {
		t.Fatal(err)
	}
	fb.fails = 1
	if _, _, err := w.Commit(ctx, 2, seqOf(zset.Insert(item{2}))); err == nil {
		t.Fatal("want the injected error")
	}
	if n := dataFiles(t, fb); n != 2 {
		t.Fatalf("data files = %d, want 2 (one orphan)", n)
	}
	if got, err := SnapshotBatch[item](ctx, dir); err != nil || !zset.Equal(got, zset.Insert(item{1})) {
		t.Fatalf("snapshot with orphan = %v, %v", got, err)
	}
	// A restarted writer replays epoch 2.
	w2 := newWriter(&store{loc: dir, b: fb.Bucket}, WriterID{"p", "t"})
	if v, ok, err := w2.Commit(ctx, 2, seqOf(zset.Insert(item{2}))); err != nil || v != 2 || !ok {
		t.Fatalf("replay = (%d, %v, %v), want (2, true)", v, ok, err)
	}
	if got, err := SnapshotBatch[item](ctx, dir); err != nil || !zset.Equal(got, zset.Insert(item{1}, item{2})) {
		t.Fatalf("snapshot = %v, %v", got, err)
	}
}

// The log entry is stored but the response is lost: the writer reads the log
// back, recognises its own commit, and reports success once.
func TestLostCommitResponse(t *testing.T) {
	fb, w, dir := newFaulty(t, true)
	ctx := t.Context()
	fb.fails = 1
	v, ok, err := w.Commit(ctx, 1, seqOf(zset.Insert(item{1})))
	if err != nil || v != 1 || !ok {
		t.Fatalf("commit = (%d, %v, %v), want (1, true, nil)", v, ok, err)
	}
	if v, ok, err := w.Commit(ctx, 1, seqOf(zset.Insert(item{1}))); err != nil || v != 1 || ok {
		t.Fatalf("again = (%d, %v, %v), want (1, false, nil)", v, ok, err)
	}
	if got, err := SnapshotBatch[item](ctx, dir); err != nil || !zset.Equal(got, zset.Insert(item{1})) {
		t.Fatalf("snapshot = %v, %v", got, err)
	}
}

// Compaction whose log write response is lost still counts as done.
func TestOptimizeLostResponse(t *testing.T) {
	fb, w, dir := newFaulty(t, true)
	ctx := t.Context()
	for e := uint64(1); e <= 3; e++ {
		if _, _, err := w.Commit(ctx, e, seqOf(zset.Insert(item{int(e)}))); err != nil {
			t.Fatal(err)
		}
	}
	fb.fails = 1
	ctx = storage.WithOpener(ctx, func(context.Context, string) (storage.Bucket, error) { return fb, nil })
	result, err := Optimize(ctx, dir)
	if err != nil || result.Version != 4 {
		t.Fatalf("Optimize = %+v, %v", result, err)
	}
	current, err := w.s.stateAt(ctx, 4)
	if err != nil || len(current.live) != 1 {
		t.Fatalf("state after compaction = %+v, %v", current, err)
	}
}

func TestParseLogKey(t *testing.T) {
	for key, want := range map[string]int64{
		logKey(1):                        1,
		logKey(123456):                   123456,
		hintKey:                          0,
		"_log/1.json":                    0,
		"_log/00000000000000000000.json": 0,
		"data/00000000000000000001.json": 0,
	} {
		if v, ok := parseLogKey(key); v != want || ok != (want > 0) {
			t.Errorf("parseLogKey(%q) = %d, %v; want %d", key, v, ok, want)
		}
	}
}

package files_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

// partitionedFolder is a local landing folder on a real file system. It
// records where each listing started, and can refuse ranged reads.
type partitionedFolder struct {
	*storage.Local
	starts []string
	refuse int // how many ranged reads still fail
	tick   time.Time
}

func (folder *partitionedFolder) ListFrom(ctx context.Context, prefix, after string) iter.Seq2[storage.ObjectInfo, error] {
	folder.starts = append(folder.starts, after)
	return folder.Local.ListFrom(ctx, prefix, after)
}

func (folder *partitionedFolder) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if folder.refuse > 0 {
		folder.refuse--
		return nil, errors.New("the store is busy")
	}
	return folder.Local.OpenRange(ctx, key, offset, length)
}

// land writes a file that was last changed a while ago.
func (folder *partitionedFolder) land(t *testing.T, key, content string) {
	t.Helper()
	put(t, folder.Local, key, content)
	folder.tick = folder.tick.Add(time.Second)
	if err := os.Chtimes(filepath.Join(folder.Root(), key), folder.tick, folder.tick); err != nil {
		t.Fatal(err)
	}
}

// settle moves the folders changed just now into the past. A token is not
// taken from a folder changed in the last two seconds, and a test that
// waited them out would take minutes.
func (folder *partitionedFolder) settle(t *testing.T) {
	t.Helper()
	err := filepath.WalkDir(folder.Root(), func(path string, dir fs.DirEntry, err error) error {
		if err != nil || !dir.IsDir() {
			return err
		}
		info, err := dir.Info()
		if err != nil || time.Since(info.ModTime()) > time.Minute {
			return err
		}
		folder.tick = folder.tick.Add(time.Second)
		return os.Chtimes(path, folder.tick, folder.tick)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// anySource is a typed or a dynamic source, seen as the epochs it reads.
type anySource struct {
	latest func(context.Context, []byte) ([]byte, error)
	split  func(ctx context.Context, from, upto []byte) (bool, error)
	// read returns the rows of an epoch and how many pieces they came in.
	read func(ctx context.Context, from, upto []byte) (rows []any, pieces int, err error)
}

func anySources(folder *partitionedFolder) map[string]anySource {
	opts := []files.Option{files.MemoryBound(chunkBound),
		files.Opener(func(context.Context, string) (storage.Bucket, error) { return folder, nil })}
	typedSrc := files.Source[pieceRow]("landing", "file://landing", format.JSONLines[pieceRow](), opts...)
	pieced := typedSrc.(interface {
		typed.ChunkedSource[pieceRow]
		UseCheckpointArea(storage.Bucket)
	})
	pieced.UseCheckpointArea(storage.NewMem())
	rowsSrc := files.Rows("landing", "file://landing", files.JSON, opts...)
	rowsSrc.UseCheckpointArea(storage.NewMem())
	return map[string]anySource{
		"typed": {split: func(ctx context.Context, from, upto []byte) (bool, error) {
			return pieced.ReadsInPieces(ctx, from, upto)
		},
			latest: func(ctx context.Context, from []byte) ([]byte, error) { return typedSrc.Latest(ctx, from) },
			read: func(ctx context.Context, from, upto []byte) (rows []any, pieces int, err error) {
				err = pieced.ReadChunked(ctx, from, upto, func(batch zset.Batch[pieceRow]) error {
					pieces++
					for _, change := range batch {
						rows = append(rows, change.Row)
					}
					return nil
				})
				return rows, pieces, err
			}},
		"rows": {latest: rowsSrc.Latest, split: rowsSrc.ReadsInPieces,
			read: func(ctx context.Context, from, upto []byte) (rows []any, pieces int, err error) {
				err = rowsSrc.ReadChunked(ctx, from, upto, func(batch dataflow.RowBatch) error {
					pieces++
					for _, change := range batch.Rows {
						rows = append(rows, change.Row)
					}
					return nil
				})
				return rows, pieces, err
			}},
	}
}

// TestALateLargeFileInASealedFolder runs the whole of it over a real
// folder. A source seals the days it has finished with, at whatever depth
// the days lie, and goes on reading new files without listing them. A file
// then lands in a finished day, with an old modification time and too large
// to read whole, from a store that fails at first. The epoch must read each
// of its rows once, in pieces, and a replay must read every file once.
func TestALateLargeFileInASealedFolder(t *testing.T) {
	for _, layout := range []struct{ name, finished, current string }{
		{"a folder a day", "day=01", "day=02"},
		{"days inside months", "year=2026/month=12/day=01", "year=2026/month=12/day=02"},
	} {
		for _, kind := range []string{"typed", "rows"} {
			t.Run(layout.name+"/"+kind, func(t *testing.T) {
				local, err := storage.NewLocal(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				folder := &partitionedFolder{Local: local, tick: time.Now().Add(-time.Hour)}
				src := anySources(folder)[kind]
				var offset []byte
				rows := 0
				epoch := func(wantRows int) (pieces int) {
					t.Helper()
					next, err := src.latest(t.Context(), offset)
					if err != nil {
						t.Fatal(err)
					}
					got, pieces, err := src.read(t.Context(), offset, next)
					if err != nil {
						t.Fatal(err)
					}
					distinct := map[any]bool{}
					for _, read := range got {
						distinct[read] = true
					}
					if len(got) != wantRows || len(distinct) != wantRows {
						t.Fatalf("the epoch read %d rows, %d of them distinct, want %d", len(got), len(distinct), wantRows)
					}
					offset, rows = next, rows+wantRows
					return pieces
				}

				folder.land(t, layout.finished+"/a.jsonl", goodLines(0, 1))
				folder.land(t, layout.finished+"/b.jsonl", goodLines(1, 1))
				epoch(2)
				for index := range 6 {
					folder.land(t, fmt.Sprintf("%s/%d.jsonl", layout.current, index), goodLines(2+index, 1))
					folder.settle(t)
					folder.starts = nil
					epoch(1)
				}
				if want := []string{layout.finished + "/b.jsonl"}; !slices.Equal(folder.starts, want) {
					t.Fatalf("the last listing started at %q, want %q: the finished day is not sealed", folder.starts, want)
				}

				folder.tick = folder.tick.Add(-2 * time.Hour)
				folder.land(t, layout.finished+"/aa.jsonl", goodLines(1000, 400))
				folder.refuse = 1
				from := offset
				if pieces := epoch(400); pieces < 2 {
					t.Errorf("the late file came in %d pieces, want several", pieces)
				}
				if split, err := src.split(t.Context(), from, offset); err != nil || !split {
					t.Errorf("ReadsInPieces = %v, %v, want the late file read in pieces", split, err)
				}
				if folder.refuse != 0 {
					t.Error("no read was refused, so no retry was tested")
				}
				epoch(0)
				replayed, _, err := src.read(t.Context(), nil, offset)
				if err != nil || len(replayed) != rows {
					t.Errorf("a replay read %d rows, %v, want %d", len(replayed), err, rows)
				}
			})
		}
	}
}

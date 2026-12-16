package files_test

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/uhstray-io/stream/format"
	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/source/files"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/typed"
	"github.com/uhstray-io/stream/zset"
)

type pieceRow struct {
	Number int `json:"id"`
}

// skipModes are the ingestions that leave out a whole piece or file, which
// are the ones that could mistake another failure for a damaged file.
var skipModes = []files.SkipMode{files.SkipSegment, files.SkipFile}

// An epoch that fails on a piece it was given, or that is cancelled, has
// found nothing wrong with the file. A permissive ingestion must give the
// error back: skipping the rest of the file would commit part of it.
func TestPermissiveReadDoesNotSwallowTheEpochsFailure(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "big.jsonl", goodLines(0, 400))
	failed := errors.New("the graph failed")
	for _, skip := range skipModes {
		quarantine := &recordingQuarantine{}
		options := []files.Option{files.MemoryBound(chunkBound), files.IngestMode(files.Permissive), files.SkipBad(skip), files.ReportSkippedTo(quarantine)}
		t.Run("rows "+skip.String(), func(t *testing.T) {
			src := files.Rows("big", dir, files.JSON, options...)
			upto, err := src.Latest(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if split, err := src.ReadsInPieces(nil, upto); err != nil || !split {
				t.Fatalf("ReadsInPieces = %v, %v, want the file read in pieces", split, err)
			}
			pieces := 0
			err = src.ReadChunked(t.Context(), nil, upto, func(dataflow.RowBatch) error {
				if pieces++; pieces == 2 {
					return failed
				}
				return nil
			})
			if !errors.Is(err, failed) || pieces != 2 {
				t.Errorf("after %d pieces ReadChunked = %v, want the error of the caller", pieces, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := src.ReadChunked(ctx, nil, upto, func(dataflow.RowBatch) error { cancel(); return nil }); !errors.Is(err, context.Canceled) {
				t.Errorf("a cancelled ReadChunked = %v, want context.Canceled", err)
			}
		})
		t.Run("typed "+skip.String(), func(t *testing.T) {
			src := files.Source("big", dir, format.JSONLines[pieceRow](), options...).(typed.ChunkedSource[pieceRow])
			upto := latest(t, src.(typed.Source[pieceRow]), nil)
			if split, err := src.ReadsInPieces(nil, upto); err != nil || !split {
				t.Fatalf("ReadsInPieces = %v, %v, want the file read in pieces", split, err)
			}
			pieces := 0
			err := src.ReadChunked(t.Context(), nil, upto, func(zset.Batch[pieceRow]) error {
				if pieces++; pieces == 2 {
					return failed
				}
				return nil
			})
			if !errors.Is(err, failed) || pieces != 2 {
				t.Errorf("after %d pieces ReadChunked = %v, want the error of the caller", pieces, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := src.ReadChunked(ctx, nil, upto, func(zset.Batch[pieceRow]) error { cancel(); return nil }); !errors.Is(err, context.Canceled) {
				t.Errorf("a cancelled ReadChunked = %v, want context.Canceled", err)
			}
		})
		if reported := quarantine.all(); len(reported) != 0 {
			t.Errorf("%v: quarantined %v, with nothing wrong in the file", skip, reported)
		}
	}
}

// An ordinary epoch is not read in pieces.
func TestSmallFileIsReadWhole(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "a.jsonl", goodLines(0, 3))
	put(t, bucket, "b.jsonl", goodLines(3, 3))
	src := files.Rows("small", dir, files.JSON)
	upto, err := src.Latest(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if split, err := src.ReadsInPieces(nil, upto); err != nil || split {
		t.Fatalf("ReadsInPieces = %v, %v, want false", split, err)
	}
}

// The schema an offset pins comes from the pieces the epoch keeps. A piece
// SkipFile leaves behind the damage adds no column, and a piece SkipSegment
// keeps does.
func TestSkippedPiecesDoNotShapeTheSchema(t *testing.T) {
	dir, bucket := localBucket(t)
	late := strings.ReplaceAll(goodLines(400, 5), "}", `,"late":1}`)
	put(t, bucket, "big.jsonl", damagedLines(400, 200)+late)
	for _, skip := range skipModes {
		src := files.Rows("big", dir, files.JSON, files.MemoryBound(chunkBound), files.IngestMode(files.Permissive), files.SkipBad(skip))
		upto, err := src.Latest(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		var rows zset.Batch[row.Row]
		var schema *row.Schema
		if err := src.ReadChunked(t.Context(), nil, upto, func(piece dataflow.RowBatch) error {
			schema = piece.Schema
			rows = append(rows, piece.Rows...)
			return nil
		}); err != nil {
			t.Fatalf("%v: %v", skip, err)
		}
		_, hasLate := schema.Index("late")
		if want := skip == files.SkipSegment; hasLate != want {
			t.Errorf("%v: schema %v, has the late column: %v, want %v", skip, schema, hasLate, want)
		}
		if len(rows) == 0 {
			t.Errorf("%v: no rows", skip)
		}
	}
}

// A typed source reads a file far larger than the memory bound without
// ever asking the backend for more than the bound, or giving the epoch
// more: the typed half of the memory promise.
func TestTypedSourceHoldsOnePiece(t *testing.T) {
	dir, bucket := localBucket(t)
	const rowCount = 5000
	content := goodLines(0, rowCount)
	put(t, bucket, "big.jsonl", content)
	const bound = 4 << 10
	if len(content) < 10*bound {
		t.Fatalf("the file is %d bytes, too small to test a bound of %d", len(content), bound)
	}
	watched := &largestRead{Bucket: bucket}
	src := files.Source("big", dir, format.JSONLines[pieceRow](), files.MemoryBound(bound),
		files.Opener(func(context.Context, string) (storage.Bucket, error) { return watched, nil }))
	upto := latest(t, src, nil)
	seen, largest := 0, 0
	if err := src.(typed.ChunkedSource[pieceRow]).ReadChunked(t.Context(), nil, upto, func(piece zset.Batch[pieceRow]) error {
		for _, change := range piece {
			if change.Row.Number != seen || change.Weight != 1 {
				t.Fatalf("change %d is %v", seen, change)
			}
			seen++
		}
		largest = max(largest, len(piece))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if seen != rowCount {
		t.Fatalf("read %d rows, want %d", seen, rowCount)
	}
	if got := watched.largest.Load(); got > bound {
		t.Errorf("one read asked for %d bytes, over the bound of %d", got, bound)
	}
	if shortest := int(len(goodLines(0, 1))); largest > bound/shortest {
		t.Errorf("one piece held %d rows, more than fit the bound", largest)
	}
}

// largestRead remembers the most bytes any one reader gave.
type largestRead struct {
	storage.Bucket
	largest atomic.Int64
}

func (bucket *largestRead) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	body, err := bucket.Bucket.Open(ctx, key)
	return bucket.watch(body), err
}

func (bucket *largestRead) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	body, err := storage.OpenRange(ctx, bucket.Bucket, key, offset, length)
	return bucket.watch(body), err
}

func (bucket *largestRead) watch(body io.ReadCloser) io.ReadCloser {
	if body == nil {
		return nil
	}
	return &watchedBody{ReadCloser: body, bucket: bucket}
}

type watchedBody struct {
	io.ReadCloser
	bucket *largestRead
	given  int64
}

func (body *watchedBody) Read(into []byte) (int, error) {
	count, err := body.ReadCloser.Read(into)
	body.given += int64(count)
	for {
		largest := body.bucket.largest.Load()
		if body.given <= largest || body.bucket.largest.CompareAndSwap(largest, body.given) {
			return count, err
		}
	}
}

// Recomputing several epochs in one read must leave out exactly the same
// part of a damaged file as the epoch that first read it.
func TestReplayKeepsGoodPiecesAcrossEpochs(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "a.jsonl", goodLines(0, 3))
	put(t, bucket, "b.jsonl", damagedLines(400, 200))
	put(t, bucket, "c.jsonl", goodLines(400, 3))
	for _, skip := range skipModes {
		t.Run(skip.String(), func(t *testing.T) {
			source := files.Rows("input", dir, files.JSON, files.MemoryBound(chunkBound),
				files.IngestMode(files.Permissive), files.SkipBad(skip))
			var offset []byte
			var want zset.Batch[row.Row]
			for range 3 {
				next, err := source.Latest(t.Context(), offset)
				if err != nil {
					t.Fatal(err)
				}
				batch, err := source.Read(t.Context(), offset, next)
				if err != nil {
					t.Fatal(err)
				}
				if len(batch.Rows) == 0 {
					t.Fatal("expected good rows in every epoch")
				}
				want = append(want, batch.Rows...)
				offset = next
			}
			replay, err := source.Read(t.Context(), nil, offset)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(replay.Rows, want) {
				t.Fatalf("replay returned %d rows, want the same %d rows in order", len(replay.Rows), len(want))
			}
		})
	}
}

func TestTypedReplayKeepsGoodPiecesAcrossEpochs(t *testing.T) {
	dir, bucket := localBucket(t)
	put(t, bucket, "a.jsonl", goodLines(0, 3))
	put(t, bucket, "b.jsonl", damagedLines(400, 200))
	put(t, bucket, "c.jsonl", goodLines(400, 3))
	for _, skip := range skipModes {
		t.Run(skip.String(), func(t *testing.T) {
			source := files.Source("input", dir, format.JSONLines[pieceRow](), files.MemoryBound(chunkBound),
				files.IngestMode(files.Permissive), files.SkipBad(skip))
			var offset typed.Offset
			var want zset.Batch[pieceRow]
			for range 3 {
				next := latest(t, source, offset)
				batch, err := source.Read(t.Context(), offset, next)
				if err != nil {
					t.Fatal(err)
				}
				if len(batch) == 0 {
					t.Fatal("expected good rows in every epoch")
				}
				want = append(want, batch...)
				offset = next
			}
			replay, err := source.Read(t.Context(), nil, offset)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(replay, want) {
				t.Fatalf("replay returned %d rows, want the same %d rows in order", len(replay), len(want))
			}
		})
	}
}

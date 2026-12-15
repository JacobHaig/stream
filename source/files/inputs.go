package files

import (
	"context"

	"github.com/uhstray-io/stream/lineage"
	"github.com/uhstray-io/stream/storage"
)

// Naming the files of an epoch costs nothing extra. An epoch is a range of
// offsets, (from, to], and the offset already holds the entries of the
// files read above the watermark, so the files of the range are a function
// of the two offsets. It is the same function Read uses to decide what to
// decode, so lineage names exactly the files the epoch read, down to the
// file that arrived late below the watermark.
//
// Naming costs no write of its own: the engine writes the epoch's record,
// and this only answers what the range covered. A replayed epoch is the
// same range, so it names the same files, which is why an epoch replayed
// after a crash contributes its files exactly once.

// inputsOf returns the files of the range (from, upto] of a files source as
// lineage records them. It falls back on a listing for a range the offsets
// cannot name on their own, which is the path a recompute from the start of
// the source takes.
func inputsOf(ctx context.Context, bucket func(context.Context) (storage.Bucket, error), cfg config, set *readSet,
	start, end readState, errorf func(string, ...any) error) ([]lineage.File, error) {
	entries, named, err := epochFiles(start, end, errorf)
	if err != nil {
		return nil, err
	}
	if !named {
		opened, err := bucket(ctx)
		if err != nil {
			return nil, err
		}
		if entries, err = replayFiles(ctx, opened, cfg, set, start, end, errorf); err != nil {
			return nil, err
		}
	}
	files := make([]lineage.File, 0, len(entries))
	for _, entry := range entries {
		files = append(files, lineage.File{Key: entry.Key, Size: entry.Size, Version: entry.ETag, ModTime: entry.ModTime})
	}
	return lineage.SortFiles(files), nil
}

// Inputs implements plan.InputNamer: the files this source read in
// (from, upto].
func (src *RowsSource) Inputs(ctx context.Context, from, upto []byte) ([]lineage.File, error) {
	start, err := decodeRowsOffset(from)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	end, err := decodeRowsOffset(upto)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	return inputsOf(ctx, src.bucket, src.cfg, &src.set, start.readState, end.readState, src.errorf)
}

// Inputs implements plan.InputNamer: the files this source read in
// (from, upto].
func (src *source[T]) Inputs(ctx context.Context, from, upto []byte) ([]lineage.File, error) {
	start, err := decodeOffset(from)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	end, err := decodeOffset(upto)
	if err != nil {
		return nil, src.errorf("%w", err)
	}
	return inputsOf(ctx, src.bucket, src.cfg, &src.set, start, end, src.errorf)
}

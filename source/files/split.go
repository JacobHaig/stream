package files

import (
	"context"

	"github.com/uhstray-io/stream/storage"
)

// Reading a file that does not fit the node's memory bound. The file is
// still one epoch: the epoch reads it a piece at a time, so the node holds
// one piece and the whole file is committed at once. See chunk.go for
// where a piece ends, and ADR-0025 for why the file is one epoch.

// epochPlan is what one epoch reads: whole files, or one file too large to
// hold, read in pieces. Never both, so that the pieces of a large file are
// the whole of its epoch and the commit at the end of that epoch is the
// commit of that one file.
type epochPlan struct {
	files []fileEntry // whole files, in key order
	split bool        // files holds the one file that is read in pieces
}

// planEpoch decides what the next epoch reads. added are the new files a
// listing found, in the order the epoch would read them.
//
// A file too large for the node's memory bound is read in pieces. The
// listing leaves such a file on its own, because it stops at the epoch's
// byte budget and the file is already past it (see listNewMore), so an
// epoch reads either whole files or one large file, never both.
func planEpoch(cfg config, formatName string, added []fileEntry) epochPlan {
	if len(added) == 1 && cfg.splits(added[0].Size, formatName) {
		return epochPlan{files: added, split: true}
	}
	return epochPlan{files: added}
}

// readsInPieces reports whether the epoch (from, upto] is one file read in
// pieces. A range the offsets alone cannot name is the replay of several
// epochs, which is read whole.
func readsInPieces(cfg config, formatName string, from, upto readState, errorf func(string, ...any) error) (bool, error) {
	files, named, err := epochFiles(from, upto, errorf)
	if err != nil || !named {
		return false, err
	}
	return planEpoch(cfg, formatName, files).split, nil
}

// fileRange is a byte range of one file that an epoch reads.
type fileRange struct {
	file       fileEntry
	start, end int64
	// lines is how many lines of the file lie before start, so that a
	// decode error is numbered from the start of the file.
	lines int64
}

func (rng fileRange) size() int64 { return rng.end - rng.start }

// pieces calls each with the byte ranges the plan's file is read in, in
// order. It reads the file to find where its records end, because a piece
// may not split a record, and gives each piece's bytes to each so that the
// caller does not read them again. A piece that cannot be fetched is
// retried as any other unit of a read is.
//
// The split is deterministic: the same file under the same bound is read
// as the same pieces, so a replay of an epoch reads what the epoch read.
func (plan epochPlan) pieces(ctx context.Context, bucket storage.Bucket, cfg config, formatName string,
	tally *skipTally, errorf func(string, ...any) error, each func(rng fileRange, body []byte) error) error {
	quoted := quotedFields(formatName)
	cursor := readCursor{File: plan.files[0]}
	for cursor.remaining() > 0 {
		var body []byte
		var next *readCursor
		// Fetching a piece is one unit of the read, so a backend that
		// fails for a moment is ridden out here as it is for a whole file.
		err := readUnit(ctx, cfg, tally, func() (err error) {
			body, next, err = nextChunk(ctx, bucket, cfg, cursor, quoted, errorf)
			return err
		})
		if err != nil {
			return err
		}
		rng := fileRange{file: cursor.File, start: cursor.Done, end: cursor.Done + int64(len(body)), lines: cursor.Lines}
		if err := each(rng, body); err != nil {
			return err
		}
		if next == nil {
			return nil // the last piece ends where the file does
		}
		cursor = *next
	}
	return nil
}

// chunkData returns the bytes an epoch decodes for a byte range of a file.
// body is the range's bytes when the caller already has them (the planning
// of the epoch read them), nil to read them now.
//
// A CSV range that does not start at the beginning of the file is given the
// file's header record in front, because a CSV reader takes its column
// names from the first record it sees. shift is what a line number in the
// returned bytes needs added to it to become a line number in the file.
func chunkData(ctx context.Context, bucket storage.Bucket, cfg config, rng fileRange, formatName string,
	body []byte, errorf func(string, ...any) error) (data []byte, shift int64, err error) {
	if int64(len(body)) != rng.size() {
		if body, err = readRange(ctx, bucket, rng.file, rng.start, rng.size(), errorf); err != nil {
			return nil, 0, err
		}
	}
	if formatName != "csv" || rng.start == 0 {
		return body, rng.lines, nil
	}
	header, err := headerOf(ctx, bucket, rng.file, errorf)
	if err != nil {
		return nil, 0, err
	}
	// Leading blank lines may fill one or more pieces on their own.
	// Until we pass the real header, prepending it would read it as data.
	if rng.start < int64(len(header)) {
		return body, rng.lines, nil
	}
	whole := make([]byte, 0, len(header)+len(body))
	whole = append(whole, header...)
	whole = append(whole, body...)
	// The header is one record in front of the range, so a line number in
	// whole is one too high for the file, on top of the lines before the
	// range.
	return whole, rng.lines - int64(linesIn(header)), nil
}

// linesIn counts the lines of a record, which ends with a newline.
func linesIn(record []byte) int {
	count := 0
	for at := 0; at < len(record); at++ {
		if record[at] == '\n' {
			count++
		}
	}
	return count
}

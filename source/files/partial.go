package files

import (
	"bytes"
	"context"
	"sync"

	"github.com/uhstray-io/stream/storage"
)

// Planning and reading an epoch that takes a chunk of one large file
// instead of whole files. See chunk.go for why and how a file is split.

// epochPlan is what one epoch reads: whole files, or one chunk of a file
// that does not fit the node's memory bound. Never both: an epoch that
// falls back to chunks holds a whole chunk, so it takes nothing else.
type epochPlan struct {
	files   []fileEntry  // whole files, in key order
	partial *partialRead // the file a chunk is read of, as it stood before
}

// planEpoch decides what the epoch after state reads. added are the new
// files a listing found, in the order the epoch would read them.
//
// A file the source is already partway through comes first: it is finished
// before anything else is started, so the input is read in the order it was
// written and only ever one file is half-read.
func planEpoch(cfg config, formatName string, state readState, added []fileEntry) epochPlan {
	switch {
	case state.Partial != nil:
		return epochPlan{partial: state.Partial}
	case len(added) > 0 && cfg.splits(added[0].Size, formatName):
		return epochPlan{partial: &partialRead{File: added[0]}}
	default:
		return epochPlan{files: added}
	}
}

// chunked reports whether the plan reads a chunk instead of whole files.
func (plan epochPlan) chunked() bool { return plan.partial != nil }

// readChunk reads the plan's chunk and returns its bytes and the read state
// after it, which is nil when the chunk finishes the file.
func (plan epochPlan) readChunk(ctx context.Context, bucket storage.Bucket, cfg config, formatName string,
	errorf func(string, ...any) error) ([]byte, *partialRead, error) {
	return nextChunk(ctx, bucket, cfg, *plan.partial, quotedFields(formatName), errorf)
}

// advance returns the read state after an epoch that read the plan's chunk
// and ended with after, and the files the epoch recorded as read whole.
//
// A chunk that finishes its file records the file as read, which puts it in
// the recent set and lets a later listing pass the watermark over it. A
// chunk that does not finish it records nothing: the file stays outside the
// offset's file sets, and the next listing finds it again.
func (plan epochPlan) advance(scan *walk, after *partialRead) (readState, []readSetEntry) {
	return plan.advanceDropping(scan, after, false)
}

// advanceDropping is advance for an epoch that may have left the rest of
// the file out instead of reading it (permissive SkipFile): dropped
// finishes the file without reading it, and the offset says so, so that a
// replay of the epoch reads nothing of the file either.
func (plan epochPlan) advanceDropping(scan *walk, after *partialRead, dropped bool) (readState, []readSetEntry) {
	var read []fileEntry
	if after == nil {
		read = []fileEntry{plan.partial.File}
	}
	// The listing found files this epoch does not read, so it cannot move
	// the watermark or restate its summary.
	scan.leaveUnread()
	state, passed := scan.next(read)
	state.Partial = after
	if dropped {
		state.Dropped = plan.partial.File.Key
	}
	return state, passed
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

// epochRange returns the byte range of a file that the epoch (from, upto]
// reads, when it reads part of one. The range is what the two offsets
// record, never worked out again from the file, so a replay after a crash
// reads exactly the bytes the epoch read.
func epochRange(from, upto readState, errorf func(string, ...any) error) (rng fileRange, reads bool, err error) {
	notASubset := func() (fileRange, bool, error) {
		return fileRange{}, false, errorf("read range: the from offset is not a subset of the to offset")
	}
	switch {
	case upto.Partial != nil:
		start, lines := int64(0), int64(0)
		if from.Partial != nil {
			if from.Partial.File.Key != upto.Partial.File.Key {
				return notASubset()
			}
			start, lines = from.Partial.Done, from.Partial.Lines
		}
		if start >= upto.Partial.Done {
			return notASubset()
		}
		return fileRange{file: upto.Partial.File, start: start, end: upto.Partial.Done, lines: lines}, true, nil
	case from.Partial != nil:
		if upto.Dropped == from.Partial.File.Key {
			// The epoch gave up on the file instead of reading the rest
			// of it, so it read nothing at all.
			return fileRange{}, false, nil
		}
		// The epoch read the rest of the file, so the file is read whole
		// and the offset after it records no partial read.
		part := from.Partial
		if !contains(upto.Recent, part.File.Key) {
			return notASubset()
		}
		return fileRange{file: part.File, start: part.Done, end: part.File.Size, lines: part.Lines}, true, nil
	}
	return fileRange{}, false, nil
}

// withoutRange returns the files without the one the range reads: an epoch
// that finishes a file records it as read, and the file entries alone
// cannot say that only its last chunk was read in this epoch.
func withoutRange(files []fileEntry, rng fileRange, reads bool) []fileEntry {
	if !reads {
		return files
	}
	out := files[:0:0]
	for _, entry := range files {
		if entry.Key != rng.file.Key {
			out = append(out, entry)
		}
	}
	return out
}

// rangeSize is the bytes a range covers, 0 when the epoch reads no range.
func rangeSize(rng fileRange, reads bool) int64 {
	if !reads {
		return 0
	}
	return rng.size()
}

// withoutKey returns the files without the one under key ("" keeps them
// all): the file a permissive ingestion gave up on is finished with, and
// the epoch that gave up on it read none of it.
func withoutKey(files []fileEntry, key string) []fileEntry {
	if key == "" {
		return files
	}
	out := files[:0:0]
	for _, entry := range files {
		if entry.Key != key {
			out = append(out, entry)
		}
	}
	return out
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
	whole := make([]byte, 0, len(header)+len(body))
	whole = append(whole, header...)
	whole = append(whole, body...)
	// The header is one record in front of the range, so a line number in
	// whole is one too high for the file, on top of the lines before the
	// range.
	return whole, rng.lines - int64(linesIn(header)), nil
}

// chunkCache keeps the bytes of the chunk that planning the epoch read, so
// that reading the epoch does not fetch them again. It holds one chunk,
// which the memory bound limits, and the read takes it away.
type chunkCache struct {
	mutex sync.Mutex
	epoch []byte // the offset the epoch these bytes belong to ends at
	data  []byte
}

func (cache *chunkCache) put(epoch, data []byte) {
	cache.mutex.Lock()
	defer cache.mutex.Unlock()
	cache.epoch, cache.data = bytes.Clone(epoch), data
}

// take returns the bytes kept for the epoch ending at that offset, and
// forgets them.
func (cache *chunkCache) take(epoch []byte) []byte {
	cache.mutex.Lock()
	defer cache.mutex.Unlock()
	if !bytes.Equal(cache.epoch, epoch) {
		return nil
	}
	data := cache.data
	cache.epoch, cache.data = nil, nil
	return data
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

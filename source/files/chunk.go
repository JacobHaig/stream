package files

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/uhstray-io/stream/internal/filetiming"
	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/storage"
)

// Reading a file that does not fit the node's memory bound.
//
// The fast path reads a whole file into one buffer. It is the quickest way
// to read a file, but a file larger than the memory the node may use cannot
// be read that way at all. Such a file is read in chunks, one after another
// within one epoch, so the node holds one chunk and the file is still
// committed whole or not at all (split.go runs the epoch; ADR-0025 says
// why). Nothing has to be configured for this to happen: the source
// compares the file's size with the node's bound (see nodemem) and decides
// for itself.
//
// This file says where a chunk ends. It ends at a record boundary, so the
// records of the chunks are exactly the records of the file, in the same
// order, and the rows are those of the fast path. The boundaries follow
// from the file and the bound alone and no offset holds them: an epoch that
// fails or is cut short by a crash starts the file again from its first
// byte, and may do so under another bound.
//
// Chunks need a format whose records are separated by newlines, which is
// every format this package reads: JSON Lines and CSV. A format without
// that property is read whole.

// readCursor is how far through a file a read has got: the bytes before
// Done have been read, and the next piece starts there. Done is always a
// record boundary, so a record is never split across two pieces.
//
// It lives for one epoch and reaches no offset. An epoch reads a file
// whole, however large the file is, so between epochs there is no such
// thing as a file read halfway.
type readCursor struct {
	// File is the file, with the size and version it had when the first
	// piece was read. A file that no longer matches it has changed, which
	// is the error a changed file is anywhere else.
	File fileEntry
	// Done is how many bytes of the file have been read.
	Done int64
	// Lines is how many lines lie before Done, so that a decode error in a
	// later piece is numbered from the start of the file and not from the
	// start of the piece.
	Lines int64
}

// remaining is how many bytes of the file are still to read.
func (part *readCursor) remaining() int64 {
	if part == nil {
		return 0
	}
	return part.File.Size - part.Done
}

// maxHeaderBytes is how far into a CSV file the source looks for the end of
// the header record. A header longer than this is not a header anyone
// meant to write.
const maxHeaderBytes = 1 << 20

// chunkable reports whether a format can be read in chunks: its records are
// separated by newlines, so a chunk can end at a record boundary. The names
// are those of files.Format ("json", "csv") and of format.Codec ("jsonl",
// "csv").
func chunkable(formatName string) bool {
	switch formatName {
	case "json", "jsonl", "csv":
		return true
	}
	return false
}

// quotedFields reports whether a format has quoted fields that may hold a
// newline, so that not every newline ends a record. CSV has them. JSON
// Lines does not: a newline inside a JSON string is written escaped, so
// every raw newline in the file ends a record.
func quotedFields(formatName string) bool { return formatName == "csv" }

// scanRecords walks window, which begins at a record boundary, and calls
// each with the end of every complete record in it (the position just past
// the record's newline). It stops early when each returns false.
//
// In a format without quoted fields every newline ends a record. With them
// (CSV) a newline inside a quoted field does not, so the walk tracks
// whether it is inside one: a quote opens or closes a quoted field, and a
// doubled quote inside one is a quote in the data. That is exactly the
// shape of well-formed CSV, whatever its field separator, so the walk needs
// no separator to follow it. Input that is not well formed (a quote that
// never closes) is a decode error wherever the boundary falls, and the
// ingestion mode decides what happens to it.
func scanRecords(window []byte, quoted bool, each func(end int) bool) {
	if !quoted {
		for at := 0; at < len(window); {
			next := bytes.IndexByte(window[at:], '\n')
			if next < 0 {
				return
			}
			at += next + 1
			if !each(at) {
				return
			}
		}
		return
	}
	inQuotes := false
	for at := 0; at < len(window); at++ {
		switch window[at] {
		case '"':
			if inQuotes && at+1 < len(window) && window[at+1] == '"' {
				at++ // a doubled quote is a quote in the data
				continue
			}
			inQuotes = !inQuotes
		case '\n':
			if !inQuotes && !each(at+1) {
				return
			}
		}
	}
}

// lastRecordEnd returns the end of the last complete record in window,
// which begins at a record boundary, or 0 when the window holds none.
func lastRecordEnd(window []byte, quoted bool) int {
	last := 0
	scanRecords(window, quoted, func(end int) bool {
		last = end
		return true
	})
	return last
}

// firstRecordEnd returns the end of the first complete record in window,
// which begins at a record boundary, or 0 when the window holds none.
func firstRecordEnd(window []byte, quoted bool) int {
	first := 0
	scanRecords(window, quoted, func(end int) bool {
		first = end
		return false
	})
	return first
}

// headerRecordEnd is where the prefix of a file ends that holds its header
// record: the first record that is not blank, and every blank line before
// it. A CSV reader passes over a blank line rather than taking it as a
// header of one empty column, so a chunk re-prepended with a prefix that
// stopped at a blank line would lose its own first record to the header.
// It returns 0 when no such record ends inside the window.
func headerRecordEnd(window []byte, quoted bool) int {
	header := 0
	start := 0
	scanRecords(window, quoted, func(end int) bool {
		if blankRecord(window[start:end]) {
			start = end
			return true
		}
		header = end
		return false
	})
	return header
}

// blankRecord reports whether a record holds nothing a reader would take
// as a field: a bare line ending, with or without a carriage return.
func blankRecord(record []byte) bool {
	return bytes.Equal(record, newline) || bytes.Equal(record, []byte("\r\n")) || bytes.Equal(record, []byte("\r"))
}

// memoryBound is the node's memory bound: how many bytes of source data
// this source may hold at once. MemoryBound sets it; with nothing set the
// node's own memory decides (see nodemem.Detect).
func (cfg *config) memoryBound() nodemem.Bound {
	if cfg.bound.Bytes > 0 {
		return cfg.bound
	}
	return nodemem.Detect()
}

// within returns the configuration with its memory bound brought down to
// the share of the engine's memory limit that ctx carries, if it does (see
// nodemem.WithShare). Everything that plans or reads goes through it, so an
// engine's limit acts on a source exactly as MemoryBound does.
func (cfg config) within(ctx context.Context) config {
	cfg.bound = cfg.memoryBound().Within(ctx)
	return cfg
}

// raiseBound says how to give the source more memory.
func (cfg *config) raiseBound() string {
	if cfg.memoryBound().From == nodemem.OriginShare {
		return "engine.MemoryLimit"
	}
	return "files.MemoryBound"
}

// epochBytes is how many bytes of file are in memory at a time: the budget
// set with MaxBytesPerEpoch, never more than the node's memory bound. It is
// both the size of a chunk and the limit on the whole files an epoch takes.
// The one file an epoch reads in chunks may be any size.
func (cfg *config) epochBytes() int64 {
	bound := cfg.memoryBound().Bytes
	if cfg.maxBytes > 0 && cfg.maxBytes < bound {
		return cfg.maxBytes
	}
	return bound
}

// splits reports whether a file of this size has to be read in chunks: it
// does not fit the node's memory bound, and the format allows it.
//
// The test is the bound and not the per-epoch budget. A file that fits the
// bound is read whole even when it is larger than the budget, because one
// read is faster than several and the node can afford it; that is the rule
// the source has always followed ("an epoch always takes at least one
// file"), and it is the fast path.
func (cfg *config) splits(size int64, formatName string) bool {
	return chunkable(formatName) && !cfg.memoryBound().Fits(size)
}

// nextChunk reads the chunk of part.File that starts at part.Done and
// returns its bytes and the read state after it, which is nil when the
// chunk reaches the end of the file.
//
// The chunk is at most epochBytes long and ends at a record boundary. A
// chunk that holds no complete record means one record is larger than the
// bound, which no chunking can fix: that is an error naming the file and
// the bound.
func nextChunk(ctx context.Context, bucket storage.Bucket, cfg config, part readCursor, quoted bool,
	errorf func(string, ...any) error) (data []byte, after *readCursor, err error) {
	size := part.File.Size
	if part.Done < 0 || part.Done >= size {
		return nil, nil, errorf("file %s: the offset says %d bytes of %d were read, which is not a chunk to read", part.File.Key, part.Done, size)
	}
	want := min(cfg.epochBytes(), size-part.Done)
	data, err = readRange(ctx, bucket, part.File, part.Done, want, errorf)
	if err != nil {
		return nil, nil, err
	}
	if part.Done+want >= size {
		return data, nil, nil // the last chunk ends where the file does
	}
	end := lastRecordEnd(data, quoted)
	if end == 0 {
		return nil, nil, errorf("file %s: no record ends in the %d bytes at offset %d, so the file cannot be read in chunks: one record is larger than the node's memory bound of %s. Raise it with %s",
			part.File.Key, want, part.Done, cfg.memoryBound(), cfg.raiseBound())
	}
	data = data[:end]
	return data, &readCursor{File: part.File, Done: part.Done + int64(end),
		Lines: part.Lines + int64(bytes.Count(data, newline))}, nil
}

var newline = []byte{'\n'}

// headerOf returns the prefix through the CSV header, including any
// leading blank lines. Pieces after that prefix need a copy of it.
func headerOf(ctx context.Context, bucket storage.Bucket, file fileEntry, errorf func(string, ...any) error) ([]byte, error) {
	want := min(int64(maxHeaderBytes), file.Size)
	if want <= 0 {
		return nil, nil
	}
	window, err := readRange(ctx, bucket, file, 0, want, errorf)
	if err != nil {
		return nil, err
	}
	end := headerRecordEnd(window, true)
	if end == 0 && want == file.Size {
		// Blank lines alone or a final header without a newline.
		return window, nil
	}
	if end == 0 {
		return nil, errorf("file %s: no header record ends in its first %d bytes", file.Key, want)
	}
	return window[:end], nil
}

// readRange reads [offset, offset+length) of file, after checking that the
// file still matches the size and version the offset recorded for it. It is
// fetchBytes for part of a file; a backend that can read a byte range does
// so, and one that cannot reads from the start and throws the rest away
// (see storage.OpenRange).
func readRange(ctx context.Context, bucket storage.Bucket, file fileEntry, offset, length int64,
	errorf func(string, ...any) error) ([]byte, error) {
	timings, started := filetiming.Start()
	data, err := readRangeBytes(ctx, bucket, file, offset, length, errorf)
	timings.AddFetch(started, int64(len(data)))
	return data, err
}

func readRangeBytes(ctx context.Context, bucket storage.Bucket, file fileEntry, offset, length int64,
	errorf func(string, ...any) error) ([]byte, error) {
	info, err := bucket.Stat(ctx, file.Key)
	if err != nil {
		return nil, plannedFileError(errorf, file, err)
	}
	if now := entryOf(info); !sameFile(file, now) {
		return nil, changed(errorf, file, now)
	}
	reader, err := storage.OpenRange(ctx, bucket, file.Key, offset, length)
	if err != nil {
		return nil, plannedFileError(errorf, file, err)
	}
	defer reader.Close()
	data := make([]byte, length)
	read, err := io.ReadFull(reader, data)
	switch {
	case errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF):
		// The file is shorter than the offset said, so it changed.
		shorter := file
		shorter.Size = offset + int64(read)
		return nil, changed(errorf, file, shorter)
	case err != nil:
		return nil, errorf("read %s: %w", file.Key, err)
	}
	return data, nil
}

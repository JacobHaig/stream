package table

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// partRows is the number of changes in one part of a dynamic data file.
// The parts of a file are encoded at the same time. It is one block of
// the version 2 format, so a part is one block and the bytes of a file
// never depend on how its parts were scheduled.
const partRows = rowblock.BlockChanges

// rowFileVersion is the format version new dynamic data files are
// written in: rowblock.Version, the columnar block format, or 1 for the
// JSON Lines of before. Files of both versions are always read, whatever
// this says; it exists so that a test can write an old file, and so that
// a write can be put back to version 1 without a revert.
var rowFileVersion = rowblock.Version

// writeRowsFile writes the changes of rows, read against schema, to a new
// data file at path. Changes with weight 0 are skipped; if none is left,
// no file is created and the result is zero. A row that does not fit
// schema fails the write, and nothing is stored.
//
// The file is the change lines of rows in order. Parts of partRows changes
// are encoded at the same time (see rowsBody), so the bytes are the same
// at any GOMAXPROCS. They are streamed into Bucket.Put: the content is
// never held in memory as a whole (backends that need the whole body, such
// as S3, still read it into memory once).
func (s *store) writeRowsFile(ctx context.Context, path string, schema *row.Schema, rows zset.Batch[row.Row]) (AddFile, counts, error) {
	if !slices.ContainsFunc(rows, func(c zset.Change[row.Row]) bool { return c.Weight != 0 }) {
		return AddFile{}, counts{}, nil
	}
	body := newRowsBody(schema, rows)
	defer body.stop()
	err := s.b.Put(ctx, path, body)
	switch {
	case body.err != nil:
		return AddFile{}, counts{}, s.errorf("commit rows: %w", body.err)
	case err != nil:
		return AddFile{}, counts{}, s.errorf("write data file %s: %w", path, err)
	case !body.eof:
		return AddFile{}, counts{}, s.errorf("write data file %s: the storage stopped reading before the end", path)
	}
	return AddFile{Path: path, Rows: body.n.changes, Bytes: body.size}, body.n, nil
}

// rowsBody is the content of a dynamic data file as an io.Reader. Its
// parts are encoded by up to GOMAXPROCS goroutines, at most two per
// goroutine ahead of the reader, and read in order. WriteTo writes each
// part with one call. Part 0 carries the file header.
type rowsBody struct {
	schema *row.Schema
	rows   zset.Batch[row.Row]
	parts  int

	// With more than one worker: part i's result arrives on done[i]. A
	// worker takes a token before it starts a part, and the reader gives
	// it back when it reads that part.
	done    []chan encodedPart
	tokens  chan struct{}
	started atomic.Int64
	quit    chan struct{}
	wg      sync.WaitGroup

	serial *partEncoder // the encoder of a body with no workers

	next int         // the next part to read
	cur  encodedPart // the part being read
	rest []byte      // its bytes not read yet
	n    counts      // the changes of the parts read
	size int64       // the bytes of the parts read
	err  error       // the first encode error
	eof  bool        // every part was read
}

// encodedPart is one encoded part; buf comes from partBuffers.
type encodedPart struct {
	buf *[]byte
	n   counts
	err error
}

var partBuffers = sync.Pool{New: func() any { return new([]byte) }}

func newRowsBody(schema *row.Schema, rows zset.Batch[row.Row]) *rowsBody {
	b := &rowsBody{schema: schema, rows: rows, parts: (len(rows) + partRows - 1) / partRows}
	workers := min(runtime.GOMAXPROCS(0), b.parts)
	if workers <= 1 {
		return b // encoded by the reader, part by part
	}
	b.done = make([]chan encodedPart, b.parts)
	for i := range b.done {
		b.done[i] = make(chan encodedPart, 1)
	}
	b.tokens = make(chan struct{}, 2*workers)
	b.quit = make(chan struct{})
	for range workers {
		b.wg.Go(b.work)
	}
	return b
}

// work encodes the next part to start until none is left or stop. The
// encoder is this goroutine's own, so its buffers are reused from one
// part to the next and nothing is shared.
func (b *rowsBody) work() {
	encoder := partEncoders.Get().(*partEncoder)
	defer partEncoders.Put(encoder)
	for {
		select {
		case b.tokens <- struct{}{}:
		case <-b.quit:
			return
		}
		i := int(b.started.Add(1) - 1)
		if i >= b.parts {
			return
		}
		b.done[i] <- b.encode(encoder, i)
	}
}

// partEncoder is what encoding one part needs beyond its output buffer:
// the block encoder and the changes of the part that are kept. Both
// hold a buffer for every column of a block, which is most of what
// encoding allocates, so they are pooled and live past one file.
type partEncoder struct {
	blocks rowblock.Encoder
	keep   zset.Batch[row.Row]
}

var partEncoders = sync.Pool{New: func() any { return new(partEncoder) }}

// encode encodes part i, which is one block of the file, and the file
// header when i is 0. A panic becomes the part's error, so that Put
// fails and stores nothing.
func (b *rowsBody) encode(encoder *partEncoder, i int) (p encodedPart) {
	buf := partBuffers.Get().(*[]byte)
	defer func() {
		if r := recover(); r != nil {
			partBuffers.Put(buf)
			p = encodedPart{err: fmt.Errorf("encoding panicked: %v", r)}
		}
	}()
	part := b.rows[i*partRows : min((i+1)*partRows, len(b.rows))]
	data := (*buf)[:0]
	if cap(data) == 0 {
		data = make([]byte, 0, 32*len(part)) // a guess; wider rows grow it
	}
	if rowFileVersion != rowblock.Version {
		for _, c := range part {
			if c.Weight == 0 {
				continue
			}
			if err := checkFits(b.schema, c.Row); err != nil {
				partBuffers.Put(buf)
				return encodedPart{err: err}
			}
			data = appendRowLine(data, c.Weight, c.Row)
			p.n.add(c.Weight)
		}
		*buf = data
		p.buf = buf
		return p
	}
	if i == 0 {
		data = rowblock.AppendHeader(data)
	}
	encoder.keep = encoder.keep[:0]
	for _, c := range part {
		if c.Weight == 0 {
			continue
		}
		if err := checkFits(b.schema, c.Row); err != nil {
			partBuffers.Put(buf)
			return encodedPart{err: err}
		}
		encoder.keep = append(encoder.keep, c)
		p.n.add(c.Weight)
	}
	if len(encoder.keep) > 0 {
		var err error
		if data, err = rowblock.AppendBlocks(data, &encoder.blocks, encoder.keep); err != nil {
			partBuffers.Put(buf)
			return encodedPart{err: err}
		}
	}
	*buf = data
	p.buf = buf
	return p
}

// advance makes the next part the current one. It returns io.EOF after
// the last part, and the encode error of a part that failed.
func (b *rowsBody) advance() error {
	if b.cur.buf != nil {
		partBuffers.Put(b.cur.buf)
		b.cur.buf = nil
	}
	if b.err != nil {
		return b.err
	}
	if b.next == b.parts {
		b.eof = true
		return io.EOF
	}
	var p encodedPart
	if b.done == nil {
		if b.serial == nil {
			b.serial = partEncoders.Get().(*partEncoder)
		}
		p = b.encode(b.serial, b.next)
	} else {
		p = <-b.done[b.next]
		<-b.tokens
	}
	b.next++
	if p.err != nil {
		b.err = p.err
		return p.err
	}
	b.cur, b.rest = p, *p.buf
	b.n.changes += p.n.changes
	b.n.added += p.n.added
	b.n.removed += p.n.removed
	b.size += int64(len(b.rest))
	return nil
}

// Read implements io.Reader.
func (b *rowsBody) Read(p []byte) (int, error) {
	for len(b.rest) == 0 {
		if err := b.advance(); err != nil {
			return 0, err
		}
	}
	n := copy(p, b.rest)
	b.rest = b.rest[n:]
	return n, nil
}

// WriteTo implements io.WriterTo: it writes each part with one call.
func (b *rowsBody) WriteTo(w io.Writer) (int64, error) {
	var total int64
	for {
		if len(b.rest) > 0 {
			n, err := w.Write(b.rest)
			total += int64(n)
			b.rest = b.rest[n:]
			if err != nil {
				return total, err
			}
		}
		if err := b.advance(); errors.Is(err, io.EOF) {
			return total, nil
		} else if err != nil {
			return total, err
		}
	}
}

// stop ends the workers, which may still be encoding parts that will not
// be read (the write failed).
func (b *rowsBody) stop() {
	if b.quit != nil {
		close(b.quit)
		b.wg.Wait()
	}
	if b.serial != nil {
		partEncoders.Put(b.serial)
		b.serial = nil
	}
	if b.cur.buf != nil {
		partBuffers.Put(b.cur.buf)
		b.cur.buf = nil
	}
}

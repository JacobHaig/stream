package table

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// rowBlockSize is the size of the pieces of a data file that
// eachRowBlock decodes at the same time. Tests lower it.
var rowBlockSize = 1 << 20

// firstBlockSize is the size of the first piece of a file, smaller so
// that reading a small file (most data files) does not cost a large
// buffer.
const firstBlockSize = 64 << 10

// dataFormat is how one version of the data-file format is read: where
// its whole records end in a buffer, and how a goroutine decodes them.
type dataFormat struct {
	// whole returns how many leading bytes of data are whole records, 0
	// when none is. atEnd says the bytes are the end of the file, where
	// a reader may accept a record that has no terminator.
	whole func(data []byte, atEnd bool) int
	// decode returns a decoder for one goroutine. Its first argument is
	// the bytes, the second how many records come before them (for error
	// messages), and the third what to append to.
	decode func() func([]byte, int, zset.Batch[row.Row]) (zset.Batch[row.Row], error)
	// count is how many records are in a piece, for the record numbers
	// of later error messages.
	count func(data []byte) int
}

// lineFormat is version 1: one JSON change per line.
var lineFormat = dataFormat{
	whole: func(data []byte, atEnd bool) int {
		if atEnd {
			return len(data) // a last line may have no newline
		}
		return bytes.LastIndexByte(data, '\n') + 1
	},
	decode: func() func([]byte, int, zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
		var decoder rowDecoder
		return decoder.decodeLines
	},
	count: func(data []byte) int { return bytes.Count(data, []byte{'\n'}) },
}

// blockFormat is version 2: length-prefixed columnar blocks.
var blockFormat = dataFormat{
	whole: func(data []byte, _ bool) int { return rowblock.WholeBlocks(data) },
	decode: func() func([]byte, int, zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
		var decoder rowblock.Decoder
		return func(data []byte, _ int, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
			err := rowblock.EachBlock(data, func(body []byte) error {
				next, err := decoder.AppendBlock(body, into)
				into = next
				return err
			})
			return into, err
		}
	},
	count: func([]byte) int { return 0 },
}

// errStopEarly ends a read that has what it came for. It never leaves
// the package.
var errStopEarly = errors.New("table: enough changes read")

// eachRowBlock reads the changes of the data file r and calls f with
// them, in file order, a piece at a time. f may keep the batch. A piece
// is whole records, so f never sees half a change.
//
// The file's version is taken from its first bytes: a version 2 file
// starts with the rowblock magic, anything else is version 1 JSON
// Lines, so a table written before this reads unchanged.
//
// One goroutine reads the file in pieces, up to GOMAXPROCS (at most 8)
// decode them, and f gets them in order. The changes and their order are
// the same at any GOMAXPROCS. A file that fits in the first piece is
// decoded on the calling goroutine.
func eachRowBlock(ctx context.Context, reading io.Reader, use func(zset.Batch[row.Row]) error) error {
	format, rest, err := sniffFormat(reading)
	if err != nil {
		return err
	}
	return eachRowBlockIn(ctx, format, rest, use)
}

// eachRowBlockIn is eachRowBlock once the format is known and the bytes
// it was read from are back in front of the rest.
func eachRowBlockIn(ctx context.Context, format dataFormat, rest io.Reader, use func(zset.Batch[row.Row]) error) error {
	workers := min(runtime.GOMAXPROCS(0), 8)
	first, err := readBlock(rest, format, nil, nil)
	if err != nil {
		return err
	}
	if first.last || workers < 2 {
		return eachBlockSerial(rest, format, first, use)
	}

	type job struct {
		blk  block
		rows zset.Batch[row.Row]
		err  error
		done chan struct{}
	}
	stop := make(chan struct{})
	order := make(chan *job, 2*workers) // bounds how far reading runs ahead
	jobs := make(chan *job)
	free := make(chan []byte, 2*workers+2)
	var wg sync.WaitGroup
	defer func() {
		close(stop)
		for range order { // let the reader finish
		}
		wg.Wait()
	}()
	for range workers {
		wg.Go(func() {
			decode := format.decode()
			for next := range jobs {
				next.rows, next.err = decode(next.blk.data, next.blk.line, nil)
				select {
				case free <- next.blk.buf:
				default:
				}
				close(next.done)
			}
		})
	}
	wg.Go(func() {
		defer close(jobs)
		defer close(order)
		blk := first
		for {
			next := &job{blk: blk, done: make(chan struct{})}
			select {
			case order <- next:
			case <-stop:
				return
			}
			select {
			case jobs <- next:
			case <-stop:
				return
			}
			if blk.last {
				return
			}
			var buf []byte
			select {
			case buf = <-free:
			default:
			}
			after, err := readBlock(rest, format, &blk, buf)
			if err != nil {
				failed := &job{err: err, done: make(chan struct{})}
				close(failed.done)
				select {
				case order <- failed:
				case <-stop:
				}
				return
			}
			blk = after
		}
	})
	for next := range order {
		select {
		case <-next.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if next.err != nil {
			return next.err
		}
		if len(next.rows) > 0 {
			if err := use(next.rows); err != nil {
				return err
			}
		}
	}
	return nil
}

// sniffFormat reads a file's first bytes and says which version wrote
// it. The bytes it read are put back in front of the rest.
func sniffFormat(reading io.Reader) (dataFormat, io.Reader, error) {
	head := make([]byte, rowblock.HeaderLen)
	read, err := io.ReadFull(reading, head)
	head = head[:read]
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		// A short file is version 1: it has no room for a header.
	case err != nil:
		return dataFormat{}, nil, err
	}
	if rowblock.IsBlockFile(head) {
		if _, err := rowblock.CheckHeader(head); err != nil {
			return dataFormat{}, nil, err
		}
		return blockFormat, reading, nil
	}
	return lineFormat, io.MultiReader(bytes.NewReader(head), reading), nil
}

// eachBlockSerial decodes blk and the rest of the file on this goroutine.
func eachBlockSerial(reading io.Reader, format dataFormat, blk block, use func(zset.Batch[row.Row]) error) error {
	decode := format.decode()
	var rows zset.Batch[row.Row]
	for {
		var err error
		if rows, err = decode(blk.data, blk.line, rows[:0]); err != nil {
			return err
		}
		if len(rows) > 0 {
			if err := use(rows); err != nil {
				return err
			}
			rows = nil // use may keep it
		}
		if blk.last {
			return nil
		}
		if blk, err = readBlock(reading, format, &blk, blk.buf); err != nil {
			return err
		}
	}
}

// block is a run of whole records of a data file.
type block struct {
	buf  []byte // the buffer data is in; rest follows data in it
	data []byte // whole records
	rest []byte // the start of the record that is cut off
	line int    // the number of records before data
	last bool   // data ends the file
}

// readBlock reads the piece after prev (nil: the first piece) into buf,
// which is reused when it is big enough. buf may be prev.buf once
// nothing reads prev.data any more: the start of the cut-off record is
// moved to the front of it first (copy allows the overlap). A record
// longer than rowBlockSize makes the piece as long as the record.
func readBlock(reading io.Reader, format dataFormat, prev *block, buf []byte) (block, error) {
	var out block
	var carry []byte
	if prev != nil {
		out.line = prev.line + format.count(prev.data)
		carry = prev.rest
	}
	size := max(rowBlockSize, 2*len(carry))
	if prev == nil {
		size = min(rowBlockSize, firstBlockSize)
	}
	if cap(buf) < size {
		buf = make([]byte, size)
	}
	buf = buf[:cap(buf)]
	filled := copy(buf, carry)
	for {
		read, err := io.ReadFull(reading, buf[filled:])
		filled += read
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			out.buf, out.data, out.last = buf, buf[:filled], true
			if whole := format.whole(buf[:filled], true); whole != filled {
				return out, fmt.Errorf("the file ends in the middle of a change")
			}
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if whole := format.whole(buf[:filled], false); whole > 0 {
			out.buf, out.data, out.rest = buf, buf[:whole], buf[whole:filled]
			return out, nil
		}
		// No record ends in the buffer: grow it.
		buf = append(buf, make([]byte, len(buf))...)
		buf = buf[:cap(buf)]
	}
}

// decodeLines appends the changes of non-zero weight of the change lines
// in p to into. line is the number of lines before p, for error messages.
// Blank lines are skipped.
func (d *rowDecoder) decodeLines(p []byte, line int, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	for len(p) > 0 {
		var l []byte
		if i := bytes.IndexByte(p, '\n'); i >= 0 {
			l, p = p[:i], p[i+1:]
		} else {
			l, p = p, nil
		}
		line++
		l = bytes.TrimSpace(l)
		if len(l) == 0 {
			continue
		}
		r, w, ok := d.fast(l)
		if !ok {
			var err error
			if r, w, err = d.slow(l); err != nil {
				return nil, fmt.Errorf("change %d: %w", line, err)
			}
		}
		if w != 0 {
			into = append(into, zset.Change[row.Row]{Row: r, Weight: w})
		}
	}
	return into, nil
}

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
	"github.com/uhstray-io/stream/zset"
)

// rowBlockSize is the size of the blocks of change lines that
// eachRowBlock decodes at the same time. Tests lower it.
var rowBlockSize = 1 << 20

// firstBlockSize is the size of the first block of a file, smaller so that
// reading a small file (most data files) does not cost a large buffer.
const firstBlockSize = 64 << 10

// eachRowBlock reads the change lines of the data file r and calls f with
// its changes of non-zero weight, in file order, a block at a time. f may
// keep the batch.
//
// One goroutine reads the file in blocks of whole lines, up to GOMAXPROCS
// (at most 8) decode the blocks, and f gets them in order. The changes
// and their order are those a rowDecoder gives, at any GOMAXPROCS. A file
// that fits in the first block is decoded on the calling goroutine.
func eachRowBlock(ctx context.Context, r io.Reader, f func(zset.Batch[row.Row]) error) error {
	workers := min(runtime.GOMAXPROCS(0), 8)
	first, err := readBlock(r, nil, nil)
	if err != nil {
		return err
	}
	if first.last || workers < 2 {
		return eachBlockSerial(r, first, f)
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
			var d rowDecoder
			for j := range jobs {
				j.rows, j.err = d.decodeLines(j.blk.data, j.blk.line, nil)
				select {
				case free <- j.blk.buf:
				default:
				}
				close(j.done)
			}
		})
	}
	wg.Go(func() {
		defer close(jobs)
		defer close(order)
		blk := first
		for {
			j := &job{blk: blk, done: make(chan struct{})}
			select {
			case order <- j:
			case <-stop:
				return
			}
			select {
			case jobs <- j:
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
			next, err := readBlock(r, &blk, buf)
			if err != nil {
				j := &job{err: err, done: make(chan struct{})}
				close(j.done)
				select {
				case order <- j:
				case <-stop:
				}
				return
			}
			blk = next
		}
	})
	for j := range order {
		select {
		case <-j.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		if j.err != nil {
			return j.err
		}
		if len(j.rows) > 0 {
			if err := f(j.rows); err != nil {
				return err
			}
		}
	}
	return nil
}

// eachBlockSerial decodes blk and the rest of r on this goroutine.
func eachBlockSerial(r io.Reader, blk block, f func(zset.Batch[row.Row]) error) error {
	var d rowDecoder
	var rows zset.Batch[row.Row]
	for {
		var err error
		if rows, err = d.decodeLines(blk.data, blk.line, rows[:0]); err != nil {
			return err
		}
		if len(rows) > 0 {
			if err := f(rows); err != nil {
				return err
			}
			rows = nil // f may keep it
		}
		if blk.last {
			return nil
		}
		if blk, err = readBlock(r, &blk, blk.buf); err != nil {
			return err
		}
	}
}

// block is a run of whole change lines of a data file.
type block struct {
	buf  []byte // the buffer data is in; rest follows data in it
	data []byte // whole lines
	rest []byte // the start of the next line
	line int    // the number of lines before data
	last bool   // data ends the file
}

// readBlock reads the block after prev (nil: the first block) into buf,
// which is reused when it is big enough. buf may be prev.buf once nothing
// reads prev.data any more: the start of the next line is moved to the
// front of it first (copy allows the overlap). A line longer than
// rowBlockSize makes the block as long as the line.
func readBlock(r io.Reader, prev *block, buf []byte) (block, error) {
	var b block
	var carry []byte
	if prev != nil {
		b.line = prev.line + bytes.Count(prev.data, []byte{'\n'})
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
	n := copy(buf, carry)
	for {
		m, err := io.ReadFull(r, buf[n:])
		n += m
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			b.buf, b.data, b.last = buf, buf[:n], true
			return b, nil
		}
		if err != nil {
			return b, err
		}
		if i := bytes.LastIndexByte(buf[:n], '\n'); i >= 0 {
			b.buf, b.data, b.rest = buf, buf[:i+1], buf[i+1:n]
			return b, nil
		}
		// No line ends in the buffer: grow it.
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

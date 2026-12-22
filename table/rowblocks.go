package table

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table/internal/rowblock"
	"github.com/uhstray-io/stream/zset"
)

// rowBlockSize is the size of the pieces of a data file that
// eachRowBlock decodes at the same time. Tests lower it.
var rowBlockSize = 1 << 20

// firstBlockSize is the size of the first piece of a file, smaller so
// that reading a small file (most data files) does not cost a large
// buffer.
const firstBlockSize = 64 << 10

// errStopEarly ends a read that has what it came for. It never leaves
// the package.
var errStopEarly = errors.New("table: enough changes read")

// eachRowBlock reads the changes of the data file reading and calls use
// with them, in file order, a piece at a time. use may keep the rows but not
// the batch, which is used again. A piece is whole blocks, so use never sees
// half a change.
//
// The file must start with the header of table/internal/rowblock. Anything else,
// such as the JSON Lines that builds before protocol version 4 wrote, is
// an error: it is never decoded some other way.
//
// One goroutine reads the file in pieces, up to GOMAXPROCS (at most 8)
// decode them, and use gets them in order. The changes and their order
// are the same at any GOMAXPROCS. A file that fits in the first piece is
// decoded on the calling goroutine.
func eachRowBlock(ctx context.Context, reading io.Reader, use func(zset.Batch[row.Row]) error) error {
	head := make([]byte, rowblock.HeaderLen)
	if _, err := io.ReadFull(reading, head); errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: the file is shorter than its header", rowblock.ErrFormat)
	} else if err != nil {
		return err
	}
	if _, err := rowblock.CheckHeader(head); err != nil {
		return err
	}
	workers := min(runtime.GOMAXPROCS(0), 8)
	first, err := readBlock(reading, nil, nil)
	if err != nil {
		return err
	}
	if first.last || workers < 2 {
		return eachBlockSerial(reading, first, use)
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
	spare := make(chan zset.Batch[row.Row], 2*workers+2) // batches use is done with
	var wg sync.WaitGroup
	defer func() {
		close(stop)
		for range order { // let the reader finish
		}
		wg.Wait()
	}()
	for range workers {
		wg.Go(func() {
			decode := newBlockDecoder()
			for next := range jobs {
				var into zset.Batch[row.Row]
				select {
				case into = <-spare:
				default:
				}
				next.rows, next.err = decode(next.blk.data, into[:0])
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
			after, err := readBlock(reading, &blk, buf)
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
		select {
		case spare <- next.rows:
		default:
		}
		next.rows = nil
	}
	return nil
}

// newBlockDecoder returns a decoder for one goroutine: it appends the
// changes of the whole blocks in data to into.
func newBlockDecoder() func(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	var decoder rowblock.Decoder
	return func(data []byte, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
		err := rowblock.EachBlock(data, func(body []byte) error {
			next, err := decoder.AppendBlock(body, into)
			into = next
			return err
		})
		return into, err
	}
}

// eachBlockSerial decodes blk and the rest of the file on this goroutine.
func eachBlockSerial(reading io.Reader, blk block, use func(zset.Batch[row.Row]) error) error {
	decode := newBlockDecoder()
	var rows zset.Batch[row.Row]
	for {
		var err error
		if rows, err = decode(blk.data, rows[:0]); err != nil {
			return err
		}
		if len(rows) > 0 {
			if err := use(rows); err != nil {
				return err
			}
		}
		if blk.last {
			return nil
		}
		if blk, err = readBlock(reading, &blk, blk.buf); err != nil {
			return err
		}
	}
}

// block is a run of whole blocks of a data file.
type block struct {
	buf  []byte // the buffer data is in; rest follows data in it
	data []byte // whole blocks
	rest []byte // the start of the block that is cut off
	last bool   // data ends the file
}

// readBlock reads the piece after prev (nil: the first piece) into buf,
// which is reused when it is big enough. buf may be prev.buf once
// nothing reads prev.data any more: the start of the cut-off block is
// moved to the front of it first (copy allows the overlap). A block
// longer than rowBlockSize makes the piece as long as the block.
func readBlock(reading io.Reader, prev *block, buf []byte) (block, error) {
	var out block
	var carry []byte
	if prev != nil {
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
			if whole := rowblock.WholeBlocks(buf[:filled]); whole != filled {
				return out, fmt.Errorf("the file ends in the middle of a block")
			}
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if whole := rowblock.WholeBlocks(buf[:filled]); whole > 0 {
			out.buf, out.data, out.rest = buf, buf[:whole], buf[whole:filled]
			return out, nil
		}
		// No block ends in the buffer: grow it.
		buf = append(buf, make([]byte, len(buf))...)
		buf = buf[:cap(buf)]
	}
}

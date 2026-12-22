package deltacopy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
)

// The maintenance reads and writes files with as many lines as the copy
// has files. It reads them a line at a time and writes them as it makes
// them, so it holds a line, not a file.

// lineReader reads lines, and passes over the lines that start with a
// prefix without holding them.
type lineReader struct {
	reader *bufio.Reader
	line   []byte
}

func newLineReader(body io.Reader) lineReader {
	return lineReader{reader: bufio.NewReaderSize(body, 64<<10)}
}

// next returns the next line without its line end, io.EOF after the last
// one. A line that starts with skip is passed over; an empty skip passes
// over nothing. The line is valid until the next call.
func (lines *lineReader) next(skip string) ([]byte, error) {
	for {
		if skip != "" {
			head, _ := lines.reader.Peek(len(skip))
			if string(head) == skip {
				if err := lines.discard(); err != nil {
					return nil, err
				}
				continue
			}
		}
		lines.line = lines.line[:0]
		for {
			chunk, err := lines.reader.ReadSlice('\n')
			lines.line = append(lines.line, chunk...)
			switch {
			case errors.Is(err, bufio.ErrBufferFull):
				continue
			case errors.Is(err, io.EOF):
				if len(lines.line) == 0 {
					return nil, io.EOF
				}
				return lines.line, nil
			case err != nil:
				return nil, err
			}
			return bytes.TrimSuffix(lines.line[:len(lines.line)-1], []byte("\r")), nil
		}
	}
}

// discard reads past the end of the current line.
func (lines *lineReader) discard() error {
	for {
		_, err := lines.reader.ReadSlice('\n')
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			return nil
		}
		return err
	}
}

// putStream stores under key what write writes, as write writes it, with
// put (a bucket's Put or PutIfAbsent): the object is never whole in this
// package's memory. A failed write stores nothing, as a Bucket does when
// reading its content fails. finished reports whether write returned
// before put did; a put that fails, or finds the key taken, may stop
// reading early.
func putStream(ctx context.Context, put func(context.Context, string, io.Reader) error, key string, write func(io.Writer) error) (finished bool, err error) {
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		buffered := bufio.NewWriterSize(writer, 64<<10)
		err := write(buffered)
		if err == nil {
			err = buffered.Flush()
		}
		writer.CloseWithError(err)
		done <- err
	}()
	putErr := put(ctx, key, reader)
	reader.CloseWithError(io.ErrClosedPipe)
	writeErr := <-done
	if writeErr != nil && !errors.Is(writeErr, io.ErrClosedPipe) {
		return false, writeErr
	}
	return writeErr == nil, putErr
}

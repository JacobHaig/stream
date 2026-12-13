package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
)

// RangeOpener is the optional interface of a Bucket that can read a byte
// range of an object without reading the bytes before it.
//
// OpenRange returns a reader over the bytes [offset, offset+length) of the
// object under key. The caller must close it. The rules are the ones the
// package function OpenRange documents, and an implementation checks offset
// and length with ValidateRange, because callers can use the method
// directly.
//
// Prefer the package function OpenRange to this method: it uses the method
// when the bucket has one and reads from the start when it does not, so it
// works with every backend.
type RangeOpener interface {
	OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
}

var (
	_ RangeOpener = (*Local)(nil)
	_ RangeOpener = (*Mem)(nil)
	_ RangeOpener = (*subBucket)(nil)
)

// OpenRange returns a reader over the bytes [offset, offset+length) of the
// object under key. The caller must close it.
//
// offset must be at least 0 and length greater than 0; other values are an
// error wrapping ErrInvalidRange, never one wrapping ErrNotExist. A missing
// key is an error wrapping ErrNotExist, as it is for Open.
//
// How a range meets the end of the object is not an error, because the
// caller is the one who knows how long the object should be: an offset at
// or past the end gives a reader that reports io.EOF at once, and a range
// that runs past the end gives the bytes that are there and stops.
//
// A bucket that implements RangeOpener reads the range itself. Any other
// bucket is read from the start, with the first offset bytes thrown away,
// so the call works everywhere and costs what the backend can do.
func OpenRange(ctx context.Context, bucket Bucket, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ValidateRange(offset, length); err != nil {
		return nil, err
	}
	if ranger, ok := bucket.(RangeOpener); ok {
		return ranger.OpenRange(ctx, key, offset, length)
	}
	whole, err := bucket.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	if offset > 0 {
		if _, err := io.CopyN(io.Discard, ctxReader{ctx: ctx, r: whole}, offset); err != nil {
			whole.Close()
			if errors.Is(err, io.EOF) {
				return emptyReader(), nil // the object ends before offset
			}
			return nil, fmt.Errorf("storage: open range of %q: %w", key, err)
		}
	}
	return &boundedReader{limited: io.LimitReader(whole, length), object: whole}, nil
}

// ValidateRange reports whether offset and length name a byte range that
// OpenRange can read: an offset of at least 0 and a length greater than 0.
// A length of 0 is an error rather than an empty reader, because a caller
// that asks for no bytes has made a mistake and should hear about it. The
// error wraps ErrInvalidRange.
func ValidateRange(offset, length int64) error {
	switch {
	case offset < 0:
		return fmt.Errorf("%w: offset %d is negative", ErrInvalidRange, offset)
	case length <= 0:
		return fmt.Errorf("%w: length %d is not greater than zero", ErrInvalidRange, length)
	}
	return nil
}

// boundedReader reads at most a range's length from an open object and
// closes that object.
type boundedReader struct {
	limited io.Reader
	object  io.ReadCloser
}

func (bounded *boundedReader) Read(buf []byte) (int, error) { return bounded.limited.Read(buf) }

func (bounded *boundedReader) Close() error { return bounded.object.Close() }

// emptyReader is the reader of a range that begins at or past the end of an
// object: it reports io.EOF at once.
func emptyReader() io.ReadCloser { return io.NopCloser(bytes.NewReader(nil)) }

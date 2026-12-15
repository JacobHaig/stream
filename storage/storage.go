// Package storage defines Bucket, the object-store abstraction that pipelines
// use for source files, table data and checkpoints.
//
// A Bucket is a flat namespace of immutable-by-replacement objects addressed
// by '/'-separated keys, with the semantics of an S3 bucket: listing is a
// plain string-prefix match sorted by key, Put replaces an object atomically,
// and PutIfAbsent creates an object only if the key is free. The package ships
// two backends, a local directory (NewLocal) and an in-process map (NewMem).
// The S3 backend lives in package storage/s3.
//
// # URLs
//
// Open turns a URL into a Bucket:
//
//	/var/data/lake            a bare path: a local directory
//	file:///var/data/lake     the same, as a URL
//	mem://scratch/some/prefix an in-process bucket; the same name always
//	                          returns the same bucket in this process
//	s3://bucket/prefix?region=eu-west-1&endpoint=http://localhost:9000&path_style=true
//
// The s3 scheme is provided by package storage/s3, which registers itself with
// Register when it is imported. A program that opens s3:// URLs without
// otherwise using that package must blank-import it:
//
//	import _ "github.com/uhstray-io/stream/storage/s3"
//
// Registered s3:// buckets take their credentials from the AWS_* environment
// variables. To use explicit settings, or different settings for different
// pipelines in one process, build an Opener with s3.Opener and pass it to
// the code that opens buckets: as an option where one exists, or with
// WithOpener on the context, which Open consults. There is no process-wide
// storage configuration.
//
// # Keys
//
// Keys are non-empty UTF-8 strings of '/'-separated segments. A key may not
// start or end with '/', may not contain an empty, "." or ".." segment, a NUL
// byte or a backslash, and may be at most 1024 bytes long. ValidateKey checks
// these rules; every backend enforces them and reports violations as
// ErrInvalidKey.
//
// # Byte ranges
//
// OpenRange reads a part of an object, so that a very large file can be read
// in pieces of a size the reader chooses. A backend that can fetch a byte
// range without reading the bytes before it says so by implementing
// RangeOpener; all four backends in this package and in storage/s3 do. For
// any other Bucket, OpenRange reads from the start of the object and throws
// the first bytes away, so the call works everywhere and costs what the
// backend can do.
package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"
	"time"
	"unicode/utf8"
)

// Sentinel errors. Backends wrap them, so compare with errors.Is.
var (
	// ErrNotExist reports that no object exists under a key.
	ErrNotExist = errors.New("storage: object does not exist")
	// ErrExists reports that PutIfAbsent found an object under the key.
	ErrExists = errors.New("storage: object already exists")
	// ErrInvalidKey reports a key that breaks the rules in the package
	// documentation.
	ErrInvalidKey = errors.New("storage: invalid key")
	// ErrInvalidRange reports an offset or a length that OpenRange cannot
	// read, such as a negative offset or a length of zero.
	ErrInvalidRange = errors.New("storage: invalid byte range")
)

// MaxKeyLen is the longest key, in bytes, that ValidateKey accepts. It matches
// the S3 limit.
const MaxKeyLen = 1024

// ObjectInfo describes one stored object.
type ObjectInfo struct {
	// Key is the object's key, relative to the bucket it was listed from.
	Key string
	// Size is the object's length in bytes.
	Size int64
	// ModTime is when the object was last written, as reported by the backend.
	ModTime time.Time
	// ETag is an opaque version tag without surrounding quotes. It changes
	// when the content changes. Its format is backend specific; for S3
	// single-part uploads it is the hex MD5 of the content.
	ETag string
}

// Bucket is an object store. Implementations are safe for concurrent use.
//
// Every method checks the key with ValidateKey and honours ctx.
type Bucket interface {
	// List yields every object whose key starts with prefix, sorted by key in
	// byte order. The prefix is a plain string prefix, not a directory: "a/b"
	// matches "a/b/c" and "a/bc". An empty prefix lists the whole bucket.
	// If an error occurs it is yielded once, as the last element.
	List(ctx context.Context, prefix string) iter.Seq2[ObjectInfo, error]

	// Open returns a reader for the object's content. The caller must close
	// it. It returns an error wrapping ErrNotExist if there is no object.
	Open(ctx context.Context, key string) (io.ReadCloser, error)

	// Stat returns the object's metadata, or an error wrapping ErrNotExist.
	Stat(ctx context.Context, key string) (ObjectInfo, error)

	// Put stores the content of r under key, replacing any existing object.
	// The replacement is atomic: a concurrent reader sees the old content or
	// the new content, never a mix. If reading r fails, nothing is stored.
	Put(ctx context.Context, key string, r io.Reader) error

	// PutIfAbsent stores the content of r under key only if no object
	// exists there. Of several concurrent callers for one key, exactly one
	// succeeds; the others get an error wrapping ErrExists. This holds even
	// when callers write identical content and when the backend retries
	// requests internally. A backend may report ErrExists to a caller whose
	// write did land, but only when it cannot prove the stored object is
	// its own (see the S3 backend); it never reports success to two callers.
	// Callers that must tell those cases apart should write unique content
	// (for example a random id) and compare on ErrExists.
	PutIfAbsent(ctx context.Context, key string, r io.Reader) error

	// Delete removes the object. Deleting a missing key is not an error.
	Delete(ctx context.Context, key string) error
}

// ValidateKey reports whether key is a valid object key. The error wraps
// ErrInvalidKey.
func ValidateKey(key string) error {
	reason := keyProblem(key)
	if reason == "" {
		return nil
	}
	return fmt.Errorf("%w %q: %s", ErrInvalidKey, key, reason)
}

func keyProblem(key string) string {
	switch {
	case key == "":
		return "empty key"
	case len(key) > MaxKeyLen:
		return fmt.Sprintf("longer than %d bytes", MaxKeyLen)
	case !utf8.ValidString(key):
		return "not valid UTF-8"
	case strings.ContainsRune(key, 0):
		return "contains a NUL byte"
	case strings.ContainsRune(key, '\\'):
		return "contains a backslash"
	case strings.HasPrefix(key, "/"):
		return "starts with '/'"
	case strings.HasSuffix(key, "/"):
		return "ends with '/'"
	}
	for seg := range strings.SplitSeq(key, "/") {
		switch seg {
		case "":
			return "contains an empty segment"
		case ".", "..":
			return "contains a " + seg + " segment"
		}
	}
	return ""
}

// ctxReader fails reads once its context is done, so that a long copy stops
// promptly on cancellation.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// readAll reads r to the end, stopping early if ctx is cancelled.
func readAll(ctx context.Context, r io.Reader) ([]byte, error) {
	return io.ReadAll(ctxReader{ctx: ctx, r: r})
}

// copyCtx copies r to w, stopping early if ctx is cancelled. A reader that
// writes itself out (io.WriterTo, such as bytes.Reader) does so, with
// writes of its own size, not in 32 KiB pieces.
func copyCtx(ctx context.Context, w io.Writer, r io.Reader) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if wt, ok := r.(io.WriterTo); ok {
		return wt.WriteTo(ctxWriter{ctx: ctx, w: w})
	}
	return io.Copy(w, ctxReader{ctx: ctx, r: r})
}

// ctxWriter fails writes once its context is done.
type ctxWriter struct {
	ctx context.Context
	w   io.Writer
}

func (c ctxWriter) Write(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.w.Write(p)
}

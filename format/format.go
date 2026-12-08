// Package format provides typed row codecs that turn byte streams into rows
// of a Go type and back: JSON Lines (JSONLines) and CSV (CSV).
//
// Codecs are immutable and safe for concurrent use. Decode errors carry the
// line number as a *DecodeError.
package format

import (
	"fmt"
	"io"
	"iter"
)

// Codec reads and writes rows of type T in one file format.
type Codec[T any] interface {
	// Name is a short, stable format name, such as "jsonl" or "csv".
	Name() string

	// Decode returns the rows in r. The sequence reads r as it is iterated,
	// so it can be iterated only once. On the first error it yields the zero
	// T and the error, then stops. Decode must be safe to call from
	// several goroutines at once (each with its own r): the file source
	// decodes several files in parallel.
	Decode(r io.Reader) iter.Seq2[T, error]

	// Encode writes rows to w. It returns the first error.
	Encode(w io.Writer, rows iter.Seq[T]) error
}

// DecodeError reports a row that could not be decoded.
type DecodeError struct {
	Format string // codec name, e.g. "csv"
	Line   int    // 1-based line number where the bad row starts; 0 if unknown
	Column string // column name, for CSV field errors; empty otherwise
	Err    error
}

func (e *DecodeError) Error() string {
	msg := e.Format
	if e.Line > 0 {
		msg += fmt.Sprintf(": line %d", e.Line)
	}
	if e.Column != "" {
		msg += fmt.Sprintf(": column %q", e.Column)
	}
	return msg + ": " + e.Err.Error()
}

func (e *DecodeError) Unwrap() error { return e.Err }

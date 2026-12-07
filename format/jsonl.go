package format

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
)

// JSONLines returns a codec for JSON Lines (https://jsonlines.org): one JSON
// value per line, mapped to T with encoding/json and its `json` struct tags.
//
// Decoding skips blank lines, accepts "\r\n" line endings and a missing final
// newline, and ignores object fields that T does not have. A line that holds
// anything other than exactly one JSON value is an error. Encoding writes one
// compact value per line, each followed by "\n", without HTML escaping.
func JSONLines[T any]() Codec[T] { return jsonLines[T]{} }

type jsonLines[T any] struct{}

func (jsonLines[T]) Name() string { return "jsonl" }

func (jsonLines[T]) Decode(r io.Reader) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		br := bufio.NewReaderSize(r, 64<<10)
		var zero T
		for line := 1; ; line++ {
			data, readErr := br.ReadBytes('\n')
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				yield(zero, &DecodeError{Format: "jsonl", Line: line, Err: readErr})
				return
			}
			if trimmed := bytes.TrimSpace(data); len(trimmed) > 0 {
				var row T
				if err := json.Unmarshal(trimmed, &row); err != nil {
					yield(zero, &DecodeError{Format: "jsonl", Line: line, Err: err})
					return
				}
				if !yield(row, nil) {
					return
				}
			}
			if readErr != nil { // io.EOF
				return
			}
		}
	}
}

func (jsonLines[T]) Encode(w io.Writer, rows iter.Seq[T]) error {
	bw := bufio.NewWriterSize(w, 64<<10)
	enc := json.NewEncoder(bw) // Encode appends '\n'
	enc.SetEscapeHTML(false)
	n := 0
	for row := range rows {
		n++
		if err := enc.Encode(row); err != nil {
			return fmt.Errorf("jsonl: encode row %d: %w", n, err)
		}
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("jsonl: %w", err)
	}
	return nil
}

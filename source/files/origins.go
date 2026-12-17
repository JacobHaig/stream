package files

import (
	"bytes"
	"fmt"
)

// Origin names a decoded row's source, bucket-relative file key and
// zero-based byte offset. The offset points to the beginning of the JSON
// line or CSV record in the original file, including any leading spaces.
type Origin struct {
	Source, File string
	Offset       int64
}

// recordOrigins walks the bytes accepted by the decoder. Only a successful
// decode has one row per nonblank record after the optional CSV header.
// Recovery blanks physical lines, preserving every newline but shortening
// the buffer. In that case advance through the original bytes in parallel,
// counting embedded CSV newlines too.
func recordOrigins(original, accepted []byte, csv bool, first Origin, count int) ([]Origin, error) {
	origins := make([]Origin, 0, count)
	header := csv
	start := 0
	offset := 0
	take := func(end int) bool {
		record := accepted[start:end]
		blank := len(bytes.TrimSpace(record)) == 0
		if csv {
			// encoding/csv treats a line of spaces as a field.
			blank = bytes.Equal(record, []byte("\n")) || bytes.Equal(record, []byte("\r\n")) || bytes.Equal(record, []byte("\r"))
		}
		if !blank {
			if header {
				header = false
			} else {
				origin := first
				origin.Offset += int64(offset)
				origins = append(origins, origin)
			}
		}
		start = end
		if len(original) == len(accepted) {
			offset = end
		} else {
			for range bytes.Count(record, newline) {
				offset += bytes.IndexByte(original[offset:], '\n') + 1
			}
		}
		return true
	}
	scanRecords(accepted, csv, take)
	if start < len(accepted) {
		take(len(accepted))
	}
	if len(origins) != count {
		return nil, fmt.Errorf("file %s: found %d record positions for %d rows", first.File, len(origins), count)
	}
	return origins, nil
}

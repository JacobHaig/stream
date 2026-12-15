package table

import (
	"io"
)

// counts are the changes that an encoder wrote to a data file.
type counts struct {
	changes        int64 // changes of non-zero weight
	added, removed int64 // sums of the positive and of the negated negative weights
}

// sum adds the counts of another file.
func (total *counts) sum(other counts) {
	total.changes += other.changes
	total.added += other.added
	total.removed += other.removed
}

func (n *counts) add(weight int64) {
	n.changes++
	if weight > 0 {
		n.added += weight
	} else {
		n.removed -= weight
	}
}

// checkAdd fails if a data file does not hold what its commit recorded for
// it. Every commit records how many changes and how many bytes its data
// file holds, and both are exact. Without this check a file cut short
// where a block ends, which is what an interrupted or truncated write can
// leave behind, decodes cleanly as fewer changes: the rows would go
// missing with no error anywhere. 0 is not checked.
func (tableStore *store) checkAdd(addFile AddFile, changes, bytes int64) error {
	if addFile.Rows > 0 && changes != addFile.Rows {
		return tableStore.errorf("data file %s holds %d changes, but its commit records %d: the file is incomplete or was replaced", addFile.Path, changes, addFile.Rows)
	}
	if addFile.Bytes > 0 && bytes != addFile.Bytes {
		return tableStore.errorf("data file %s is %d bytes, but its commit records %d: the file is incomplete or was replaced", addFile.Path, bytes, addFile.Bytes)
	}
	return nil
}

// countingReader counts the bytes read through it, so that a reader which
// consumes a whole data file can check its size without a second request
// to the backend.
type countingReader struct {
	reader    io.Reader
	bytesRead int64
}

func (counter *countingReader) Read(buf []byte) (int, error) {
	readCount, err := counter.reader.Read(buf)
	counter.bytesRead += int64(readCount)
	return readCount, err
}

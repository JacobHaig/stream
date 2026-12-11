package table

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/uhstray-io/stream/table/rowblock"
)

// counts are the changes that an encoder wrote to a data file.
type counts struct {
	changes        int64 // lines
	added, removed int64 // sums of the positive and of the negated negative weights
}

func (n *counts) add(weight int64) {
	n.changes++
	if weight > 0 {
		n.added += weight
	} else {
		n.removed -= weight
	}
}

// fileWeights returns the counts of a data file.
//
// Only commits written before the log recorded counts need this, and
// those are all version 1 files, which it reads a weight at a time
// without decoding the rows. A version 2 file is read in full, which
// costs more but cannot be wrong.
func (tableStore *store) fileWeights(ctx context.Context, addFile AddFile) (counts, error) {
	version, err := tableStore.fileVersion(ctx, addFile)
	if err != nil {
		return counts{}, err
	}
	var n counts
	if version == rowblock.Version {
		rows, err := readRowFile(ctx, tableStore, addFile, nil)
		if err != nil {
			return counts{}, err
		}
		for _, change := range rows {
			n.add(change.Weight)
		}
		return n, nil
	}
	err = eachLine(ctx, tableStore, addFile, func(change struct {
		W int64 `json:"w"`
	}) error {
		n.add(change.W)
		return nil
	})
	return n, err
}

// fileVersion is the format version of a data file, read from its first
// bytes.
func (tableStore *store) fileVersion(ctx context.Context, addFile AddFile) (int, error) {
	reader, err := tableStore.b.Open(ctx, addFile.Path)
	if err != nil {
		return 0, tableStore.errorf("data file %s: %w", addFile.Path, err)
	}
	defer reader.Close()
	head := make([]byte, rowblock.HeaderLen)
	read, err := io.ReadFull(reader, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return 0, tableStore.errorf("data file %s: %w", addFile.Path, err)
	}
	if rowblock.IsBlockFile(head[:read]) {
		return rowblock.Version, nil
	}
	return 1, nil
}

// checkAdd fails if a data file does not hold what its commit recorded for
// it. Every commit records how many changes and how many bytes its data
// file holds, and both are exact. Without this check a file cut short on a
// line boundary, which is what an interrupted or truncated write leaves
// behind, decodes cleanly as fewer changes: the rows would go missing with
// no error anywhere. A commit written before the counts existed carries 0,
// and 0 is not checked, so old tables still read.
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

// liveRows returns the live row count of version v (0 for version 0) by
// summing the weights of its live data files. Writers use it once for a
// table whose latest commit predates row counts.
func (s *store) liveRows(ctx context.Context, v int64) (int64, error) {
	if v == 0 {
		return 0, nil
	}
	st, err := s.stateAt(ctx, v)
	if err != nil {
		return 0, err
	}
	var rows int64
	for _, f := range st.live {
		fileCounts, err := s.fileWeights(ctx, f)
		if err != nil {
			return 0, err
		}
		rows += fileCounts.added - fileCounts.removed
	}
	return rows, nil
}

// legacyKey names a commit that has no row counts in the log.
type legacyKey struct {
	loc, tableID string
	version      int64
}

// legacyCounts caches the counts computed for such commits, so that Log
// reads their data files once per process. A version's content never
// changes for a given table id, so entries never go stale.
var legacyCounts sync.Map // legacyKey -> [3]int64{added, removed, rows}

// fillCounts sets RowsAdded, RowsRemoved and Rows on the commits of log
// (all the versions of one table, oldest first) that predate row counts.
// Commits that have them are left alone, and their Rows carries forward.
// For the others it reads the commit's added data files (or, for a
// checkpoint, carries the count forward), once per process.
func (s *store) fillCounts(ctx context.Context, log []Commit) error {
	var rows int64
	for i := range log {
		c := &log[i]
		if c.Rows != nil {
			rows = *c.Rows
			continue
		}
		key := legacyKey{NormalizeLocation(s.loc), c.TableID, c.Version}
		if v, ok := legacyCounts.Load(key); ok {
			got := v.([3]int64)
			c.RowsAdded, c.RowsRemoved, rows = got[0], got[1], got[2]
			c.Rows = new(rows)
			continue
		}
		if c.Checkpoint {
			// A checkpoint lists every live file, so its row count comes
			// from them. Carrying the count forward would give the same
			// answer, but only when the log still holds every commit
			// before it, and CleanLog deletes the oldest ones.
			var live counts
			for _, file := range c.Adds {
				weights, err := s.fileWeights(ctx, file)
				if err != nil {
					return err
				}
				live.added += weights.added
				live.removed += weights.removed
			}
			rows = live.added - live.removed
		} else {
			var n counts
			for _, a := range c.Adds {
				fileCounts, err := s.fileWeights(ctx, a)
				if err != nil {
					return err
				}
				n.added += fileCounts.added
				n.removed += fileCounts.removed
			}
			c.RowsAdded, c.RowsRemoved = n.added, n.removed
			rows += n.added - n.removed
		}
		c.Rows = new(rows)
		legacyCounts.Store(key, [3]int64{c.RowsAdded, c.RowsRemoved, rows})
	}
	return nil
}

package table

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// Compact rewrites the live files of the table at location as one
// consolidated file. It commits the new file with dataChange=false, removing
// the old files, and marks the commit as a checkpoint so that later readers
// stop reading the log there. The contents and the change feed of the table
// do not change. The old files are not deleted (the change feed of earlier
// versions still reads them).
//
// Rows are consolidated as they are stored (a typed table's by their JSON
// encoding), so Compact works without the row type. A row with a negative
// total weight is reported as corruption.
// A table with at most one live file is left alone. If a writer commits
// while Compact runs, Compact starts again from the new version.
func Compact(ctx context.Context, location string) error {
	s, err := openStore(ctx, location)
	if err != nil {
		return err
	}
	for attempt := 1; ; attempt++ {
		done, err := compactOnce(ctx, s)
		if done || err != nil {
			return err
		}
		if attempt >= maxCommitAttempts {
			return s.errorf("compact: lost the race for a version %d times", attempt)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// compactOnce tries to compact the latest version. It returns done=false if
// another commit took the next version first.
func compactOnce(ctx context.Context, s *store) (done bool, err error) {
	v, err := s.latest(ctx)
	if err != nil {
		return false, err
	}
	st, err := s.stateAt(ctx, v)
	if err != nil {
		return false, err
	}
	if len(st.live) <= 1 {
		return true, nil
	}

	txn := strings.ToLower(rand.Text())
	path := dataPath(v+1, txn)
	merged, err := mergeFiles(ctx, s, st.schema, st.version, st.live, false)
	if err != nil {
		return false, err
	}
	f, n, err := s.writeRowsFile(ctx, path, nil, merged)
	if err != nil {
		return false, err
	}
	var adds []AddFile
	if f.Rows > 0 {
		adds = []AddFile{f}
	}
	removes := make([]string, len(st.live))
	for i, f := range st.live {
		removes[i] = f.Path
	}
	writers := slices.SortedFunc(maps.Values(st.writers), func(a, b WriterEpoch) int {
		return cmp.Or(cmp.Compare(a.Pipeline, b.Pipeline), cmp.Compare(a.Table, b.Table))
	})
	c := Commit{
		Version:    v + 1,
		TableID:    st.tableID,
		Timestamp:  time.Now().UTC(),
		Txn:        txn,
		Adds:       adds,
		Removes:    removes,
		DataChange: false,
		// Compaction does not change the contents: the live count is the
		// sum of the consolidated weights.
		Rows:       &n.added,
		Operation:  OperationCompact,
		Checkpoint: true,
		Writers:    writers,
		// A dynamic table's checkpoint repeats its schema, so that readers
		// stop at the checkpoint.
		SchemaVersion: st.schemaVersion,
		Schema:        st.schema,
	}
	_, _, err = s.claim(ctx, c, st.versions)
	if err == nil {
		s.writeHint(ctx, c.Version)
		return true, nil
	}
	// Did the write land despite the error?
	if got, rerr := s.readCommit(ctx, c.Version); rerr == nil && got.Txn == txn {
		s.writeHint(ctx, c.Version)
		return true, nil
	}
	if errors.Is(err, storage.ErrExists) {
		return false, nil
	}
	return false, s.errorf("compact: %w", err)
}

// mergeFiles returns the consolidated changes of files: each distinct row
// once, with its total weight, in the order the rows first appear. Rows
// written under an older schema of a dynamic table have fewer trailing
// columns, and merge with the same row written under a newer one. schema is
// the table's current schema (nil for a typed table): an Int in a column
// that has widened to Float since merges with the Float of the same number.
//
// keepNegative says what to do with a row whose total weight across files
// is negative. Compact passes false, because files are then every live file
// of the table and a negative total means the table is corrupt. Optimize
// passes true, because files are only some of them and the rest of the
// table holds what balances the row.
func mergeFiles(ctx context.Context, tableStore *store, schema *row.Schema, version int64, files []AddFile, keepNegative bool) (zset.Batch[row.Row], error) {
	all, err := readRowFiles(ctx, tableStore, schema, files, nil)
	if err != nil {
		return nil, err
	}
	merged := zset.Consolidate(all)
	if !keepNegative {
		for _, change := range merged {
			if change.Weight < 0 {
				return nil, tableStore.errorf("compact version %d: row %v has negative total weight %d (corrupt table)", version, change.Row, change.Weight)
			}
		}
	}
	return merged, nil
}

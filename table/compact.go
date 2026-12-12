package table

import (
	"bufio"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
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
// Rows are consolidated by their JSON encoding, so Compact works without the
// row type. A row with a negative total weight is reported as corruption.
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
	path := fmt.Sprintf("%s%020d-%s.jsonl", dataPrefix, v+1, txn)
	f, n, err := s.writeDataFile(ctx, path, func(buf *bufio.Writer) (counts, error) {
		return mergeFiles(ctx, s, st.version, st.schema, st.live, false, buf)
	})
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
	_, _, err = s.claim(ctx, c, st.versions, jsonLinesFormat)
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

// mergeFiles writes the consolidated changes of files to buf: each distinct
// row once, with its total weight, in the order the rows first appear.
// schema is the table's schema (nil for a typed table).
//
// keepNegative says what to do with a row whose total weight across files
// is negative. Compact passes false, because files are then every live file
// of the table and a negative total means the table is corrupt. Optimize
// passes true, because files are only some of them and the rest of the
// table holds what balances the row.
func mergeFiles(ctx context.Context, s *store, version int64, schema *row.Schema, files []AddFile, keepNegative bool, buf *bufio.Writer) (counts, error) {
	if schema != nil {
		return mergeRowFiles(ctx, s, version, files, keepNegative, buf)
	}
	return mergeTypedFiles(ctx, s, version, files, keepNegative, buf)
}

// mergeTypedFiles merges the files of a typed table. Rows are consolidated
// by their JSON encoding, in order of first appearance, so it works without
// the row type.
func mergeTypedFiles(ctx context.Context, s *store, version int64, files []AddFile, keepNegative bool, buf *bufio.Writer) (counts, error) {
	var order []string
	weights := map[string]int64{}
	for _, file := range files {
		err := eachLine(ctx, s, file, func(change line) error {
			key := string(change.R)
			if _, ok := weights[key]; !ok {
				order = append(order, key)
			}
			weights[key] += change.W
			return nil
		})
		if err != nil {
			return counts{}, err
		}
	}
	enc := json.NewEncoder(buf) // like Writer: no HTML escaping, so keys stay stable
	enc.SetEscapeHTML(false)
	var n counts
	for _, key := range order {
		w := weights[key]
		switch {
		case w < 0 && !keepNegative:
			return counts{}, s.errorf("compact version %d: row %s has negative total weight %d (corrupt table)", version, key, w)
		case w == 0:
			continue
		}
		if err := enc.Encode(line{W: w, R: json.RawMessage(key)}); err != nil {
			return counts{}, s.errorf("compact: encode row: %w", err)
		}
		n.add(w)
	}
	return n, nil
}

// mergeRowFiles merges the files of a dynamic table. Rows are decoded and
// consolidated by identity, so rows written under different schema versions
// (with fewer trailing columns) merge correctly.
func mergeRowFiles(ctx context.Context, s *store, version int64, files []AddFile, keepNegative bool, buf *bufio.Writer) (counts, error) {
	all, err := readRowFiles(ctx, s, files, nil)
	if err != nil {
		return counts{}, err
	}
	var line []byte
	var n counts
	for _, c := range zset.Consolidate(all) {
		if c.Weight < 0 && !keepNegative {
			return counts{}, s.errorf("compact version %d: row %v has negative total weight %d (corrupt table)", version, c.Row, c.Weight)
		}
		line = appendRowLine(line[:0], c.Weight, c.Row)
		buf.Write(line)
		n.add(c.Weight)
	}
	return n, nil
}

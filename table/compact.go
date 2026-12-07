package table

import (
	"bytes"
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

	var buf bytes.Buffer
	var rows int64
	if st.schema != nil {
		rows, err = compactRows(ctx, s, st, &buf)
	} else {
		rows, err = compactTyped(ctx, s, st, &buf)
	}
	if err != nil {
		return false, err
	}

	txn := strings.ToLower(rand.Text())
	var adds []AddFile
	if rows > 0 {
		path := fmt.Sprintf("%s%020d-%s.jsonl", dataPrefix, v+1, txn)
		size := int64(buf.Len())
		if err := s.b.Put(ctx, path, &buf); err != nil {
			return false, s.errorf("compact: write data file: %w", err)
		}
		adds = []AddFile{{Path: path, Rows: rows, Bytes: size}}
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
		Checkpoint: true,
		Writers:    writers,
		// A dynamic table's checkpoint repeats its schema, so that readers
		// stop at the checkpoint.
		SchemaVersion: st.schemaVersion,
		Schema:        st.schema,
	}
	err = s.claim(ctx, c)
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

// compactTyped writes the consolidated contents of a typed table to buf.
// Rows are consolidated by their JSON encoding, in order of first
// appearance, so it works without the row type.
func compactTyped(ctx context.Context, s *store, st state, buf *bytes.Buffer) (int64, error) {
	var order []string
	weights := map[string]int64{}
	for _, f := range st.live {
		err := eachLine(ctx, s, f.Path, func(l line) error {
			key := string(l.R)
			if _, ok := weights[key]; !ok {
				order = append(order, key)
			}
			weights[key] += l.W
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	enc := json.NewEncoder(buf) // like Writer: no HTML escaping, so keys stay stable
	enc.SetEscapeHTML(false)
	var rows int64
	for _, key := range order {
		w := weights[key]
		switch {
		case w < 0:
			return 0, s.errorf("compact version %d: row %s has negative total weight %d (corrupt table)", st.version, key, w)
		case w == 0:
			continue
		}
		if err := enc.Encode(line{W: w, R: json.RawMessage(key)}); err != nil {
			return 0, s.errorf("compact: encode row: %w", err)
		}
		rows++
	}
	return rows, nil
}

// compactRows writes the consolidated contents of a dynamic table to buf.
// Rows are decoded and consolidated by identity, so rows written under
// different schema versions (with fewer trailing columns) merge correctly.
func compactRows(ctx context.Context, s *store, st state, buf *bytes.Buffer) (int64, error) {
	var all zset.Batch[row.Row]
	var err error
	for _, f := range st.live {
		if all, err = readRowFile(ctx, s, f.Path, all); err != nil {
			return 0, err
		}
	}
	var line []byte
	var rows int64
	for _, c := range zset.Consolidate(all) {
		if c.Weight < 0 {
			return 0, s.errorf("compact version %d: row %v has negative total weight %d (corrupt table)", st.version, c.Row, c.Weight)
		}
		line = appendRowLine(line[:0], c.Weight, c.Row)
		buf.Write(line)
		rows++
	}
	return rows, nil
}

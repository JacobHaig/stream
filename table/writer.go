package table

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// maxCommitAttempts bounds how often one Commit retries after losing the
// race for a version to another writer.
const maxCommitAttempts = 1000

// Writer commits erased deltas to one table. It is not generic, so the
// engine can use it without knowing the row type. It is safe for concurrent
// use; commits from one Writer are serialised.
//
// Several Writers (in this process or others) may write the same table at
// the same time; each commit claims the next version with PutIfAbsent.
type Writer struct {
	s  *store
	id WriterID

	mu      sync.Mutex
	loaded  bool
	tableID string      // the id of the table as the writer knows it; "" before version 1
	known   int64       // every commit up to this version has been read
	last    WriterEpoch // the writer's last commit, valid if has
	has     bool
}

// OpenWriter returns a Writer for the table at location. The table does not
// need to exist; the first commit creates it. Both fields of id must be set.
func OpenWriter(ctx context.Context, location string, id WriterID) (*Writer, error) {
	if id.Pipeline == "" || id.Table == "" {
		return nil, fmt.Errorf("table %s: writer id %+v: pipeline and table must be set", location, id)
	}
	s, err := openStore(ctx, location)
	if err != nil {
		return nil, err
	}
	return newWriter(s, id), nil
}

func newWriter(s *store, id WriterID) *Writer { return &Writer{s: s, id: id} }

// Location returns the table location.
func (w *Writer) Location() string { return w.s.loc }

// ID returns the writer id.
func (w *Writer) ID() WriterID { return w.id }

// Commit appends one epoch's delta as a new table version. Each change is a
// row (encoded with encoding/json) and its weight; changes with weight 0 are
// skipped.
//
// Commit is idempotent: if this writer already committed an epoch equal to
// or later than epoch, it does nothing and returns the version of the
// writer's latest commit with committed=false.
//
// An empty delta still writes a commit, with no files and dataChange=false,
// so that the log records the epoch (LastEpoch sees it) while change feeds
// skip it.
//
// If the write of the log entry fails with an unknown outcome (for example a
// lost response), Commit reads the log back and reports success if it finds
// its own commit there.
//
// Before it claims a version, Commit checks that the version it last saw
// still exists with the same table id. If the table was dropped (and maybe
// created again) since, the Writer forgets what it knew and reads the log
// again, so a Writer that outlives a Drop starts from the new log.
func (w *Writer) Commit(ctx context.Context, epoch uint64, changes iter.Seq2[any, int64]) (version int64, committed bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.refresh(ctx, ""); err != nil {
		return 0, false, err
	}
	if w.has && w.last.Epoch >= epoch {
		return w.last.Version, false, nil
	}

	txn := strings.ToLower(rand.Text())
	adds, err := w.writeData(ctx, txn, changes)
	if err != nil {
		return 0, false, err
	}
	for attempt := 1; ; attempt++ {
		tableID := w.tableID
		if w.known == 0 {
			tableID = strings.ToLower(rand.Text()) // this commit creates the table
		}
		c := Commit{
			Version:    w.known + 1,
			TableID:    tableID,
			Timestamp:  time.Now().UTC(),
			Writer:     &w.id,
			Epoch:      epoch,
			Txn:        txn,
			Adds:       adds,
			DataChange: len(adds) > 0,
		}
		err := w.s.claim(ctx, c)
		if err == nil {
			w.tableID = tableID
			w.record(c.Version, epoch)
			w.s.writeHint(ctx, c.Version)
			return c.Version, true, nil
		}
		// Another writer took the version, or the outcome is unknown. Read
		// what the log holds now.
		mine, rerr := w.refresh(ctx, txn)
		if rerr != nil {
			return 0, false, fmt.Errorf("%w (and reading the log back failed: %v)", w.s.errorf("commit epoch %d: %w", epoch, err), rerr)
		}
		if mine > 0 {
			w.s.writeHint(ctx, mine)
			return mine, true, nil
		}
		if w.has && w.last.Epoch >= epoch {
			// Another instance with the same writer id committed it.
			return w.last.Version, false, nil
		}
		if !errors.Is(err, storage.ErrExists) {
			return 0, false, w.s.errorf("commit epoch %d: %w", epoch, err)
		}
		if attempt >= maxCommitAttempts {
			return 0, false, w.s.errorf("commit epoch %d: lost the race for a version %d times", epoch, attempt)
		}
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
	}
}

// writeData writes the non-zero changes to a new data file and returns it
// as the commit's adds (nil when there are none). The version in the file
// name is the version the writer expects to claim; it is only a hint.
func (w *Writer) writeData(ctx context.Context, txn string, changes iter.Seq2[any, int64]) ([]AddFile, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	var rows int64
	if changes != nil {
		for row, weight := range changes {
			if weight == 0 {
				continue
			}
			if err := enc.Encode(struct {
				W int64 `json:"w"`
				R any   `json:"r"`
			}{weight, row}); err != nil {
				return nil, w.s.errorf("encode row: %w", err)
			}
			rows++
		}
	}
	if rows == 0 {
		return nil, nil
	}
	path := fmt.Sprintf("%s%020d-%s.jsonl", dataPrefix, w.known+1, txn)
	size := int64(buf.Len())
	if err := w.s.b.Put(ctx, path, &buf); err != nil {
		return nil, w.s.errorf("write data file: %w", err)
	}
	return []AddFile{{Path: path, Rows: rows, Bytes: size}}, nil
}

// LastEpoch returns the last epoch this writer committed to the table; ok
// is false if it never did.
func (w *Writer) LastEpoch(ctx context.Context) (epoch uint64, ok bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.refresh(ctx, ""); err != nil {
		return 0, false, err
	}
	return w.last.Epoch, w.has, nil
}

func (w *Writer) record(version int64, epoch uint64) {
	w.known = max(w.known, version)
	if !w.has || epoch >= w.last.Epoch {
		w.last = WriterEpoch{WriterID: w.id, Epoch: epoch, Version: version}
		w.has = true
	}
}

// refresh brings the writer's view of the log up to date. The first call
// reads the log backwards until it finds this writer's latest commit (or a
// checkpoint that records it); later calls check that the last version seen
// is still there with the same table id, then read only the new commits. If
// the table was dropped or recreated, the writer's view is reset and loaded
// again. If txn is not empty and a commit carries it, refresh returns its
// version.
func (w *Writer) refresh(ctx context.Context, txn string) (mine int64, err error) {
	for reloads := 0; ; reloads++ {
		if reloads > 3 {
			return 0, w.s.errorf("the table keeps being dropped or recreated while the writer reads it")
		}
		if !w.loaded {
			if mine, err = w.load(ctx, txn); err != nil {
				return 0, err
			}
			w.loaded = true
		} else if w.known > 0 {
			c, err := w.s.readCommit(ctx, w.known)
			if errors.Is(err, storage.ErrNotExist) || (err == nil && c.TableID != w.tableID) {
				w.reset()
				continue
			}
			if err != nil {
				return 0, err
			}
		}
		stale := false
		for {
			c, err := w.s.readCommit(ctx, w.known+1)
			if errors.Is(err, storage.ErrNotExist) {
				break
			}
			if err != nil {
				return 0, err
			}
			if w.known == 0 {
				w.tableID = c.TableID
			} else if c.TableID != w.tableID {
				stale = true
				break
			}
			w.known = c.Version
			if c.Writer != nil && *c.Writer == w.id {
				w.record(c.Version, c.Epoch)
				if txn != "" && c.Txn == txn {
					mine = c.Version
				}
			}
		}
		if !stale {
			return mine, nil
		}
		w.reset()
	}
}

// reset forgets everything the writer knew about the log.
func (w *Writer) reset() {
	w.loaded, w.tableID, w.known, w.last, w.has = false, "", 0, WriterEpoch{}, false
}

// load reads the latest version and the writer's last epoch. It returns the
// version of a commit of this writer that carries txn, if it finds one.
func (w *Writer) load(ctx context.Context, txn string) (mine int64, err error) {
	latest, err := w.s.latest(ctx)
	if err != nil {
		return 0, err
	}
	w.known = latest
	for v := latest; v >= 1; v-- {
		c, err := w.s.mustReadCommit(ctx, v)
		if err != nil {
			return 0, err
		}
		if v == latest {
			w.tableID = c.TableID
		} else if c.TableID != w.tableID {
			return 0, w.s.errorf("the table was dropped and recreated while it was read (version %d); try again", v)
		}
		if c.Writer != nil && *c.Writer == w.id {
			w.record(c.Version, c.Epoch)
			if txn != "" && c.Txn == txn {
				mine = c.Version
			}
			return mine, nil
		}
		if c.Checkpoint {
			for _, we := range c.Writers {
				if we.WriterID == w.id {
					w.record(we.Version, we.Epoch)
				}
			}
			return 0, nil
		}
	}
	return 0, nil
}

// Drop deletes the table at location: its hint, its log (newest version
// first, so that an interrupted Drop leaves a shorter but valid log) and its
// data files. Other objects under the location are left alone. Dropping a
// table that does not exist is not an error.
func Drop(ctx context.Context, location string) error {
	s, err := openStore(ctx, location)
	if err != nil {
		return err
	}
	if err := s.b.Delete(ctx, hintKey); err != nil {
		return s.errorf("drop: %w", err)
	}
	for _, prefix := range []string{logPrefix, dataPrefix} {
		var keys []string
		for info, err := range s.b.List(ctx, prefix) {
			if err != nil {
				return s.errorf("drop: list %s: %w", prefix, err)
			}
			keys = append(keys, info.Key)
		}
		for i := len(keys) - 1; i >= 0; i-- {
			if err := s.b.Delete(ctx, keys[i]); err != nil {
				return s.errorf("drop: %w", err)
			}
		}
	}
	return nil
}

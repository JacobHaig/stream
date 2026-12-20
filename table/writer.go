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

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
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

	// The writer of the latest commit that names one (compaction commits
	// do not), valid if hasOwner. It is who the table belongs to; see
	// LastWriter.
	owner    WriterID
	hasOwner bool

	lastCommit CommitStats

	// The live row count (sum of weights) as of version known. Version 0
	// (no table) has 0 rows.
	rows int64

	// The table's schema as of version known (dynamic tables only).
	schema        *row.Schema
	schemaVersion int64

	// versions is the table's protocol: the highest any commit the writer
	// has read records. The next commit is refused when this build may
	// not write it (see claim).
	versions protocolVersions

	// watermark is what the next commits record as the table's
	// watermark; nil records none. See SetWatermark.
	watermark *Watermark
}

// SetWatermark sets the watermark the writer's next commits record (nil:
// none), until it is set again. The engine sets it before it commits an
// epoch of a streaming table that declares a watermark: the watermark the
// table has when the epoch is over. See Commit.Watermark.
func (writer *Writer) SetWatermark(mark *Watermark) {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if mark == nil {
		writer.watermark = nil
		return
	}
	held := *mark
	writer.watermark = &held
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

func newWriter(s *store, id WriterID) *Writer {
	return &Writer{s: s, id: id}
}

// CommitStats is what one commit stored, as LastCommit reports it.
type CommitStats struct {
	// DataBytes is the size of the data file the commit wrote, LogBytes
	// the size of its log entry. A commit of an empty delta still stores
	// a small log entry that records the epoch. Only Checkpoint writes
	// checkpoints.
	DataBytes int64
	LogBytes  int64
	// FilesAdded and FilesRemoved count the data files the commit added
	// and removed. A commit of an empty delta adds no file.
	FilesAdded   int
	FilesRemoved int
	// Rows is the table's live rows after the commit: the sum of the
	// weights of every row it holds.
	Rows int64
	// Committed is false when the last call committed nothing: the epoch
	// was already committed, or the call failed.
	Committed bool
}

// LastCommit returns what the writer's last Commit or CommitRows stored. It
// is the zero CommitStats when that call committed nothing or failed.
func (writer *Writer) LastCommit() CommitStats {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	return writer.lastCommit
}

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
	return w.commit(ctx, epoch, nil, func(ctx context.Context, path string) (AddFile, counts, error) {
		rows, err := typedRows(changes)
		if err != nil {
			return AddFile{}, counts{}, w.s.errorf("encode row: %w", err)
		}
		return w.s.writeRowsFile(ctx, path, nil, rows)
	})
}

// typedRows encodes the changes of a typed table as the rows of a data
// file. Each row holds one Bytes value: the JSON encoding of the user's
// row, without HTML escaping, so that equal rows encode the same and
// Optimize can merge them without the row type. Changes with weight 0 are
// skipped.
func typedRows(changes iter.Seq2[any, int64]) (zset.Batch[row.Row], error) {
	var rows zset.Batch[row.Row]
	if changes == nil {
		return rows, nil
	}
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	for value, weight := range changes {
		if weight == 0 {
			continue
		}
		encoded.Reset()
		if err := encoder.Encode(value); err != nil {
			return nil, err
		}
		text := bytes.TrimSuffix(encoded.Bytes(), []byte{'\n'})
		rows = append(rows, zset.Change[row.Row]{Row: row.Make(row.Bytes(text)), Weight: weight})
	}
	return rows, nil
}

// decodeTyped decodes a row that typedRows encoded as the user's type.
func decodeTyped[T any](stored row.Row) (T, error) {
	var value T
	if stored.Len() != 1 || stored.Get(0).Kind() != row.KindBytes {
		return value, fmt.Errorf("a row of a typed table holds one encoded value, and this one is %v", stored)
	}
	err := json.Unmarshal(stored.Get(0).Bytes(), &value)
	return value, err
}

// commit is the commit path shared by Commit (schema == nil, typed rows) and
// CommitRows (dynamic rows with their schema). write writes the data file
// at path and returns it and its changes; with no changes it writes no file
// and returns zero.
func (w *Writer) commit(ctx context.Context, epoch uint64, schema *row.Schema, write func(ctx context.Context, path string) (AddFile, counts, error)) (version int64, committed bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lastCommit = CommitStats{}
	if _, err := w.refresh(ctx, ""); err != nil {
		return 0, false, err
	}
	if w.has && w.last.Epoch >= epoch {
		return w.last.Version, false, nil
	}
	if _, _, err := w.schemaFor(schema); err != nil {
		return 0, false, err
	}

	txn := strings.ToLower(rand.Text())
	adds, n, err := w.writeData(ctx, txn, write)
	if err != nil {
		return 0, false, err
	}
	return w.claimVersion(ctx, epoch, schema, txn, adds, n)
}

// claimVersion names data files that are already written in a new version
// of the table. The caller holds writer.mu and has checked that this epoch is
// not committed yet.
//
// Writing the data and naming it are separate so that an epoch too large
// to hold can write its data as it goes and still reach the log once: see
// Writer.Stage.
func (writer *Writer) claimVersion(ctx context.Context, epoch uint64, schema *row.Schema,
	txn string, adds []AddFile, changed counts) (version int64, committed bool, err error) {
	var dataBytes int64
	for _, a := range adds {
		dataBytes += a.Bytes
	}
	for attempt := 1; ; attempt++ {
		tableID := writer.tableID
		if writer.known == 0 {
			tableID = strings.ToLower(rand.Text()) // this commit creates the table
		}
		schemaVersion, newSchema, err := writer.schemaFor(schema)
		if err != nil {
			return 0, false, err
		}
		total := writer.rows + changed.added - changed.removed
		c := Commit{
			Version:       writer.known + 1,
			TableID:       tableID,
			Timestamp:     time.Now().UTC(),
			Writer:        &writer.id,
			Epoch:         epoch,
			Txn:           txn,
			Adds:          adds,
			DataChange:    len(adds) > 0,
			RowsAdded:     changed.added,
			RowsRemoved:   changed.removed,
			Rows:          &total,
			SchemaVersion: schemaVersion,
			Schema:        newSchema,
			Watermark:     writer.watermark,
		}
		claimed, logBytes, err := writer.s.claim(ctx, c, writer.versions)
		if err == nil {
			writer.tableID = tableID
			writer.observe(claimed)
			writer.sawOwner(claimed)
			writer.record(claimed.Version, epoch)
			writer.s.writeHint(ctx, claimed.Version)
			writer.lastCommit = statsOf(claimed, dataBytes, logBytes)
			return claimed.Version, true, nil
		}
		// Another writer took the version, or the outcome is unknown. Read
		// what the log holds now.
		mine, rerr := writer.refresh(ctx, txn)
		if rerr != nil {
			return 0, false, fmt.Errorf("%w (and reading the log back failed: %v)", writer.s.errorf("commit epoch %d: %w", epoch, err), rerr)
		}
		if mine > 0 {
			// The claim did land (its outcome was unknown).
			writer.s.writeHint(ctx, mine)
			writer.lastCommit = statsOf(claimed, dataBytes, logBytes)
			return mine, true, nil
		}
		if writer.has && writer.last.Epoch >= epoch {
			// Another instance with the same writer id committed it.
			return writer.last.Version, false, nil
		}
		if !errors.Is(err, storage.ErrExists) {
			return 0, false, writer.s.errorf("commit epoch %d: %w", epoch, err)
		}
		if attempt >= maxCommitAttempts {
			return 0, false, writer.s.errorf("commit epoch %d: lost the race for a version %d times", epoch, attempt)
		}
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
	}
}

// statsOf describes what a commit stored.
func statsOf(commit Commit, dataBytes, logBytes int64) CommitStats {
	stats := CommitStats{DataBytes: dataBytes, LogBytes: logBytes, FilesAdded: len(commit.Adds),
		FilesRemoved: len(commit.Removes), Committed: true}
	stats.Rows = *commit.Rows
	return stats
}

// schemaFor decides the schema fields of a commit, given the schema of the
// rows being committed (nil for a typed commit) and the table's current
// schema as the writer knows it. It returns the commit's SchemaVersion and
// the schema to record (nil when it does not change).
//
//   - A typed commit on a dynamic table, or a dynamic commit on a typed
//     table that has commits, is an error.
//   - Equal schemas (no row.Diff changes): no schema is recorded.
//   - The rows' schema grows the table's (appended or widened columns): it is
//     recorded as the next schema version.
//   - The rows' schema is an older form of the table's (the table grew since
//     this writer's input did): the rows fit the table's schema, so the
//     commit uses it unchanged.
//   - Anything else (rename, drop, narrowing) is a breaking change: an error
//     that asks for a full refresh.
func (w *Writer) schemaFor(given *row.Schema) (int64, *row.Schema, error) {
	cur := w.schema
	switch {
	case given == nil && w.schemaVersion > 0:
		return 0, nil, w.s.errorf("table is dynamic (it has a schema): write it with CommitRows")
	case given == nil:
		return 0, nil, nil
	case w.schemaVersion == 0 && w.known > 0:
		return 0, nil, w.s.errorf("table is typed (its commits have no schema): write it with Commit")
	case cur == nil:
		return 1, given, nil
	}
	forward := row.Diff(cur, given)
	switch {
	case len(forward) == 0:
		return w.schemaVersion, nil, nil
	case row.MaxImpact(forward) < row.ImpactBreaking:
		return w.schemaVersion + 1, given, nil
	case row.MaxImpact(row.Diff(given, cur)) < row.ImpactBreaking:
		return w.schemaVersion, nil, nil
	}
	return 0, nil, w.s.errorf("breaking schema change %v -> %v (%v): the table needs a full refresh", cur, given, forward)
}

// observe updates the writer's view of the table schema and protocol with
// commit c.
func (w *Writer) observe(c Commit) {
	w.versions = w.versions.highest(protocolOf(c))
	w.schemaVersion = c.SchemaVersion
	if c.Schema != nil {
		w.schema = c.Schema
	}
	w.observeRows(c)
}

// observeRows updates the writer's live row count with commit c, the
// latest commit it knows.
func (w *Writer) observeRows(c Commit) {
	w.rows = *c.Rows
}

// writeData writes the changes to a new data file with write and returns
// it as the commit's adds (nil when there are none). The version in the
// file name is the version the writer expects to claim; it is only a hint.
func (w *Writer) writeData(ctx context.Context, txn string, write func(ctx context.Context, path string) (AddFile, counts, error)) ([]AddFile, counts, error) {
	path := dataPath(w.known+1, txn)
	// In a sync group the data file need not be ordered on its own: only
	// the log entry names it, and that entry is an ordered write, which
	// comes after it (see storage.SyncGroup).
	f, n, err := write(storage.Defer(ctx), path)
	if err != nil || f.Rows == 0 {
		return nil, counts{}, err
	}
	return []AddFile{f}, n, nil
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

// LastWriter returns the writer of the table's latest commit that names
// one, whoever wrote it: the pipeline and table that own the data now. ok
// is false for a table with no commits, and for one whose log holds only
// commits that name no writer (compaction).
//
// It reads no commit that LastEpoch does not read: both bring the
// writer's view of the log up to date, and the answer comes from the
// commits that view already holds.
func (writer *Writer) LastWriter(ctx context.Context) (writerID WriterID, hasOwner bool, err error) {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if _, err := writer.refresh(ctx, ""); err != nil {
		return WriterID{}, false, err
	}
	return writer.owner, writer.hasOwner, nil
}

// sawOwner records the writer of commit c, which is later than every commit
// seen so far.
func (writer *Writer) sawOwner(commit Commit) {
	if commit.Writer != nil {
		writer.owner, writer.hasOwner = *commit.Writer, true
	}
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
			w.observe(c)
			w.sawOwner(c)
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
	w.owner, w.hasOwner = WriterID{}, false
	w.schema, w.schemaVersion = nil, 0
	w.rows = 0
	w.versions = protocolVersions{}
}

// load reads the latest version, the writer's last epoch and the table's
// current schema. It reads the log backwards until it has found both the
// writer's latest commit and the latest schema (or a checkpoint, which
// records both). It returns the version of a commit of this writer that
// carries txn, if it finds one.
func (w *Writer) load(ctx context.Context, txn string) (mine int64, err error) {
	latest, err := w.s.latest(ctx)
	if err != nil {
		return 0, err
	}
	w.known = latest
	needOwn, needSchema := true, false
	for v := latest; v >= 1 && (needOwn || needSchema); v-- {
		c, err := w.s.mustReadCommit(ctx, v)
		if err != nil {
			return 0, err
		}
		w.versions = w.versions.highest(protocolOf(c))
		if v == latest {
			w.tableID = c.TableID
			w.schemaVersion = c.SchemaVersion
			w.observeRows(c)
			needSchema = c.SchemaVersion > 0
		} else if c.TableID != w.tableID {
			return 0, w.s.errorf("the table was dropped and recreated while it was read (version %d); try again", v)
		}
		if needSchema && c.Schema != nil {
			w.schema, needSchema = c.Schema, false
		}
		if !w.hasOwner {
			w.sawOwner(c) // walking back, so the first one found is the latest
		}
		if needOwn && c.Writer != nil && *c.Writer == w.id {
			w.record(c.Version, c.Epoch)
			if txn != "" && c.Txn == txn {
				mine = c.Version
			}
			needOwn = false
		}
		if c.Checkpoint {
			if needOwn {
				for _, we := range c.Writers {
					if we.WriterID == w.id {
						w.record(we.Version, we.Epoch)
					}
				}
			}
			// A checkpoint records every writer's last commit, so the
			// highest version among them wrote the table last.
			if !w.hasOwner {
				best := int64(0)
				for _, writerEpoch := range c.Writers {
					if writerEpoch.Version > best {
						best, w.owner, w.hasOwner = writerEpoch.Version, writerEpoch.WriterID, true
					}
				}
			}
			break
		}
	}
	if needSchema {
		return 0, w.s.errorf("version %d has schema version %d, but no commit records that schema (corrupt table)", latest, w.schemaVersion)
	}
	return mine, nil
}

// Drop deletes the table at location: its hint, its log (newest version
// first, so that an interrupted Drop leaves a shorter but valid log), its
// data files, its staging markers and its tags. Other objects under the location are left alone. Dropping a
// table that does not exist is not an error.
//
// Drop returns an error unless the table really is gone. What to delete
// comes from a listing, so a backend whose listing finds nothing would
// make Drop delete nothing and report success, and a caller that acts on
// "the table is gone" (a full refresh) would write every row again on top
// of the rows that are still there.
func Drop(ctx context.Context, location string) error {
	s, err := openStore(ctx, location)
	if err != nil {
		return err
	}
	if err := s.b.Delete(ctx, hintKey); err != nil {
		return s.errorf("drop: %w", err)
	}
	for _, prefix := range []string{logPrefix, dataPrefix, lineagePrefix, stagingPrefix, tagPrefix, cleanUpPrefix, maintenancePrefix} {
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
	// latest asks for version numbers one by one, so it finds a log the
	// listing above did not show, and it also catches a writer that
	// committed while the delete ran.
	version, err := s.latest(ctx)
	if err != nil {
		return s.errorf("drop: check that the table is gone: %w", err)
	}
	if version != 0 {
		return s.errorf("drop: the table is still at version %d after the delete: its log was not listed, or a writer committed while it ran", version)
	}
	return nil
}

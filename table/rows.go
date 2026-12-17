package table

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// A dynamic table holds row.Row values and records its schema in the log.
// Every commit of a dynamic table has a SchemaVersion; a commit that changes
// the schema (and every checkpoint) also carries the Schema itself. Rows are
// stored by position, so the schema can only grow: columns
// are appended, and a column can widen (Null to any kind, Int to Float).
// Readers return rows as they were written, read against the schema asked
// for: an Int written before its column widened reads as a Float (see
// widenInts).

// CommitRows is Commit for a dynamic table: it appends one epoch's delta of
// rows, read against schema. Every value of every row must fit its column
// (row.Fits). It has the same idempotency and concurrency rules as Commit.
// The data file holds the changes in the order of the batch; it is encoded
// in parts at the same time, and its bytes do not depend on GOMAXPROCS.
//
// The schema is compared with the table's current schema (row.Diff):
//
//   - no difference: the commit uses the current schema version;
//   - appended or widened columns: the commit records schema as the next
//     schema version (even when the delta is empty);
//   - schema is an older form of the table's schema (the table grew since):
//     the rows fit the table's schema, which stays;
//   - anything else (a rename, a dropped or narrowed column) is a breaking
//     change and an error: the table needs a full refresh.
//
// A typed table (written with Commit) cannot be written with CommitRows, nor
// the other way round.
func (w *Writer) CommitRows(ctx context.Context, epoch uint64, schema *row.Schema, changes zset.Batch[row.Row]) (version int64, committed bool, err error) {
	if schema == nil {
		schema = row.MustSchema()
	}
	return w.commit(ctx, epoch, schema, func(ctx context.Context, path string) (AddFile, counts, error) {
		return w.s.writeRowsFile(ctx, path, schema, changes)
	})
}

// checkFits reports a row that does not fit schema.
func checkFits(schema *row.Schema, r row.Row) error {
	if r.Len() > schema.Len() {
		return fmt.Errorf("row %v has %d values, but the schema has %d columns", r, r.Len(), schema.Len())
	}
	for i, v := range r.All() {
		if col := schema.Column(i); !row.Fits(col.Kind, v.Kind()) {
			return fmt.Errorf("row %v: %s value in %s column %q", r, v.Kind(), col.Kind, col.Name)
		}
	}
	return nil
}

// RowSnapshot returns the current schema and contents of the dynamic table
// at location, consolidated (each distinct row once, with its total weight)
// in the order rows first appear in the live files. A table with no commits
// has a nil schema (which is a valid empty schema) and no rows. Reading a
// typed table, or finding a negative total weight, is an error.
func RowSnapshot(ctx context.Context, location string) (*row.Schema, zset.Batch[row.Row], error) {
	s, err := openStore(ctx, location)
	if err != nil {
		return nil, nil, err
	}
	v, err := s.latest(ctx)
	if err != nil {
		return nil, nil, err
	}
	st, err := s.stateAt(ctx, v)
	if err != nil {
		return nil, nil, err
	}
	if st.schema == nil && len(st.live) > 0 {
		return nil, nil, s.errorf("the table is typed (it has no schema): read it with Snapshot")
	}
	all, err := readRowFiles(ctx, s, st.schema, st.live, nil)
	if err != nil {
		return nil, nil, err
	}
	out := zset.Consolidate(all)
	for _, c := range out {
		if c.Weight < 0 {
			return nil, nil, s.errorf("version %d: row %v has negative total weight %d (corrupt table)", v, c.Row, c.Weight)
		}
	}
	return st.schema, out, nil
}

// RowSnapshotAtEpoch returns the contents of the dynamic table at location
// as writer id left it at the end of epoch: the table at the version of
// id's last commit with an epoch at or before epoch. A writer that had not
// committed by then reads as the empty table.
//
// It is how a pipeline sees what one of its tables held at one of its own
// epochs when a later epoch of the same pipeline has already committed to
// it: after a crash, a table can be ahead of the pipeline's checkpoints.
func RowSnapshotAtEpoch(ctx context.Context, location string, writerID WriterID, epoch uint64) (*row.Schema, zset.Batch[row.Row], error) {
	tableStore, err := openStore(ctx, location)
	if err != nil {
		return nil, nil, err
	}
	tableState, err := tableStore.stateAtEpoch(ctx, writerID, epoch)
	if err != nil {
		return nil, nil, err
	}
	rows, err := readRowFiles(ctx, tableStore, tableState.schema, tableState.live, nil)
	if err != nil {
		return nil, nil, err
	}
	return tableState.schema, zset.Consolidate(rows), nil
}

// stateAtEpoch returns the table as the writer left it at the end of epoch
// (see RowSnapshotAtEpoch).
func (store *store) stateAtEpoch(ctx context.Context, writerID WriterID, epoch uint64) (state, error) {
	atEpoch, err := store.offsetAtEpoch(ctx, writerID, epoch)
	if err != nil {
		return state{}, err
	}
	then, err := store.stateAt(ctx, atEpoch.Version)
	if err != nil {
		return state{}, err
	}
	if then.tableID != atEpoch.Table {
		return state{}, store.errorf("the table was dropped and recreated while reading epoch %d", epoch)
	}
	return then, nil
}

// offsetAtEpoch returns the table ID and version of the latest commit of writer id
// with an epoch at or before epoch, or a zero offset if id had not committed by then.
// It walks the log back from latest; a checkpoint records every writer's
// last epoch, so a walk that reaches one can stop there unless the
// checkpoint's epoch for id is later than the one asked for.
//
// It fails rather than report 0 when the walk runs off the start of the
// log, because a cleaned-up log cannot say whether id had committed.
func (store *store) offsetAtEpoch(ctx context.Context, wanted WriterID, epoch uint64) (offset, error) {
	latest, err := store.latest(ctx)
	if err != nil {
		return offset{}, err
	}
	var tableID string
	for version := latest; version >= 1; version-- {
		commit, err := store.readCommit(ctx, version)
		if errors.Is(err, storage.ErrNotExist) {
			return offset{}, store.errorf("the epoch of writer %s is older than the retention period: the log starts after version %d", wanted, version)
		}
		if err != nil {
			return offset{}, err
		}
		if version == latest {
			tableID = commit.TableID
		} else if commit.TableID != tableID {
			return offset{}, store.errorf("the table was dropped and recreated while reading epoch %d", epoch)
		}
		if commit.Writer != nil && *commit.Writer == wanted && commit.Epoch <= epoch {
			return offset{Table: tableID, Version: version}, nil
		}
		if commit.Checkpoint {
			for _, writer := range commit.Writers {
				if writer.WriterID == wanted && writer.Epoch <= epoch {
					return offset{Table: tableID, Version: writer.Version}, nil
				}
			}
			if !slices.ContainsFunc(commit.Writers, func(writer WriterEpoch) bool { return writer.WriterID == wanted }) {
				return offset{}, nil // the writer had not committed by the checkpoint
			}
		}
	}
	return offset{}, nil
}

// RowPreview returns up to limit rows of the dynamic table at location
// (fewer if it has fewer), with the schema and version they were read at,
// and total, the table's live row count at that version (the sum of the
// weights). Everything comes from one version, read once.
//
// When no live data file holds a negative weight (an append-only table, or
// one compacted since its last removal), RowPreview stops reading files as
// soon as it has limit rows, and total comes from the log. Otherwise it
// reads and consolidates the whole table, as RowSnapshot does. A row with
// a weight above 1 counts as that many rows. The rows come in the order
// they first appear in the live files.
func RowPreview(ctx context.Context, location string, limit int) (schema *row.Schema, version int64, rows zset.Batch[row.Row], total int64, err error) {
	s, err := openStore(ctx, location)
	if err != nil {
		return nil, 0, nil, 0, err
	}
	v, err := s.latest(ctx)
	if err != nil {
		return nil, 0, nil, 0, err
	}
	st, err := s.stateAt(ctx, v)
	if err != nil {
		return nil, 0, nil, 0, err
	}
	if st.schema == nil && len(st.live) > 0 {
		return nil, 0, nil, 0, s.errorf("the table is typed (it has no schema): read it with Snapshot")
	}
	limit = max(limit, 0)
	if st.noRemovals {
		var got zset.Batch[row.Row]
		for _, f := range st.live {
			if len(got) >= limit {
				break
			}
			if got, err = readRowFileUpTo(ctx, s, f, got, limit); err != nil {
				return nil, 0, nil, 0, err
			}
		}
		got, _ = widenInts(st.schema, got)
		return st.schema, v, takeRows(zset.Consolidate(got), limit), st.rows, nil
	}
	all, err := readRowFiles(ctx, s, st.schema, st.live, nil)
	if err != nil {
		return nil, 0, nil, 0, err
	}
	out := zset.Consolidate(all)
	for _, c := range out {
		if c.Weight < 0 {
			return nil, 0, nil, 0, s.errorf("version %d: row %v has negative total weight %d (corrupt table)", v, c.Row, c.Weight)
		}
		total += c.Weight
	}
	return st.schema, v, takeRows(out, limit), total, nil
}

// takeRows returns the first changes of b that hold limit rows in all,
// lowering the weight of the last one if needed.
func takeRows(b zset.Batch[row.Row], limit int) zset.Batch[row.Row] {
	left := int64(limit)
	for i, c := range b {
		if c.Weight >= left {
			out := b[: i+1 : i+1]
			out[i].Weight = left
			if left == 0 {
				out = out[:i]
			}
			return out
		}
		left -= c.Weight
	}
	return b
}

// readRowFile appends the changes of one data file to into, as stored:
// the rows of a dynamic table, or the encoded rows of a typed one.
func readRowFile(ctx context.Context, tableStore *store, addFile AddFile, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	return readRowFileUpTo(ctx, tableStore, addFile, into, -1)
}

// readRowFileUpTo is readRowFile that stops once into holds limit changes
// (limit < 0: no limit). A read that runs to the end of the file checks
// that the file held what addFile records (see checkAdd); one that stops
// at the limit has not seen the whole file, so it cannot.
func readRowFileUpTo(ctx context.Context, tableStore *store, addFile AddFile, into zset.Batch[row.Row], limit int) (zset.Batch[row.Row], error) {
	file, err := tableStore.b.Open(ctx, addFile.Path)
	if err != nil {
		return nil, tableStore.errorf("data file %s: %w", addFile.Path, err)
	}
	defer file.Close()
	counted := &countingReader{reader: file}
	var changes int64
	err = eachRowBlock(ctx, counted, func(batch zset.Batch[row.Row]) error {
		changes += int64(len(batch))
		into = append(into, batch...)
		if limit >= 0 && len(into) >= limit {
			return errStopEarly
		}
		return nil
	})
	if errors.Is(err, errStopEarly) {
		return into, nil // the whole file was not read, so it cannot be checked
	}
	if err != nil {
		return nil, tableStore.errorf("data file %s: %w", addFile.Path, err)
	}
	if err := tableStore.checkAdd(addFile, changes, counted.bytesRead); err != nil {
		return nil, err
	}
	return into, nil
}

// readRowFiles reads several data files into one batch, sized up front from
// the row counts the commits recorded. The rows are read against schema
// (see widenInts); nil leaves them as they were written.
func readRowFiles(ctx context.Context, tableStore *store, schema *row.Schema, files []AddFile, into zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
	var n int64
	for _, f := range files {
		n += f.Rows
	}
	into = slices.Grow(into, int(n))
	var err error
	for _, f := range files {
		if into, err = readRowFile(ctx, tableStore, f, into); err != nil {
			return nil, err
		}
	}
	into, _ = widenInts(schema, into)
	return into, nil
}

// SchemaEntry is one version of a dynamic table's schema.
type SchemaEntry struct {
	// SchemaVersion counts schema changes, from 1.
	SchemaVersion int64
	// Version is the table version whose commit introduced the schema, and
	// Timestamp the time of that commit.
	Version   int64
	Timestamp time.Time
	Schema    *row.Schema
	// Changes is row.Diff from the previous schema version (for the first
	// version: every column, as an added column).
	Changes []row.Change
}

// SchemaHistory returns every schema version of the dynamic table at
// location, oldest first; nil for a typed or empty table. It reads the
// whole log.
func SchemaHistory(ctx context.Context, location string) ([]SchemaEntry, error) {
	commits, err := Log(ctx, location)
	if err != nil {
		return nil, err
	}
	var out []SchemaEntry
	var prev *row.Schema
	for _, c := range commits {
		if c.Schema == nil || (len(out) > 0 && c.SchemaVersion <= out[len(out)-1].SchemaVersion) {
			continue // a checkpoint repeats the current schema
		}
		out = append(out, SchemaEntry{
			SchemaVersion: c.SchemaVersion,
			Version:       c.Version,
			Timestamp:     c.Timestamp,
			Schema:        c.Schema,
			Changes:       row.Diff(prev, c.Schema),
		})
		prev = c.Schema
	}
	return out, nil
}

// schemaAt returns the schema in force at version v: that of the latest
// commit at or before v that records one. It is nil for v == 0 and for typed
// tables.
func (s *store) schemaAt(ctx context.Context, v int64) (*row.Schema, error) {
	for u := v; u >= 1; u-- {
		c, err := s.mustReadCommit(ctx, u)
		if err != nil {
			return nil, err
		}
		if c.SchemaVersion == 0 {
			return nil, nil
		}
		if c.Schema != nil {
			return c.Schema, nil
		}
	}
	return nil, nil
}

// Rows returns the change feed of the dynamic table at location as a
// plan.Source of row batches. It works like Source (same offsets, options and
// errors), and:
//
//   - each batch carries the schema in force at its end offset, and its
//     rows are read against that schema: rows from before a schema change
//     read with the appended columns as NULL, and an Int written before its
//     column widened to Float reads as a Float;
//   - Schema returns the table's latest schema, for binding a plan;
//   - SchemaAt returns the schema in force at an offset.
//
// name keys the source's offsets in checkpoints; see Source.
func Rows(name, location string, opts ...SourceOption) *RowsSource {
	var cfg sourceConfig
	for _, o := range opts {
		o(&cfg)
	}
	return &RowsSource{feed: feed{name: name, loc: location, cfg: cfg}}
}

// RowsSource is the change feed of a dynamic table; see Rows.
type RowsSource struct {
	feed

	cacheMu sync.Mutex
	cache   struct { // the schema at the end of the last Read
		table   string
		version int64
		schema  *row.Schema
	}
}

// Schema returns the latest schema of the table (nil if it has none yet).
func (t *RowsSource) Schema(ctx context.Context) (*row.Schema, error) {
	s, err := t.store(ctx)
	if err != nil {
		return nil, err
	}
	v, err := s.latest(ctx)
	if err != nil {
		return nil, err
	}
	return s.schemaAt(ctx, v)
}

// SchemaAt returns the schema in force at offset at (nil = the beginning,
// which has no schema).
func (t *RowsSource) SchemaAt(ctx context.Context, at []byte) (*row.Schema, error) {
	s, err := t.store(ctx)
	if err != nil {
		return nil, err
	}
	o, err := decodeOffset(at)
	if err != nil {
		return nil, s.errorf("source %s: %w", t.name, err)
	}
	if o.Version == 0 {
		return nil, nil
	}
	c, err := s.readCommit(ctx, o.Version)
	if err != nil || c.TableID != o.Table {
		return nil, t.recreated(s, o)
	}
	return t.schemaAt(ctx, s, o)
}

// SchemaChanges returns the schema changes of the epoch (from, to]: row.Diff
// of the schema at from (none at the beginning) and the schema at to, for
// the engine's event log. files.RowsSource has the same method.
func (t *RowsSource) SchemaChanges(ctx context.Context, from, to []byte) ([]row.Change, error) {
	a, err := t.SchemaAt(ctx, from)
	if err != nil {
		return nil, err
	}
	b, err := t.SchemaAt(ctx, to)
	if err != nil {
		return nil, err
	}
	return row.Diff(a, b), nil
}

// schemaAt is store.schemaAt with a one-entry cache for the common case
// where an epoch starts where the previous one ended.
func (t *RowsSource) schemaAt(ctx context.Context, s *store, o offset) (*row.Schema, error) {
	t.cacheMu.Lock()
	c := t.cache
	t.cacheMu.Unlock()
	if c.table == o.Table && c.version == o.Version && c.schema != nil {
		return c.schema, nil
	}
	return s.schemaAt(ctx, o.Version)
}

// Latest implements plan.Source.
func (t *RowsSource) Latest(ctx context.Context, from []byte) ([]byte, error) {
	return t.latest(ctx, from)
}

// LatestWithin stops at most parts data-changing versions past from. The
// engine calls it instead of Latest for a pipeline a cost budget is
// throttling, so that the epoch reads a smaller batch. Which versions an
// epoch takes changes nothing about what the pipeline finally commits: a
// smaller batch is more epochs over the same changes.
func (t *RowsSource) LatestWithin(ctx context.Context, from []byte, parts int) ([]byte, error) {
	return t.latestWithin(ctx, from, parts)
}

// Read implements plan.Source: the changes of the commits in (from, to],
// consolidated, with the schema in force at to.
func (t *RowsSource) Read(ctx context.Context, from, to []byte) (dataflow.RowBatch, error) {
	var (
		out    zset.Batch[row.Row]
		schema *row.Schema
	)
	s, f, e, err := t.each(ctx, from, to, func(s *store, _, _ offset, c Commit) error {
		if c.SchemaVersion == 0 && (c.DataChange || c.Checkpoint) {
			return s.errorf("source %s: the table is typed (it has no schema): read it with table.Source", t.name)
		}
		if c.Schema != nil {
			schema = c.Schema
		}
		if !c.DataChange {
			return nil
		}
		n := len(out)
		var err error
		if out, err = readRowFiles(ctx, s, nil, c.Adds, out); err != nil {
			return err
		}
		if t.cfg.appendOnly && zset.HasRetractions(out[n:]) {
			return s.errorf("source %s: version %d has a negative weight, but the source was declared AppendOnly", t.name, c.Version)
		}
		return nil
	})
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	if schema == nil && f.Version > 0 {
		// No schema change in the range: the schema at from still holds.
		if schema, err = t.schemaAt(ctx, s, f); err != nil {
			return dataflow.RowBatch{}, err
		}
	}
	if e.Version > 0 {
		t.cacheMu.Lock()
		t.cache.table, t.cache.version, t.cache.schema = e.Table, e.Version, schema
		t.cacheMu.Unlock()
	}
	out, _ = widenInts(schema, out)
	return dataflow.RowBatch{Schema: schema, Rows: zset.Consolidate(out)}, nil
}

// RowSink returns a plan.Sink that commits each epoch's row batch to the
// dynamic table at location as writer id (with Writer.CommitRows). Like
// Sink, it opens its Writer on the first Commit, and Reset drops the table
// for a full refresh.
func RowSink(location string, id WriterID) *RowsSink {
	return &RowsSink{loc: location, id: id}
}

// RowsSink is the sink returned by RowSink.
type RowsSink struct {
	loc string
	id  WriterID

	mu sync.Mutex
	w  *Writer
}

// Name identifies the sink in logs.
func (t *RowsSink) Name() string { return "table." + t.id.Pipeline + "." + t.id.Table }

// Commit implements plan.Sink.
func (t *RowsSink) Commit(ctx context.Context, epoch uint64, delta dataflow.RowBatch) error {
	writer, err := t.writer(ctx)
	if err != nil {
		return err
	}
	_, _, err = writer.CommitRows(ctx, epoch, delta.Schema, delta.Rows)
	return err
}

// StageEpoch implements dataflow.EpochStager.
func (sink *RowsSink) StageEpoch(ctx context.Context, epoch uint64) (dataflow.StagedDelta, error) {
	writer, err := sink.writer(ctx)
	if err != nil {
		return nil, err
	}
	return stageForSink(ctx, writer, epoch, func(ctx context.Context, staged *Staged, delta any) error {
		batch, _ := delta.(dataflow.RowBatch)
		if batch.Schema == nil {
			return nil
		}
		return staged.AddRows(ctx, batch.Schema, batch.Rows)
	})
}

// writer returns the sink's Writer, opened on the first call.
func (sink *RowsSink) writer(ctx context.Context) (*Writer, error) {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.w == nil {
		opened, err := OpenWriter(ctx, sink.loc, sink.id)
		if err != nil {
			return nil, err
		}
		sink.w = opened
	}
	return sink.w, nil
}

// LastEpoch reports the last epoch this sink committed to its table, and
// whether it ever committed one. See tableSink.LastEpoch.
func (sink *RowsSink) LastEpoch(ctx context.Context) (epoch uint64, committed bool, err error) {
	writer, err := sink.writer(ctx)
	if err != nil {
		return 0, false, err
	}
	return writer.LastEpoch(ctx)
}

// Reset drops the sink's table and forgets its Writer, so that the next
// Commit starts a fresh table.
func (t *RowsSink) Reset(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := Drop(ctx, t.loc); err != nil {
		return err
	}
	t.w = nil
	return nil
}

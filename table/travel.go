package table

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// Time travel: reading a table as it was at an older version.
//
// Every version stays readable until clean-up deletes what it needs (see
// Vacuum and CleanLog), and a tagged version stays readable until its tag
// is deleted (see CreateTag). AtVersion reads one version with Read;
// RowsAt is a source of one version's rows, for a query; ChangeRows is a
// source of the changes of a range of versions, one row per change.

// versionOption is the ReadOption of AtVersion.
type versionOption int64

// AtVersion makes Read return the table as it was at version. The
// version must exist and must still be inside the table's history: a
// version that clean-up has deleted is an error that says so. Do not
// combine it with AtEpoch.
func AtVersion(version int64) ReadOption { return versionOption(version) }

func (option versionOption) applyRead(config *readConfig) { config.version = int64(option) }

// stateAtVersion is stateAt for a version a user named, with errors that
// say what is wrong: a version after the latest one, and a version whose
// log entry clean-up has deleted.
func (store *store) stateAtVersion(ctx context.Context, version int64) (state, error) {
	latest, err := store.latest(ctx)
	if err != nil {
		return state{}, err
	}
	switch {
	case version < 1:
		return state{}, store.errorf("version %d does not exist: versions start at 1", version)
	case latest == 0:
		return state{}, store.errorf("version %d does not exist: the table has no versions yet", version)
	case version > latest:
		return state{}, store.errorf("version %d does not exist: the latest version is %d", version, latest)
	}
	if _, err := store.readCommit(ctx, version); errors.Is(err, storage.ErrNotExist) {
		oldest, _ := store.logStart(ctx)
		return state{}, store.errorf("version %d is no longer in the history: clean-up deleted it (the oldest version left is %d); tag a version to keep it", version, oldest)
	} else if err != nil {
		return state{}, err
	}
	return store.stateAt(ctx, version)
}

// VersionAt returns the latest version of the table at location that was
// committed at or before moment. It is an error when the table has no
// version that old, or when clean-up has deleted the versions that were.
func VersionAt(ctx context.Context, location string, moment time.Time) (int64, error) {
	reader, err := openReader(ctx, location)
	if err != nil {
		return 0, err
	}
	return reader.versionAt(ctx, moment)
}

func (store *store) versionAt(ctx context.Context, moment time.Time) (int64, error) {
	latest, err := store.latest(ctx)
	if err != nil {
		return 0, err
	}
	if latest == 0 {
		return 0, store.errorf("no version at or before %s: the table has no versions yet", moment.UTC().Format(time.RFC3339))
	}
	var oldest Commit
	for version := latest; version >= 1; version-- {
		commit, err := store.readCommit(ctx, version)
		if errors.Is(err, storage.ErrNotExist) {
			break
		}
		if err != nil {
			return 0, err
		}
		if !commit.Timestamp.After(moment) {
			return version, nil
		}
		oldest = commit
	}
	return 0, store.errorf("no version at or before %s: the oldest version in the history is %d, committed at %s",
		moment.UTC().Format(time.RFC3339), oldest.Version, oldest.Timestamp.UTC().Format(time.RFC3339))
}

// At names the version of a table that a time-travel read reads. Set
// exactly one field.
type At struct {
	// Version is a version number, from 1.
	Version int64
	// Timestamp means the latest version committed at or before it.
	Timestamp time.Time
	// Tag is the name of a tag (see CreateTag): the version it pins.
	Tag string
}

// String returns the clause as SQL writes it, such as "VERSION => 2".
func (travel At) String() string {
	switch {
	case travel.Tag != "":
		return "TAG => " + strconv.Quote(travel.Tag)
	case !travel.Timestamp.IsZero():
		return "TIMESTAMP => '" + travel.Timestamp.UTC().Format(time.RFC3339Nano) + "'"
	}
	return "VERSION => " + strconv.FormatInt(travel.Version, 10)
}

// check reports an At that does not name exactly one version.
func (travel At) check() error {
	set := 0
	if travel.Version != 0 {
		set++
	}
	if !travel.Timestamp.IsZero() {
		set++
	}
	if travel.Tag != "" {
		set++
	}
	switch {
	case set != 1:
		return errors.New("a time-travel read needs exactly one of a version, a timestamp or a tag")
	case travel.Version < 0:
		return fmt.Errorf("version %d does not exist: versions start at 1", travel.Version)
	}
	return nil
}

// resolve returns the version travel names now. A version, and a timestamp in
// the past, always name the same version. A tag names the version it
// pins now, which changes when the tag is deleted and created again.
func (travel At) resolve(ctx context.Context, store *store) (int64, error) {
	switch {
	case travel.Tag != "":
		tag, err := store.tag(ctx, travel.Tag)
		if err != nil {
			return 0, err
		}
		return tag.Version, nil
	case !travel.Timestamp.IsZero():
		return store.versionAt(ctx, travel.Timestamp)
	}
	return travel.Version, nil
}

// readVersion returns the rows of a dynamic table at one version,
// consolidated, and the schema in force there. A data file that is gone
// is reported as deleted by clean-up.
func (store *store) readVersion(ctx context.Context, current state) (*row.Schema, zset.Batch[row.Row], error) {
	if current.schema == nil {
		return nil, nil, store.errorf("the table is typed (it has no schema): time travel reads only dynamic tables")
	}
	rows, err := readRowFiles(ctx, store, current.schema, current.live, nil)
	if errors.Is(err, storage.ErrNotExist) {
		return nil, nil, store.errorf("version %d has missing data: clean-up deleted its files; tag a version to keep it: %w", current.version, err)
	}
	if err != nil {
		return nil, nil, err
	}
	rows, err = consolidateSnapshot(store, current.version, rows)
	return current.schema, rows, err
}

// travelSource is what RowsAt and ChangeRows share: the table, its
// store, and the errors of an offset that no longer fits the table.
type travelSource struct {
	name     string
	location string
	cfg      sourceConfig

	lock   sync.Mutex
	opened *store
}

// Name implements plan.Source.
func (source *travelSource) Name() string { return source.name }

// AppendOnly implements plan.AppendOnlySource. A version read through a
// tag can move, and moving it retracts the rows of the old version, so
// neither source may feed a streaming table.
func (source *travelSource) AppendOnly() bool { return false }

// TableLocation returns the location of the table the source reads, in
// normalized form, so that the engine and the dashboard see which table
// it depends on.
func (source *travelSource) TableLocation() string { return NormalizeLocation(source.location) }

func (source *travelSource) store(ctx context.Context) (*store, error) {
	source.lock.Lock()
	defer source.lock.Unlock()
	if source.opened == nil {
		if source.cfg.open != nil {
			ctx = storage.WithOpener(ctx, source.cfg.open)
		}
		opened, err := openStore(ctx, source.location)
		if err != nil {
			return nil, err
		}
		source.opened = opened
	}
	return source.opened, nil
}

// recreated is the error of an offset from a table that was dropped
// since, such as by a full refresh of the pipeline that writes it.
func (source *travelSource) recreated(store *store, earlier offset) error {
	return store.errorf("source %s: the table was dropped or recreated after version %d of table id %s was read; run a full refresh of the reading pipeline",
		source.name, earlier.Version, earlier.Table)
}

// RowsAt returns a source of the rows of the dynamic table at location
// at one version, for a query that reads an older version of a table
// (FROM t AT (VERSION => 2) in SQL).
//
// Its offset is the version it read, with the table id. The first update
// reads every row of that version. Later updates read nothing while the
// version stays the same; when a tag is moved to another version, the
// next update reads the difference between the two versions, so the
// query follows the tag. A version number and a past timestamp never
// move.
//
// The source never reports that it is append-only, so it cannot feed a
// streaming table. name keys its offsets; see Source.
func RowsAt(name, location string, travel At, opts ...SourceOption) *SnapshotSource {
	var cfg sourceConfig
	for _, option := range opts {
		option(&cfg)
	}
	return &SnapshotSource{travelSource: travelSource{name: name, location: location, cfg: cfg}, travel: travel}
}

// SnapshotSource is the source of RowsAt.
type SnapshotSource struct {
	travelSource
	travel At
}

// Kind returns "table", the kind of this source.
func (source *SnapshotSource) Kind() string { return "table" }

// At returns the version the source reads, as it was given.
func (source *SnapshotSource) At() At { return source.travel }

// Schema returns the schema in force at the version the source reads, or
// nil when the table has no versions yet (the query waits for it, as
// for the change feed of a table that was never written).
func (source *SnapshotSource) Schema(ctx context.Context) (*row.Schema, error) {
	if err := source.travel.check(); err != nil {
		return nil, err
	}
	store, err := source.store(ctx)
	if err != nil {
		return nil, err
	}
	latest, err := store.latest(ctx)
	if err != nil || latest == 0 {
		return nil, err
	}
	version, err := source.travel.resolve(ctx, store)
	if err != nil {
		return nil, err
	}
	current, err := store.stateAtVersion(ctx, version)
	if err != nil {
		return nil, err
	}
	if current.schema == nil {
		return nil, store.errorf("the table is typed (it has no schema): time travel reads only dynamic tables")
	}
	return current.schema, nil
}

// Latest implements plan.Source: the version the source reads now, or
// from when that is the version it read already.
func (source *SnapshotSource) Latest(ctx context.Context, from []byte) ([]byte, error) {
	if err := source.travel.check(); err != nil {
		return nil, err
	}
	store, err := source.store(ctx)
	if err != nil {
		return nil, err
	}
	latest, err := store.latest(ctx)
	if err != nil {
		return nil, err
	}
	if latest == 0 {
		return from, nil
	}
	version, err := source.travel.resolve(ctx, store)
	if err != nil {
		return nil, err
	}
	current, err := store.stateAtVersion(ctx, version)
	if err != nil {
		return nil, err
	}
	earlier, err := decodeOffset(from)
	if err != nil {
		return nil, store.errorf("source %s: %w", source.name, err)
	}
	if earlier.Version > 0 && earlier.Table != current.tableID {
		return nil, source.recreated(store, earlier)
	}
	if earlier.Version == version {
		return from, nil
	}
	return encodeOffset(offset{Table: current.tableID, Version: version})
}

// Read implements plan.Source: the rows of the version at until, less
// the rows of the version at from when there is one.
func (source *SnapshotSource) Read(ctx context.Context, from, until []byte) (dataflow.RowBatch, error) {
	store, err := source.store(ctx)
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	earlier, err := decodeOffset(from)
	if err != nil {
		return dataflow.RowBatch{}, store.errorf("source %s: %w", source.name, err)
	}
	later, err := decodeOffset(until)
	if err != nil {
		return dataflow.RowBatch{}, store.errorf("source %s: %w", source.name, err)
	}
	if later.Version == 0 || (later.Table == earlier.Table && later.Version == earlier.Version) {
		schema, _ := source.schemaOf(ctx, store, earlier)
		return dataflow.RowBatch{Schema: schema}, nil
	}
	current, err := store.stateAtVersion(ctx, later.Version)
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	if current.tableID != later.Table {
		return dataflow.RowBatch{}, source.recreated(store, later)
	}
	schema, rows, err := store.readVersion(ctx, current)
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	if earlier.Version > 0 {
		before, err := store.stateAtVersion(ctx, earlier.Version)
		if err != nil {
			return dataflow.RowBatch{}, err
		}
		if before.tableID != earlier.Table {
			return dataflow.RowBatch{}, source.recreated(store, earlier)
		}
		_, old, err := store.readVersion(ctx, before)
		if err != nil {
			return dataflow.RowBatch{}, err
		}
		// Rows are read against the newer schema, so that a row that is
		// in both versions cancels out.
		old, _ = widenInts(schema, old)
		for _, change := range old {
			rows = append(rows, zset.Change[row.Row]{Row: change.Row, Weight: -change.Weight})
		}
		rows = zset.Consolidate(rows)
	}
	return dataflow.RowBatch{Schema: schema, Rows: rows}, nil
}

// schemaOf returns the schema at an offset, nil at the beginning.
func (source *SnapshotSource) schemaOf(ctx context.Context, store *store, at offset) (*row.Schema, error) {
	if at.Version == 0 {
		return nil, nil
	}
	return store.schemaAt(ctx, at.Version)
}

// The columns ChangeRows adds after the table's own columns. They follow
// the names of the Databricks change data feed.
const (
	// CommitVersionColumn is the version whose commit made the change.
	CommitVersionColumn = "_commit_version"
	// CommitTimestampColumn is when that commit was made.
	CommitTimestampColumn = "_commit_timestamp"
	// ChangeTypeColumn is ChangeInsert or ChangeDelete.
	ChangeTypeColumn = "_change_type"
)

// The values of ChangeTypeColumn.
const (
	// ChangeInsert is a row the commit added.
	ChangeInsert = "insert"
	// ChangeDelete is a row the commit removed.
	ChangeDelete = "delete"
)

// ChangeRows returns a source of the changes that the versions first to
// last (both included) made to the dynamic table at location: one row
// per change, with the table's columns (as of version last) followed by
// CommitVersionColumn, CommitTimestampColumn and ChangeTypeColumn. A row
// added twice in one commit is two rows. An update is a delete of the
// old row and an insert of the new one, in the same version. Versions
// that change no data (compaction, checkpoints) add nothing.
//
// The range is fixed, so the source reads it once. Every version in it
// must still be in the table's history: a change feed is kept only for
// the retention period, and a tag does not keep it. name keys its
// offsets; see Source.
func ChangeRows(name, location string, first, last int64, opts ...SourceOption) *ChangesSource {
	var cfg sourceConfig
	for _, option := range opts {
		option(&cfg)
	}
	return &ChangesSource{travelSource: travelSource{name: name, location: location, cfg: cfg}, first: first, last: last}
}

// ChangesSource is the source of ChangeRows.
type ChangesSource struct {
	travelSource
	first, last int64
}

// Kind returns "table", the kind of this source.
func (source *ChangesSource) Kind() string { return "table" }

// Range returns the first and last version the source reads.
func (source *ChangesSource) Range() (first, last int64) { return source.first, source.last }

// check reports a range that is empty or reversed, or that the table has
// not reached yet.
func (source *ChangesSource) check(ctx context.Context, store *store) (latest int64, err error) {
	if source.first < 1 {
		return 0, store.errorf("table_changes: the first version is %d, but versions start at 1", source.first)
	}
	if source.last < source.first {
		return 0, store.errorf("table_changes: the last version (%d) is before the first (%d)", source.last, source.first)
	}
	latest, err = store.latest(ctx)
	if err != nil {
		return 0, err
	}
	if latest != 0 && source.last > latest {
		return 0, store.errorf("table_changes: version %d does not exist: the latest version is %d", source.last, latest)
	}
	return latest, nil
}

// changeSchema returns schema with the three change columns appended.
func changeSchema(schema *row.Schema) (*row.Schema, error) {
	columns := schema.Columns()
	for _, name := range []string{CommitVersionColumn, CommitTimestampColumn, ChangeTypeColumn} {
		if _, taken := schema.Index(name); taken {
			return nil, fmt.Errorf("table_changes: the table has a column named %s, which the change columns need", name)
		}
	}
	columns = append(columns,
		row.Column{Name: CommitVersionColumn, Kind: row.KindInt},
		row.Column{Name: CommitTimestampColumn, Kind: row.KindTimestamp},
		row.Column{Name: ChangeTypeColumn, Kind: row.KindString})
	return row.NewSchema(columns...)
}

// Schema returns the table's schema at the last version of the range, with
// the change columns appended, or nil when the table has no versions yet.
func (source *ChangesSource) Schema(ctx context.Context) (*row.Schema, error) {
	store, err := source.store(ctx)
	if err != nil {
		return nil, err
	}
	latest, err := source.check(ctx, store)
	if err != nil || latest == 0 {
		return nil, err
	}
	current, err := store.stateAtVersion(ctx, source.last)
	if err != nil {
		return nil, err
	}
	if current.schema == nil {
		return nil, store.errorf("the table is typed (it has no schema): table_changes reads only dynamic tables")
	}
	return changeSchema(current.schema)
}

// Latest implements plan.Source: the last version of the range, once.
func (source *ChangesSource) Latest(ctx context.Context, from []byte) ([]byte, error) {
	store, err := source.store(ctx)
	if err != nil {
		return nil, err
	}
	latest, err := source.check(ctx, store)
	if err != nil {
		return nil, err
	}
	if latest == 0 || len(from) > 0 {
		return from, nil
	}
	current, err := store.stateAtVersion(ctx, source.last)
	if err != nil {
		return nil, err
	}
	return encodeOffset(offset{Table: current.tableID, Version: source.last})
}

// Read implements plan.Source: every change of the range, read once.
func (source *ChangesSource) Read(ctx context.Context, from, until []byte) (dataflow.RowBatch, error) {
	store, err := source.store(ctx)
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	later, err := decodeOffset(until)
	if err != nil {
		return dataflow.RowBatch{}, store.errorf("source %s: %w", source.name, err)
	}
	if len(from) > 0 || later.Version == 0 {
		return dataflow.RowBatch{}, nil
	}
	current, err := store.stateAtVersion(ctx, source.last)
	if err != nil {
		return dataflow.RowBatch{}, err
	}
	if current.tableID != later.Table {
		return dataflow.RowBatch{}, source.recreated(store, later)
	}
	schema, err := changeSchema(current.schema)
	if err != nil {
		return dataflow.RowBatch{}, store.errorf("%w", err)
	}
	width := current.schema.Len()
	var out zset.Batch[row.Row]
	for version := source.first; version <= source.last; version++ {
		commit, err := store.readCommit(ctx, version)
		if errors.Is(err, storage.ErrNotExist) {
			oldest, _ := store.logStart(ctx)
			return dataflow.RowBatch{}, store.errorf("table_changes: version %d is no longer in the history: clean-up deleted it (the oldest version left is %d)", version, oldest)
		}
		if err != nil {
			return dataflow.RowBatch{}, err
		}
		if commit.TableID != later.Table {
			return dataflow.RowBatch{}, source.recreated(store, later)
		}
		if !commit.DataChange {
			continue
		}
		changes, err := readRowFiles(ctx, store, current.schema, commit.Adds, nil)
		if errors.Is(err, storage.ErrNotExist) {
			return dataflow.RowBatch{}, store.errorf("table_changes: version %d has missing data: clean-up deleted its files: %w", version, err)
		}
		if err != nil {
			return dataflow.RowBatch{}, err
		}
		inserted := row.Make(row.Int(version), row.Timestamp(commit.Timestamp), row.String(ChangeInsert))
		deleted := row.Make(row.Int(version), row.Timestamp(commit.Timestamp), row.String(ChangeDelete))
		for _, change := range changes {
			kind, weight := inserted, change.Weight
			if weight < 0 {
				kind, weight = deleted, -weight
			}
			out = append(out, zset.Change[row.Row]{Row: row.Concat(change.Row, width, kind), Weight: weight})
		}
	}
	return dataflow.RowBatch{Schema: schema, Rows: zset.Consolidate(out)}, nil
}

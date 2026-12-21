// Package deltacopy writes the Delta copy of a table: a Delta Lake table
// beside a stream table that holds the table's current rows, so that
// Spark, Databricks, DuckDB, Polars, Trino and delta-rs can read it
// (ADR-0042). The stream table stays the source of truth. The copy is
// derived from it, and the engine never reads the copy.
//
// The engine writes the copy as an extra sink of the table: after the
// table's commit of an epoch and before the epoch's commit record. A
// table turns it on with the table property delta.copy (see
// plan.DeltaCopyOf).
//
// # Files
//
// The rows are spread over a number of files by a hash of each row, so
// that a commit rewrites only the files whose rows changed. A file of a
// bucket whose rows did not change stays. A file whose rows changed is
// removed, and a new file with the bucket's new rows is added in the same
// Delta commit: an update or a delete is a remove and an add, the way
// Delta's copy-on-write writers do it. The number of buckets doubles when
// the files grow past FileRows rows on average. It never shrinks.
//
// # Weights
//
// A stream table is a Z-set: a row has a count, its weight. Delta keeps
// rows. With Rows (the default), a row of weight n is written n times, so
// the copy reads as the same rows as `stream show`. With Column, a row is
// written once with its weight in the column _weight.
//
// # Exactly once
//
// Each Delta commit carries a txn action whose appId names the table's
// writer and whose version is the epoch: Delta's own key for
// exactly-once writes, which Spark's foreachBatch writers use the same
// way. The commit's commitInfo also holds the state the next commit
// needs: the epoch, the table version, the buckets and the live file of
// each. A commit claims its log entry with PutIfAbsent. Data file names
// hold the bucket, the epoch and a hash of the rows, so a replay of an
// epoch writes the same files and the same entry. A replay that finds
// its entry taken by the same commit succeeds as that commit; one that
// finds another commit there reads the log again and tries again.
//
// The data files are written as deferred writes of the epoch's sync
// group and the log entry as an ordered write, so a log entry never
// survives a crash without its files (ADR-0011).
package deltacopy

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/parquet"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Weights is how the weight of a row reaches the copy.
type Weights int

const (
	// Rows writes a row of weight n as n rows. The copy reads as the same
	// rows as the table.
	Rows Weights = iota
	// Column writes a row once, with its weight in the column _weight. A
	// reader must SUM(_weight), not COUNT(*).
	Column
)

// String is the weights mode as the delta.copy.weights property writes it.
func (weights Weights) String() string {
	if weights == Column {
		return "column"
	}
	return "rows"
}

// WeightColumn is the column that holds the weight in Column mode.
const WeightColumn = "_weight"

// DefaultFileRows is the most rows a data file holds on average before
// the copy doubles its number of buckets. A file is built in memory, so
// this also bounds the memory of writing one.
const DefaultFileRows = 1 << 19

// maxBuckets bounds the number of data files of a copy.
const maxBuckets = 1 << 16

// SinkName is the name of the sink in logs and errors.
const SinkName = "delta_copy"

// Config says which table a Sink copies, and where to.
type Config struct {
	// Table is the location of the stream table.
	Table string
	// Writer is the table's writer: its pipeline and name. The copy reads
	// the table at the epochs of this writer, and names it in its txn
	// actions.
	Writer table.WriterID
	// Location is where the copy is written: a path or a URL that
	// storage.Open accepts.
	Location string
	// Weights is how weights reach the copy.
	Weights Weights
	// FileRows is the average rows per data file before the copy doubles
	// its buckets; 0 means DefaultFileRows.
	FileRows int
	// Maintenance sets the checkpoints and the clean-up (maintenance.go).
	Maintenance Maintenance
	// Clock is the time the copy writes in its commits and measures the
	// retention against; nil means time.Now. Tests move it.
	Clock func() time.Time
}

// Beside returns the default location of the copy of the table at
// tableLocation: the same location with "_delta" added, beside the table
// as its quarantine table is.
func Beside(tableLocation string) string {
	path, query, hasQuery := strings.Cut(tableLocation, "?")
	path = strings.TrimRight(path, "/") + "_delta"
	if hasQuery {
		return path + "?" + query
	}
	return path
}

// Sink writes the Delta copy of one table. It is a plan.Sink: the engine
// calls Commit after the table's commit of each epoch, and Reset on a
// full refresh. It is safe for concurrent use.
type Sink struct {
	config Config
	guard  sync.Mutex
	// known is the state of the copy after this sink's last read or
	// write of its log; nil until then. Another writer can move the log
	// on (a Reset through another Sink of the same table); a commit that
	// finds its entry taken reads the log again.
	known *copyState
	// checkpointed is the version of the copy's newest checkpoint as
	// _last_checkpoint names it, -1 for none; read once, then kept.
	checkpointed    int64
	checkpointKnown bool
}

// New returns the sink that writes the copy config describes.
func New(config Config) *Sink {
	if config.FileRows <= 0 {
		config.FileRows = DefaultFileRows
	}
	config.Maintenance = config.Maintenance.withDefaults()
	return &Sink{config: config}
}

// Name implements plan.Sink.
func (sink *Sink) Name() string { return SinkName }

// Location is where the copy is written.
func (sink *Sink) Location() string { return sink.config.Location }

// Commit implements plan.Sink: it brings the copy to the table as of
// epoch. delta is the table's change in the epoch. When it has no rows
// and the schema the copy holds, the copy is already right and nothing
// is read.
func (sink *Sink) Commit(ctx context.Context, epoch uint64, delta dataflow.RowBatch) error {
	return sink.copyEpoch(ctx, epoch, len(delta.Rows) > 0, delta.Schema)
}

// StageEpoch implements the engine's staging of a large epoch. The copy
// is made from the table, not from the delta, so the pieces are not kept:
// a staged epoch only notes whether a piece had rows and the schema.
func (sink *Sink) StageEpoch(_ context.Context, epoch uint64) (dataflow.StagedDelta, error) {
	return &stagedEpoch{sink: sink, epoch: epoch}, nil
}

type stagedEpoch struct {
	sink    *Sink
	epoch   uint64
	changed bool
	schema  *row.Schema
}

func (staged *stagedEpoch) Add(_ context.Context, delta any) error {
	batch, ok := delta.(dataflow.RowBatch)
	if !ok {
		return fmt.Errorf("%s: a staged piece is %T, not a row batch", SinkName, delta)
	}
	staged.changed = staged.changed || len(batch.Rows) > 0
	if batch.Schema != nil {
		staged.schema = batch.Schema
	}
	return nil
}

func (staged *stagedEpoch) Commit(ctx context.Context) error {
	return staged.sink.copyEpoch(ctx, staged.epoch, staged.changed, staged.schema)
}

func (staged *stagedEpoch) Discard(context.Context) {}

// LastEpoch implements the engine's check that a sink is not ahead of the
// pipeline's checkpoints: the epoch of the copy's latest commit.
func (sink *Sink) LastEpoch(ctx context.Context) (uint64, bool, error) {
	sink.guard.Lock()
	defer sink.guard.Unlock()
	bucket, err := sink.open(ctx)
	if err != nil {
		return 0, false, err
	}
	current, err := sink.load(ctx, bucket)
	if err != nil {
		return 0, false, err
	}
	return current.epoch, current.found, nil
}

// Reset implements the engine's full refresh: one Delta commit removes
// every file, so the copy reads as empty until the refresh writes the
// table again. The history of the copy stays, as a Delta table's history
// stays when Databricks refreshes it. A copy with no files is left as it
// is, so a refresh that is run again does nothing here.
func (sink *Sink) Reset(ctx context.Context) error {
	sink.guard.Lock()
	defer sink.guard.Unlock()
	bucket, err := sink.open(ctx)
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		current, err := sink.load(ctx, bucket)
		if err != nil {
			return err
		}
		if !current.found || len(current.files) == 0 {
			return nil
		}
		next := current.withFiles(nil)
		next.version = current.version + 1
		entry := commitEntry(sink.config, current, next, commitChanges{removes: current.files, operation: "STREAM COPY RESET"})
		err = bucket.PutIfAbsent(ctx, logKey(next.version), bytes.NewReader(entry))
		if err == nil {
			sink.known = &next
			return nil
		}
		sink.known = nil
		if !errors.Is(err, storage.ErrExists) || attempt >= maxAttempts {
			return fmt.Errorf("%s: reset %s: %w", SinkName, sink.config.Location, err)
		}
	}
}

// maxAttempts bounds how often a commit reads the log again after it
// found its entry taken by another commit.
const maxAttempts = 3

func (sink *Sink) open(ctx context.Context) (storage.Bucket, error) {
	bucket, err := storage.Open(ctx, sink.config.Location)
	if err != nil {
		return nil, fmt.Errorf("%s: open %s: %w", SinkName, sink.config.Location, err)
	}
	return bucket, nil
}

// load returns the state of the copy: the one this sink knows, or the
// one its log says.
func (sink *Sink) load(ctx context.Context, bucket storage.Bucket) (copyState, error) {
	if sink.known != nil {
		return *sink.known, nil
	}
	current, err := readState(ctx, bucket)
	if err != nil {
		return copyState{}, fmt.Errorf("%s: %s: %w", SinkName, sink.config.Location, err)
	}
	if current.found && current.writer != sink.config.Writer {
		return copyState{}, fmt.Errorf("%s: %s is the Delta copy of table %s, not of %s; give this table another delta.copy location",
			SinkName, sink.config.Location, current.writer, sink.config.Writer)
	}
	sink.known = &current
	return current, nil
}

// copyEpoch brings the copy to the table as of epoch. changed says
// whether the epoch changed the table's rows, and schema is the table's
// schema after it (nil when not known).
// sameSchema reports whether the copy's latest commit has the schema the
// table has now; a nil schema is the one the table had.
func (sink *Sink) sameSchema(current copyState, schema *row.Schema) bool {
	if schema == nil {
		return true
	}
	text, err := schemaString(columnsOf(schema, sink.config.Weights))
	return err == nil && current.schema == schemaHash(text)
}

func (sink *Sink) copyEpoch(ctx context.Context, epoch uint64, changed bool, schema *row.Schema) error {
	sink.guard.Lock()
	defer sink.guard.Unlock()
	bucket, err := sink.open(ctx)
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		current, err := sink.load(ctx, bucket)
		if err != nil {
			return err
		}
		if current.found && current.epoch >= epoch {
			return sink.maintainIfDue(ctx, bucket) // a replay of an epoch the copy holds
		}
		if current.found && !changed && current.weights == sink.config.Weights && sink.sameSchema(current, schema) {
			return sink.maintainIfDue(ctx, bucket) // the epoch did not change the table
		}
		next, done, err := sink.write(ctx, bucket, epoch, current)
		if err != nil {
			return err
		}
		if done {
			return sink.maintainIfDue(ctx, bucket)
		}
		sink.known = nil
		if attempt >= maxAttempts {
			return fmt.Errorf("%s: %s: Delta version %d is taken by another writer; run again", SinkName, sink.config.Location, next)
		}
	}
}

// write writes the commit that brings the copy from current to the table
// at epoch. It reports done when the copy is at the table, by this commit,
// by a replay of it, or because nothing changed; otherwise the Delta
// version next was taken by another commit and the caller tries again.
func (sink *Sink) write(ctx context.Context, bucket storage.Bucket, epoch uint64, current copyState) (int64, bool, error) {
	snapshot, err := table.Read(ctx, sink.config.Table, table.AtEpoch(sink.config.Writer, epoch))
	if err != nil {
		return 0, false, fmt.Errorf("%s: read table %s at epoch %d: %w", SinkName, sink.config.Writer, epoch, err)
	}
	if snapshot.Schema == nil {
		return 0, true, nil // the table has no commit yet
	}
	cols := columnsOf(snapshot.Schema, sink.config.Weights)
	if err := checkNames(snapshot.Schema.Names(), sink.config.Weights); err != nil {
		return 0, false, fmt.Errorf("%s: table %s: %w", SinkName, sink.config.Writer, err)
	}
	schemaText, err := schemaString(cols)
	if err != nil {
		return 0, false, fmt.Errorf("%s: table %s: %w", SinkName, sink.config.Writer, err)
	}
	next := copyState{
		found:        true,
		writer:       sink.config.Writer,
		epoch:        epoch,
		tableVersion: snapshot.Version,
		schema:       schemaHash(schemaText),
		weights:      sink.config.Weights,
	}
	if current.found {
		next.version = current.version + 1
	}
	groups, buckets := spread(snapshot.Rows, sink.config.Weights, max(current.buckets, 1), sink.config.FileRows)
	next.buckets = buckets
	old := map[int]liveFile{}
	for _, file := range current.files {
		old[file.Bucket] = file
	}
	var changes commitChanges
	for index, group := range groups {
		if len(group) == 0 {
			continue
		}
		hash := groupHash(schemaText, sink.config.Weights, group)
		if file, ok := old[index]; ok && file.Hash == hash {
			next.files = append(next.files, file)
			delete(old, index)
			continue
		}
		file, err := sink.writeFile(ctx, bucket, cols, index, epoch, hash, group)
		if err != nil {
			return 0, false, err
		}
		next.files = append(next.files, file)
		changes.adds = append(changes.adds, file)
	}
	for _, file := range old {
		changes.removes = append(changes.removes, file)
	}
	slices.SortFunc(changes.removes, func(left, right liveFile) int { return cmp.Compare(left.Bucket, right.Bucket) })
	newSchema := !current.found || current.schema != next.schema
	if !newSchema && len(changes.adds) == 0 && len(changes.removes) == 0 {
		return 0, true, nil // the rows are the ones the copy holds
	}
	changes.metadata, changes.schemaText = newSchema, schemaText
	changes.operation = "STREAM COPY"
	entry := commitEntry(sink.config, current, next, changes)
	err = bucket.PutIfAbsent(ctx, logKey(next.version), bytes.NewReader(entry))
	if errors.Is(err, storage.ErrExists) {
		taken, readErr := readCommit(ctx, bucket, next.version)
		if readErr != nil {
			return 0, false, fmt.Errorf("%s: %s: %w", SinkName, sink.config.Location, readErr)
		}
		if !taken.sameCommit(next) {
			return next.version, false, nil
		}
		// The same commit is there: a run of this epoch that crashed
		// before its caller saw the result. It succeeds as that run did.
		err = nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("%s: commit %s: %w", SinkName, logKey(next.version), err)
	}
	sink.known = &next
	return next.version, true, nil
}

// weighted is one row of the table and its weight.
type weighted struct {
	row    row.Row
	weight int64
}

// spread puts the table's rows into buckets by a hash of each row, each
// bucket sorted by the row's encoding, so the same rows give the same
// files on every run. It starts from the copy's buckets and doubles them
// while the files would hold more than fileRows rows on average.
func spread(rows zset.Batch[row.Row], weights Weights, buckets, fileRows int) ([][]weighted, int) {
	var total int64
	for _, change := range rows {
		if change.Weight <= 0 {
			continue
		}
		if weights == Column {
			total++
		} else {
			total += change.Weight
		}
	}
	for int64(buckets)*int64(fileRows) < total && buckets < maxBuckets {
		buckets *= 2
	}
	groups := make([][]weighted, buckets)
	for _, change := range rows {
		if change.Weight <= 0 {
			continue
		}
		hasher := fnv.New64a()
		hasher.Write([]byte(change.Row.Encoding()))
		index := hasher.Sum64() % uint64(buckets)
		groups[index] = append(groups[index], weighted{row: change.Row, weight: change.Weight})
	}
	for _, group := range groups {
		slices.SortFunc(group, func(left, right weighted) int {
			return strings.Compare(left.row.Encoding(), right.row.Encoding())
		})
	}
	return groups, buckets
}

// groupHash names the rows of one bucket: the same rows under the same
// schema and weights mode give the same hash on every run.
func groupHash(schema string, weights Weights, group []weighted) string {
	hasher := sha256.New()
	fmt.Fprintf(hasher, "stream delta copy 1\n%s\n%s\n", schema, weights)
	var scratch [binary.MaxVarintLen64]byte
	for _, line := range group {
		encoding := line.row.Encoding()
		hasher.Write(scratch[:binary.PutUvarint(scratch[:], uint64(len(encoding)))])
		hasher.Write([]byte(encoding))
		hasher.Write(scratch[:binary.PutVarint(scratch[:], line.weight)])
	}
	return hex.EncodeToString(hasher.Sum(nil)[:16])
}

// writeFile writes the Parquet file of one bucket. Its name holds the
// bucket, the epoch and the hash of its rows, so a replay of the epoch
// writes the same file.
func (sink *Sink) writeFile(ctx context.Context, bucket storage.Bucket, cols []parquet.Column, index int, epoch uint64, hash string, group []weighted) (liveFile, error) {
	var lines []row.Row
	width := len(cols)
	if sink.config.Weights == Column {
		width--
	}
	for _, line := range group {
		if sink.config.Weights == Column {
			lines = append(lines, row.Concat(line.row, width, row.Make(row.Int(line.weight))))
			continue
		}
		for range line.weight {
			lines = append(lines, line.row)
		}
	}
	var buf bytes.Buffer
	if _, err := parquet.Write(&buf, cols, lines, parquet.GZIP); err != nil {
		return liveFile{}, fmt.Errorf("%s: table %s: %w", SinkName, sink.config.Writer, err)
	}
	name := fmt.Sprintf("part-%05d-%020d-%s.parquet", index, epoch, hash)
	// Deferred: the file is reached only through the log entry, an
	// ordered write that comes after it.
	if err := bucket.Put(storage.Defer(ctx), name, bytes.NewReader(buf.Bytes())); err != nil {
		return liveFile{}, fmt.Errorf("%s: write %s: %w", SinkName, name, err)
	}
	return liveFile{Bucket: index, Path: name, Hash: hash, Rows: int64(len(lines)), Size: int64(buf.Len())}, nil
}

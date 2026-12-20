package engine

import (
	"context"
	"iter"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// tableWriter writes one table's deltas, one commit per epoch. It is the
// part of *table.Writer that the engine uses.
type tableWriter interface {
	// Commit stores the changes of an epoch. It is idempotent: if this
	// writer already committed epoch (or a later one), it does nothing and
	// returns committed == false.
	Commit(ctx context.Context, epoch uint64, changes iter.Seq2[any, int64]) (version int64, committed bool, err error)
	// LastEpoch returns the last epoch this writer committed.
	LastEpoch(ctx context.Context) (epoch uint64, ok bool, err error)
	// CommitRows is Commit for a dynamic table, with the rows' schema.
	CommitRows(ctx context.Context, epoch uint64, schema *row.Schema, changes zset.Batch[row.Row]) (version int64, committed bool, err error)
}

// watermarkWriter is implemented by table writers that record the table's
// watermark in each commit (table.Writer.SetWatermark).
type watermarkWriter interface {
	SetWatermark(mark *table.Watermark)
}

// markCommit gives writer the watermark that node, the table about to be
// committed, holds now that its epoch is over, or none. A pipeline that
// reads the table bounds its state with it (ADR-0041). It runs before
// every commit of a table, so the writer never records a stale one.
func markCommit(writer tableWriter, node dataflow.Table) {
	marked, ok := writer.(watermarkWriter)
	if !ok {
		return
	}
	var mark *table.Watermark
	if keeper, ok := node.(dataflow.WatermarkKeeper); ok {
		if column, micros, known := keeper.Watermark(); known {
			mark = &table.Watermark{Column: column, Micros: micros}
		}
	}
	marked.SetWatermark(mark)
}

// statsWriter is implemented by table writers that report their last
// commit in full: the data and log bytes apart, the data files added and
// removed, and the table's live rows after it.
type statsWriter interface {
	LastCommit() table.CommitStats
}

// ownedWriter is implemented by table writers that report who wrote the
// table last. The engine uses it to refuse to write a table that belongs to
// another pipeline; see ForeignTableError. A writer that does not implement
// it is not checked.
type ownedWriter interface {
	LastWriter(ctx context.Context) (table.WriterID, bool, error)
}

// epochSink is implemented by extra sinks (stream.ExportTo) that report
// the last epoch they committed. A sink that does not is not checked.
type epochSink interface {
	LastEpoch(ctx context.Context) (epoch uint64, committed bool, err error)
}

// tableStore opens table writers and drops tables. The default uses package
// table; tests can replace it.
type tableStore struct {
	open func(ctx context.Context, location, pipeline, table string) (tableWriter, error)
	drop func(ctx context.Context, location string) error
	// schema reads the schema of a dynamic table, nil if it has none yet.
	schema func(ctx context.Context, location string) (*row.Schema, error)
	// snapshot reads a dynamic table's current contents, consolidated.
	snapshot func(ctx context.Context, location string) (*row.Schema, zset.Batch[row.Row], error)
	// snapshotAt reads a dynamic table's contents as a writer left them at
	// the end of an epoch, which is what the table held before a later
	// epoch that a crash left half committed.
	snapshotAt func(ctx context.Context, location, pipeline, name string, epoch uint64) (*row.Schema, zset.Batch[row.Row], error)
}

// tableLocationer is implemented by sources that read a stored table, such
// as the change feed of package table. The engine uses it to find
// dependencies between pipelines.
type tableLocationer interface {
	TableLocation() string
}

// sourceTableLocation returns the table location that src reads, if src
// reads a stored table.
func sourceTableLocation(origin any) (string, bool) {
	if t, ok := origin.(tableLocationer); ok {
		if loc := t.TableLocation(); loc != "" {
			return loc, true
		}
	}
	return "", false
}

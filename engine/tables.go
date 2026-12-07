package engine

import (
	"context"
	"iter"

	"github.com/uhstray-io/stream/internal/dataflow"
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
}

// tableStore opens table writers and drops tables. The default uses package
// table; tests can replace it.
type tableStore struct {
	open func(ctx context.Context, location, pipeline, table string) (tableWriter, error)
	drop func(ctx context.Context, location string) error
}

// tableLocationer is implemented by sources that read a stored table, such
// as the change feed of package table. The engine uses it to find
// dependencies between pipelines.
type tableLocationer interface {
	TableLocation() string
}

// sourceTableLocation returns the table location that src reads, if src
// reads a stored table.
func sourceTableLocation(src dataflow.Source) (string, bool) {
	if t, ok := src.Origin().(tableLocationer); ok {
		if loc := t.TableLocation(); loc != "" {
			return loc, true
		}
	}
	return "", false
}

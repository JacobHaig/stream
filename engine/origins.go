package engine

import (
	"context"
	"fmt"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/source/files"
)

// Where a held row came from.
//
// The quarantine table says of each row which source, which file and which
// byte of it the row was read from. Only a file source can say so, and it
// is asked only when a table that holds rows back is fed by it. The graph
// then carries the answer to that table beside the rows (see
// dataflow.TrackOrigins), and the table's held rows take it from there.
//
// The answer is a fact about the input. It is the same whatever epoch,
// piece or attempt read the row, so a recompute finds the stored rows equal
// to its own. A row with no single record behind it has no answer, and its
// columns are NULL.

// originReader asks a source for the origins of what it reads, if the graph
// has a use for them. It is for one read at a time.
type originReader struct {
	wanted bool
	given  []files.Origin
}

func originsOf(source dataflow.Source) *originReader {
	tracked, ok := source.(interface{ TracksOrigins() bool })
	return &originReader{wanted: ok && tracked.TracksOrigins()}
}

// planning returns the context of a Latest, which may read the rows ahead.
func (reader *originReader) planning(ctx context.Context) context.Context {
	if !reader.wanted {
		return ctx
	}
	return files.WithOrigins(ctx, nil)
}

// reading returns the context of a read. attach takes what it gives.
func (reader *originReader) reading(ctx context.Context) context.Context {
	if !reader.wanted {
		return ctx
	}
	return files.WithOrigins(ctx, func(given []files.Origin) { reader.given = append(reader.given, given...) })
}

// attach puts the origins of the latest read, or of the latest piece of it,
// beside its rows. If there is not one for each row, the source is of
// another kind, or wraps a file source and changes its rows. Which row is
// which record is then not known, and none is claimed.
func (reader *originReader) attach(read any) any {
	given := reader.given
	reader.given = nil
	batch, ok := read.(dataflow.RowBatch)
	if !ok || len(given) == 0 || len(given) != len(batch.Rows) {
		return read
	}
	batch.Origins = make([]dataflow.Origin, len(given))
	var file *dataflow.SourceFile
	for index, origin := range given {
		if file == nil || file.Key != origin.File || file.Source != origin.Source {
			file = &dataflow.SourceFile{Source: origin.Source, Key: origin.File}
		}
		batch.Origins[index] = dataflow.Origin{File: file, Offset: origin.Offset}
	}
	return batch
}

// checkQuarantine fails if a table's quarantine table cannot take the rows
// this version holds back: a column of the table has the name of one that
// the quarantine table adds, or an older version wrote it without them.
func (run *runner) checkQuarantine(ctx context.Context, gated dataflow.Table) error {
	if _, err := quarantineSchema(inputSchemaOf(gated)); err != nil {
		return permanent(fmt.Errorf("table %s: %w", gated.Name(), err))
	}
	stored, err := run.e.cfg.tables.schema(ctx, QuarantineLocation(gated.Location()))
	if err != nil {
		return fmt.Errorf("read the schema of quarantine table %s: %w", QuarantineName(gated.Name()), err)
	}
	if stored == nil || isQuarantineLayout(stored) {
		return nil
	}
	return permanent(fmt.Errorf("quarantine table %s was written by an older version of stream, which did not record where a row came from: "+
		"run a full refresh of pipeline %s to rebuild it", QuarantineName(gated.Name()), run.def.name))
}

// checkQuarantines is checkQuarantine for every table that can hold rows
// back, so that a pipeline that could not go on does not start.
func (run *runner) checkQuarantines(ctx context.Context) error {
	for _, table := range run.g.Tables() {
		rowTable, dynamic := table.(*dataflow.RowTable)
		if !dynamic || table.Location() == "" || !rowTable.Holds() {
			continue
		}
		if err := run.checkQuarantine(ctx, table); err != nil {
			return err
		}
	}
	return nil
}

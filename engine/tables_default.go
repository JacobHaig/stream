package engine

import (
	"context"

	"github.com/uhstray-io/stream/table"
)

// defaultTables writes tables in the format of package table.
var defaultTables = tableStore{
	open: func(ctx context.Context, location, pipeline, name string) (tableWriter, error) {
		w, err := table.OpenWriter(ctx, location, table.WriterID{Pipeline: pipeline, Table: name})
		if err != nil {
			return nil, err
		}
		return w, nil
	},
	drop:     table.Drop,
	snapshot: table.RowSnapshot,
	chunks:   table.RowChunks,
}

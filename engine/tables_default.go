package engine

import (
	"context"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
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
	drop: table.Drop,
	schema: func(ctx context.Context, location string) (*row.Schema, error) {
		return table.Rows("", location).Schema(ctx)
	},
	snapshot: table.RowSnapshot,
	snapshotAt: func(ctx context.Context, location, pipeline, name string, epoch uint64) (*row.Schema, zset.Batch[row.Row], error) {
		return table.RowSnapshotAtEpoch(ctx, location, table.WriterID{Pipeline: pipeline, Table: name}, epoch)
	},
}

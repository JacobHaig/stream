package table

import (
	"context"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// EachBefore calls visit with the changes whose sum is what a dynamic table
// held before this writer's epoch. It is the same whether the epoch is yet
// to be committed or was committed before a crash, so an epoch that is tried
// again sees what it saw the first time.
//
// No epoch comes before epoch 0. Once the writer has committed any, the
// table held nothing before that one.
//
// The changes come as the live files hold them, a block at a time. Equal
// rows can come apart and a weight can be negative: the caller adds up the
// rows it looks for, and nothing else is kept in memory. Every live file is
// read. The rows are read against schema, as a table with that schema would
// give them. A batch may not be kept after visit returns.
func (writer *Writer) EachBefore(ctx context.Context, epoch uint64, schema *row.Schema, visit func(changes zset.Batch[row.Row]) error) error {
	last, found, err := writer.LastEpoch(ctx)
	if err != nil {
		return err
	}
	before, err := writer.s.stateBefore(ctx, writer.id, epoch, found && last >= epoch)
	if err != nil {
		return err
	}
	if before.schema == nil && len(before.live) > 0 {
		return writer.s.errorf("the table is typed (it has no schema), so its rows cannot be read against one")
	}
	for _, file := range before.live {
		if err := writer.s.eachFileBatch(ctx, file, schema, visit); err != nil {
			return err
		}
	}
	return nil
}

// stateBefore returns the table as it was before an epoch of a writer.
// committed says that the writer has committed that epoch or a later one.
func (store *store) stateBefore(ctx context.Context, writerID WriterID, epoch uint64, committed bool) (state, error) {
	switch {
	case !committed:
		latest, err := store.latest(ctx)
		if err != nil {
			return state{}, err
		}
		return store.stateAt(ctx, latest)
	case epoch == 0: // epoch-1 would be the last epoch there can be
		return store.stateAt(ctx, 0)
	}
	return store.stateAtEpoch(ctx, writerID, epoch-1)
}

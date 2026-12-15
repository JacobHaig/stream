package table

import (
	"context"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// ReadDataFile reads one data file as it was written, for tests that check
// what is in a file rather than what the table says.
func ReadDataFile(ctx context.Context, location string, file AddFile) (zset.Batch[row.Row], error) {
	tableStore, err := openStore(ctx, location)
	if err != nil {
		return nil, err
	}
	return readRowFile(ctx, tableStore, file, nil)
}

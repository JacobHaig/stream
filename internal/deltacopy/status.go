package deltacopy

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Status is what the latest commit of a copy says.
type Status struct {
	// Found is false when the copy has no commit yet.
	Found bool
	// DeltaVersion is the Delta version of the latest commit.
	DeltaVersion int64
	// Epoch and TableVersion are the epoch and the table version the copy
	// holds the table at.
	Epoch        uint64
	TableVersion int64
	// Time is when the latest commit was written.
	Time time.Time
	// Files and Rows count the live data files and the Parquet rows in
	// them; Bytes is the size of those files.
	Files int
	Rows  int64
	Bytes int64
	// Weights is how weights reach the copy.
	Weights Weights
}

// Latest reads the status of the copy at location. A location with no
// copy has a zero Status and no error.
func Latest(ctx context.Context, location string) (Status, error) {
	bucket, err := storage.OpenReadOnly(ctx, location)
	if errors.Is(err, storage.ErrNotExist) {
		return Status{}, nil
	}
	if err != nil {
		return Status{}, fmt.Errorf("%s: open %s: %w", SinkName, location, err)
	}
	current, err := readState(ctx, bucket)
	if errors.Is(err, storage.ErrNotExist) {
		return Status{}, nil
	}
	if err != nil {
		return Status{}, fmt.Errorf("%s: %s: %w", SinkName, location, err)
	}
	if !current.found {
		return Status{}, nil
	}
	status := Status{Found: true, DeltaVersion: current.version, Epoch: current.epoch, TableVersion: current.tableVersion,
		Time: current.timestamp, Files: len(current.files), Weights: current.weights}
	for _, file := range current.files {
		status.Rows += file.Rows
		status.Bytes += file.Size
	}
	return status, nil
}

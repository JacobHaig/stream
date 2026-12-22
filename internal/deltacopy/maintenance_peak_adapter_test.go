package deltacopy

import (
	"context"

	"github.com/uhstray-io/stream/storage"
)

// The steps BenchmarkDeltaMaintenancePeak measures. They are apart from
// it so that the same benchmark runs against an older build.

func benchCheckpoint(ctx context.Context, sink *Sink, bucket storage.Bucket, current copyState) (any, error) {
	snapshots, err := listSnapshots(ctx, bucket)
	if err != nil {
		return nil, err
	}
	cutoff := sink.config.now().Add(-sink.config.Maintenance.FileRetention).UnixMilli()
	if _, err := buildSnapshot(ctx, bucket, snapshots, current.version, cutoff); err != nil {
		return nil, err
	}
	_, err = sink.writeCheckpoint(ctx, bucket, current.version, cutoff)
	return nil, err
}

func benchCleanup(ctx context.Context, sink *Sink, bucket storage.Bucket, current copyState, _ any) error {
	return deleteDataFiles(ctx, bucket, current.version, sink.config.now().Add(-sink.config.Maintenance.FileRetention).UnixMilli())
}

package table

import (
	"context"
)

// WatermarkOf returns the table's watermark as commits, oldest first, leave
// it: the watermark of the newest commit a writer made (maintenance
// commits have no writer and say nothing about it), with that commit. It
// is false when that commit records none: the table declares no
// watermark, or has none yet, or its writer stopped declaring one.
func WatermarkOf(commits []Commit) (Watermark, Commit, bool) {
	for index := len(commits) - 1; index >= 0; index-- {
		commit := commits[index]
		if commit.Writer == nil {
			continue
		}
		if commit.Watermark == nil {
			return Watermark{}, commit, false
		}
		return *commit.Watermark, commit, true
	}
	return Watermark{}, Commit{}, false
}

// LatestWatermark returns the watermark of the table at location as its
// latest version leaves it (see WatermarkOf), reading the log back from
// the latest version to the newest commit a writer made. A table without
// commits has none.
func LatestWatermark(ctx context.Context, location string) (Watermark, Commit, bool, error) {
	store, err := openStore(ctx, location)
	if err != nil {
		return Watermark{}, Commit{}, false, err
	}
	latest, err := store.latest(ctx)
	if err != nil {
		return Watermark{}, Commit{}, false, err
	}
	for version := latest; version >= 1; version-- {
		commit, err := store.mustReadCommit(ctx, version)
		if err != nil {
			return Watermark{}, Commit{}, false, err
		}
		if commit.Writer == nil {
			continue
		}
		mark, _, found := WatermarkOf([]Commit{commit})
		return mark, commit, found, nil
	}
	return Watermark{}, Commit{}, false, nil
}

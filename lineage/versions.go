package lineage

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/table"
)

// VersionOptions narrows what Versions returns.
type VersionOptions struct {
	// Version, when it is not zero, keeps only that version.
	Version int64
}

// Versions returns the runtime lineage of a table's committed versions,
// oldest first: for each version, the epochs that produced it and exactly
// what each of them read.
//
// It takes a table location and nothing else. The records are beside the
// table, so this answers with no service running, no pipeline definition
// and no checkpoints — which is what makes runtime lineage an artifact
// rather than an API. It reads only, so it is safe while the pipeline
// runs, and then gives the versions committed so far.
//
// A version is produced by the epoch that wrote it and by every epoch
// since the version before it: those epochs' rows were in the operator
// state when the commit happened. A table with no commits gives no
// versions and no error.
//
// An epoch that never committed and was replaced by a later one is not
// among them: its record has no reads.
//
// A version whose epochs have been expired keeps its number and loses its
// reads. A version of a table that reads no source directly has no reads
// of its own: what it rests on is the versions of the tables it reads,
// which a Graph follows.
func Versions(ctx context.Context, location string, opts VersionOptions) ([]Version, error) {
	commits, err := table.Log(ctx, location)
	if err != nil {
		return nil, fmt.Errorf("lineage: read the log of %s: %w", location, err)
	}
	if len(commits) == 0 {
		return nil, nil
	}
	recorded, err := table.LineageEpochs(ctx, location)
	if err != nil {
		return nil, fmt.Errorf("lineage: %w", err)
	}
	slices.Sort(recorded)
	var out []Version
	previous := uint64(0)
	for _, commit := range commits {
		version := Version{Version: commit.Version}
		if commit.Writer != nil {
			version.Schema, version.Table = commit.Writer.Pipeline, commit.Writer.Table
		}
		if commit.Epoch == 0 {
			// A commit with no epoch read nothing: a compaction, a
			// checkpoint, or another maintenance action rewriting files.
			if opts.Version == 0 || opts.Version == commit.Version {
				out = append(out, version)
			}
			continue
		}
		if opts.Version != 0 && opts.Version != commit.Version {
			// Not the version asked for: its records need not be read.
			previous = commit.Epoch
			continue
		}
		for _, epoch := range recorded {
			if epoch <= previous || epoch > commit.Epoch {
				continue
			}
			read, found, err := readEpoch(ctx, location, epoch)
			if err != nil {
				return nil, err
			}
			if !found {
				continue // expired between the listing and the read
			}
			if read.Empty() {
				continue // replaced before it committed
			}
			if version.DefinitionFingerprint == "" || epoch == commit.Epoch {
				version.DefinitionFingerprint = read.DefinitionFingerprint
			}
			if version.Schema == "" {
				version.Schema, version.Table = read.Pipeline, read.Table
			}
			if readsFromTheStart(read) {
				// A recompute by difference, or the replay a full
				// refresh starts with, reads every source from its
				// beginning: it already covers what the epochs before
				// it read, so counting them too would name a file
				// twice.
				version.Epochs = nil
			}
			version.Epochs = append(version.Epochs,
				Epoch{Epoch: read.Epoch, Time: read.Time, Cause: read.Cause, Reads: read.Reads})
		}
		previous = commit.Epoch
		out = append(out, version)
	}
	return out, nil
}

// readsFromTheStart reports whether an epoch read every one of its
// sources from the beginning, which is what a recompute and the first
// epoch after a full refresh do.
func readsFromTheStart(read EpochRead) bool {
	for _, source := range read.Reads {
		if !source.FromStart {
			return false
		}
	}
	return len(read.Reads) > 0
}

// readEpoch reads one epoch's record from beside the table.
func readEpoch(ctx context.Context, location string, epoch uint64) (EpochRead, bool, error) {
	data, found, err := table.ReadLineage(ctx, location, epoch)
	if err != nil {
		return EpochRead{}, false, fmt.Errorf("lineage: %w", err)
	}
	if !found {
		return EpochRead{}, false, nil
	}
	var record EpochRead
	if err := json.Unmarshal(data, &record); err != nil {
		return EpochRead{}, false, fmt.Errorf("lineage: the record of epoch %d beside %s is not readable: %w",
			epoch, location, err)
	}
	return record, true, nil
}

package table

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Maintenance keeps a table small and quick to read without changing what
// it holds. Four operations do the work, and every one of them is safe to
// run beside writers and readers of the same table:
//
//   - Optimize rewrites small live files into fewer larger ones, and drops
//     the rows that cancelled out.
//   - Checkpoint records the live file set in the log, so that opening the
//     table reads a bounded number of log entries.
//   - CleanLog deletes log entries that no retained version needs.
//   - Vacuum deletes data files that no retained version needs.
//
// None of them changes the contents of the table, and none of them touches
// anything a version inside the retention window still reads. They claim a
// version with PutIfAbsent, as a writer does, so a writer never waits for
// them; a maintenance commit that loses the race is retried against the
// new latest version.

// The operations a commit can record in its Operation field. A commit
// written before the log recorded the operation has an empty one.
const (
	// OperationWrite is a writer's commit of one epoch's delta.
	OperationWrite = "write"
	// OperationCompact is a Compact commit: the whole table rewritten as
	// one consolidated file, marked as a checkpoint.
	OperationCompact = "compact"
	// OperationOptimize is an Optimize commit: some live files rewritten as
	// fewer larger ones, with no change to the contents.
	OperationOptimize = "optimize"
	// OperationCheckpoint is a Checkpoint commit: the live file set written
	// into the log, with no change to the files themselves.
	OperationCheckpoint = "checkpoint"
)

// maintenanceCommit returns the skeleton of a maintenance commit for the
// version after current: no writer, no epoch, no data change, and the table
// id, schema version and live row count of current carried over. The caller
// fills in Adds, Removes and whatever else its operation records.
func (store *store) maintenanceCommit(ctx context.Context, current state, operation string) (Commit, error) {
	rows := current.rows
	if !current.rowsKnown {
		// The latest commit predates row counts: count the live rows once.
		var err error
		if rows, err = store.liveRows(ctx, current.version); err != nil {
			return Commit{}, err
		}
	}
	return Commit{
		Version:       current.version + 1,
		TableID:       current.tableID,
		Timestamp:     time.Now().UTC(),
		Txn:           strings.ToLower(rand.Text()),
		DataChange:    false,
		Rows:          &rows,
		Operation:     operation,
		SchemaVersion: current.schemaVersion,
	}, nil
}

// claimMaintenance writes the log entry of commit. was is the table's
// protocol at the version before it, which the commit carries forward. It
// reports again=true when another writer took the version first, so that
// the caller starts over from the new latest version.
//
// Maintenance never stores a data file in a newer format: Optimize
// rewrites its groups as JSON Lines (see mergeFiles) and Checkpoint
// writes no file at all, so none of it raises the table's protocol on its
// own.
func (store *store) claimMaintenance(ctx context.Context, commit Commit, was protocolVersions) (again bool, err error) {
	_, _, err = store.claim(ctx, commit, was, jsonLinesFormat)
	if err == nil {
		store.writeHint(ctx, commit.Version)
		return false, nil
	}
	// Did the write land despite the error (a lost response)?
	if landed, readErr := store.readCommit(ctx, commit.Version); readErr == nil && landed.Txn == commit.Txn {
		store.writeHint(ctx, commit.Version)
		return false, nil
	}
	if errors.Is(err, storage.ErrExists) {
		return true, nil
	}
	return false, store.errorf("%s: %w", commit.Operation, err)
}

// retryMaintenance calls attempt with the state at the latest version until
// attempt is done, fails, or has lost the race maxCommitAttempts times.
// attempt returns again=true when another writer took the version it tried
// to claim.
func (store *store) retryMaintenance(ctx context.Context, what string, attempt func(context.Context, state) (again bool, err error)) error {
	for tries := 1; ; tries++ {
		latest, err := store.latest(ctx)
		if err != nil {
			return err
		}
		current, err := store.stateAt(ctx, latest)
		if err != nil {
			return err
		}
		again, err := attempt(ctx, current)
		if err != nil || !again {
			return err
		}
		if tries >= maxCommitAttempts {
			return store.errorf("%s: lost the race for a version %d times", what, tries)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// dataPath returns the key of a new data file of version, with a random
// part so that two files written for one commit never share a name.
func dataPath(version int64) string {
	return fmt.Sprintf("%s%020d-%s.jsonl", dataPrefix, version, strings.ToLower(rand.Text()))
}

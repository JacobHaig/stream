package table

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/uhstray-io/stream/storage"
)

// A table keeps, beside its log and its data, one small record per epoch
// saying what that epoch read. The table owns the bytes and not their
// meaning: package lineage writes them and reads them back, and this file
// only stores them where they belong, which is with the table, and expires
// them when the versions they describe are gone.
//
// They live with the table and not with the pipeline's checkpoints because
// checkpoints are pruned after a few epochs while a table keeps its
// versions for the retention period (seven days by default). Lineage that
// outlived its checkpoints but not its data is exactly the lineage an
// audit asks for.
//
// The key is the epoch, not the version, because the epoch is fixed before
// the epoch runs and a version number is not: a crash between the table's
// log entry and the pipeline's commit record must not lose the record of
// what was read. A reader joins the two with the log, whose commits carry
// the epoch that wrote each version.

// lineagePrefix is where a table's lineage records live. Drop deletes it
// with the rest of the table: the lineage of a table that is gone cannot
// be checked against anything.
const lineagePrefix = "_lineage/"

// lineageKey is the key of one epoch's record. The epoch is zero-padded so
// that a listing is in epoch order.
func lineageKey(epoch uint64) string {
	return fmt.Sprintf("%s%020d.json", lineagePrefix, epoch)
}

// epochOfLineageKey reads the epoch back out of a key.
func epochOfLineageKey(key string) (uint64, bool) {
	name, found := strings.CutPrefix(key, lineagePrefix)
	if !found {
		return 0, false
	}
	digits, found := strings.CutSuffix(name, ".json")
	if !found {
		return 0, false
	}
	epoch, err := strconv.ParseUint(digits, 10, 64)
	return epoch, err == nil
}

// WriteLineage stores one epoch's lineage record beside the table.
//
// It is called from the epoch that is about to commit, before the table's
// own log entry, so ctx must be the epoch's sync group: the record is then
// durable with the epoch and lands before the log entry that names the
// version it describes. Writing the same epoch again writes the same
// bytes, so a replay after a crash is a no-op.
func WriteLineage(ctx context.Context, location string, epoch uint64, record []byte) error {
	store, err := openStore(ctx, location)
	if err != nil {
		return err
	}
	if err := store.b.Put(ctx, lineageKey(epoch), bytes.NewReader(record)); err != nil {
		return store.errorf("write the lineage of epoch %d: %w", epoch, err)
	}
	return nil
}

// ReadLineage returns one epoch's lineage record, and false when there is
// none: the epoch read nothing, or its record has been expired.
func ReadLineage(ctx context.Context, location string, epoch uint64) ([]byte, bool, error) {
	store, err := openStore(ctx, location)
	if err != nil {
		return nil, false, err
	}
	reader, err := store.b.Open(ctx, lineageKey(epoch))
	if errors.Is(err, storage.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, store.errorf("read the lineage of epoch %d: %w", epoch, err)
	}
	defer reader.Close()
	record, err := io.ReadAll(reader)
	if err != nil {
		return nil, false, store.errorf("read the lineage of epoch %d: %w", epoch, err)
	}
	return record, true, nil
}

// LineageEpochs returns the epochs the table has a lineage record for, in
// order.
func LineageEpochs(ctx context.Context, location string) ([]uint64, error) {
	store, err := openStore(ctx, location)
	if err != nil {
		return nil, err
	}
	var epochs []uint64
	for info, err := range store.b.List(ctx, lineagePrefix) {
		if err != nil {
			return nil, store.errorf("list the lineage records: %w", err)
		}
		if epoch, ok := epochOfLineageKey(info.Key); ok {
			epochs = append(epochs, epoch)
		}
	}
	return epochs, nil
}

// ExpireLineage deletes the lineage records of epochs below keepFrom and
// returns how many it deleted.
//
// Maintain calls it after the log cleanup, with the epoch of the oldest
// commit still in the log: a version whose commit is gone cannot be given
// its epochs anyway, so its lineage has nothing left to describe. That is
// what aligns lineage retention with the retention of the table, which is
// seven days by default.
func ExpireLineage(ctx context.Context, location string, keepFrom uint64) (int, error) {
	store, err := openStore(ctx, location)
	if err != nil {
		return 0, err
	}
	return store.expireLineage(ctx, keepFrom)
}

// expireLineage is ExpireLineage on an open store.
func (store *store) expireLineage(ctx context.Context, keepFrom uint64) (int, error) {
	var stale []string
	for info, err := range store.b.List(ctx, lineagePrefix) {
		if err != nil {
			return 0, store.errorf("list the lineage records: %w", err)
		}
		if epoch, ok := epochOfLineageKey(info.Key); ok && epoch < keepFrom {
			stale = append(stale, info.Key)
		}
	}
	for _, key := range stale {
		if err := store.b.Delete(ctx, key); err != nil {
			return 0, store.errorf("delete %s: %w", key, err)
		}
	}
	return len(stale), nil
}

// oldestLoggedEpoch returns the epoch of the oldest commit still in the
// log, which is the floor Maintain expires lineage to. It is 0 when no
// commit in the log names an epoch, and then nothing is expired.
func oldestLoggedEpoch(ctx context.Context, location string) (uint64, error) {
	commits, err := Log(ctx, location)
	if err != nil {
		return 0, err
	}
	for _, commit := range commits {
		if commit.Epoch != 0 {
			return commit.Epoch, nil
		}
	}
	return 0, nil
}

// expireLineageBelow deletes the lineage records of every epoch below the
// one that wrote keepFrom, the oldest version the log still has.
//
// CleanLog calls it with the version it cleaned back to, so lineage never
// outlives the log entry it would be attributed to and never expires
// before it. It runs off the commit path, in the maintenance goroutine,
// and a table that keeps no lineage simply has nothing to delete.
func (store *store) expireLineageBelow(ctx context.Context, keepFrom int64) (int, error) {
	// The oldest version left is often a checkpoint, which names no
	// epoch: walk up until a version does. Everything below it was
	// written by an epoch the log no longer has.
	latest, err := store.latest(ctx)
	if err != nil {
		return 0, err
	}
	for version := keepFrom; version <= latest; version++ {
		commit, err := store.readCommit(ctx, version)
		if err != nil {
			return 0, store.errorf("clean log: read version %d: %w", version, err)
		}
		if commit.Epoch != 0 {
			return store.expireLineage(ctx, commit.Epoch)
		}
	}
	// No version left names an epoch, so nothing is attributable.
	return store.expireLineage(ctx, ^uint64(0))
}

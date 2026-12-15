package table

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"
	"sync"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// Staging an epoch that is too large to hold.
//
// An epoch normally gives a table one delta, which Commit writes as one
// data file and names in one log entry. An epoch that reads a file larger
// than the node gives its delta a piece at a time instead, and the pieces
// together may be far more than memory can hold.
//
// Such an epoch stages: every piece is written as a data file of its own
// as it arrives, and none of them is named in the log until the epoch
// ends. Readers follow the log, so a staged file does not exist for them,
// and a run that fails partway leaves files no reader will ever see. The
// table moves from the epoch before to the epoch after in one log entry,
// however many files that entry names, which is what makes a file of any
// size land whole or not at all (ADR-0022).

// Staged is the data files an epoch has written but not yet named in the
// log. Call Add for each piece of the epoch's delta, then Commit once to
// name them all, or Discard to throw them away.
//
// A Staged is not safe for concurrent use; one epoch writes one table's
// pieces one after another.
type Staged struct {
	writer *Writer
	epoch  uint64
	txn    string
	format int
	schema *row.Schema

	mu     sync.Mutex
	adds   []AddFile
	totals counts
	done   bool
}

// Stage begins staging an epoch's delta for this table. ok is false when
// the writer has already committed this epoch or a later one, in which
// case there is nothing to stage and nothing to commit.
//
// The caller must finish with Commit or Discard. Staged files that are
// neither are invisible to readers, because nothing names them, but they
// take up space until the table is vacuumed.
func (w *Writer) Stage(ctx context.Context, epoch uint64) (staged *Staged, ok bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.refresh(ctx, ""); err != nil {
		return nil, false, err
	}
	if w.has && w.last.Epoch >= epoch {
		return nil, false, nil
	}
	return &Staged{writer: w, epoch: epoch, txn: strings.ToLower(rand.Text())}, true, nil
}

// AddRows writes one piece of the epoch's delta as a data file of its own
// and keeps it staged. An empty piece writes nothing.
//
// Every piece of one epoch must carry the same schema: the log entry that
// names the files records one schema for all of them, and rows are stored
// by position against it. An epoch reads its source against the schema of
// the whole range it covers, so its pieces agree by construction.
func (staged *Staged) AddRows(ctx context.Context, schema *row.Schema, changes zset.Batch[row.Row]) error {
	if schema == nil {
		schema = row.MustSchema()
	}
	return staged.add(ctx, schema, rowFileVersion, func(ctx context.Context, path string) (AddFile, counts, error) {
		return staged.writer.s.writeRowsFile(ctx, path, schema, changes)
	})
}

func (staged *Staged) add(ctx context.Context, schema *row.Schema, fileFormat int,
	write func(ctx context.Context, path string) (AddFile, counts, error)) error {
	staged.mu.Lock()
	defer staged.mu.Unlock()
	if staged.done {
		return staged.writer.s.errorf("staged epoch %d: adding to it after it was committed or discarded", staged.epoch)
	}
	if len(staged.adds) == 0 {
		staged.schema, staged.format = schema, fileFormat
	} else if !sameStagedSchema(staged.schema, schema) {
		return staged.writer.s.errorf(
			"staged epoch %d: a later piece has schema %v, but the pieces before it have %v; one commit records one schema for every file it names",
			staged.epoch, schema, staged.schema)
	}
	// A staged file is named by no log entry until the commit at the end,
	// so it needs no ordering of its own: the entry that names it is an
	// ordered write and comes after every one of them (see
	// storage.SyncGroup).
	path := fmt.Sprintf("%s%020d-%s-%04d.jsonl", dataPrefix, staged.writer.known+1, staged.txn, len(staged.adds))
	file, written, err := write(storage.Defer(ctx), path)
	if err != nil {
		return err
	}
	if file.Rows == 0 {
		return nil
	}
	staged.adds = append(staged.adds, file)
	staged.totals.added += written.added
	staged.totals.removed += written.removed
	return nil
}

// Files is how many data files are staged, and Rows how many rows they
// hold. They are what the commit at the end will name.
func (staged *Staged) Files() int {
	staged.mu.Lock()
	defer staged.mu.Unlock()
	return len(staged.adds)
}

// Bytes is how much the staged files take up.
func (staged *Staged) Bytes() int64 {
	staged.mu.Lock()
	defer staged.mu.Unlock()
	var total int64
	for _, file := range staged.adds {
		total += file.Bytes
	}
	return total
}

// Commit names every staged file in one new version of the table. After
// it, the epoch is committed whole: a reader sees all of the files or, if
// this never runs, none of them.
func (staged *Staged) Commit(ctx context.Context) (version int64, committed bool, err error) {
	staged.mu.Lock()
	if staged.done {
		staged.mu.Unlock()
		return 0, false, staged.writer.s.errorf("staged epoch %d: committed twice", staged.epoch)
	}
	staged.done = true
	adds, totals, schema, fileFormat := staged.adds, staged.totals, staged.schema, staged.format
	staged.mu.Unlock()

	if schema == nil {
		// The epoch gave this table nothing. The commit still records the
		// epoch, so that a restart does not read its input again.
		schema, fileFormat = row.MustSchema(), rowFileVersion
	}
	writer := staged.writer
	writer.mu.Lock()
	defer writer.mu.Unlock()
	writer.lastBytes, writer.lastCommit = 0, CommitStats{}
	if _, err := writer.refresh(ctx, ""); err != nil {
		return 0, false, err
	}
	if writer.has && writer.last.Epoch >= staged.epoch {
		return writer.last.Version, false, nil
	}
	if _, _, err := writer.schemaFor(schema); err != nil {
		return 0, false, err
	}
	return writer.claimVersion(ctx, staged.epoch, schema, fileFormat, staged.txn, adds, totals)
}

// Discard throws the staged files away. Nothing names them, so a reader
// never saw them and the table is as it was before the epoch; this only
// saves the space they take.
//
// It reports no error for a file it cannot delete: the files are already
// invisible, and failing a run that has otherwise ended would turn tidying
// up into a failure of its own.
func (staged *Staged) Discard(ctx context.Context) {
	staged.mu.Lock()
	defer staged.mu.Unlock()
	if staged.done {
		return
	}
	staged.done = true
	for _, file := range staged.adds {
		_ = staged.writer.s.b.Delete(ctx, file.Path)
	}
	staged.adds, staged.totals = nil, counts{}
}

// sameStagedSchema reports whether two pieces of one epoch may be named by
// one commit: they must store their rows against the same columns.
func sameStagedSchema(first, next *row.Schema) bool {
	if first == next {
		return true
	}
	if first == nil || next == nil {
		return false
	}
	return first.Fingerprint() == next.Fingerprint() && first.NextID() == next.NextID()
}

package table

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"iter"
	"slices"
	"strings"
	"time"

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
// size land whole or not at all (ADR-0025).

// discardTimeout bounds the tidying up after a staged epoch. It runs after
// the epoch's outcome is settled, often because the epoch was cancelled,
// so it has a context of its own.
const discardTimeout = 30 * time.Second

// Staged is the data files an epoch has written but not yet named in the
// log. Call Add or AddRows for each piece of the epoch's delta, then Commit
// once to name them all. Discard throws them away, and does nothing after a
// Commit, so it can be deferred.
//
// A Staged does not hold the Writer between calls: LastEpoch and the rest
// answer while an epoch is staged. It is not itself safe for concurrent
// use; one epoch writes one table's pieces one after another.
type Staged struct {
	writer  *Writer
	epoch   uint64
	txn     string
	version int64 // the version the epoch expects to claim: a hint in file names
	marker  stagingMarker

	typed  bool // the pieces came through Add
	schema *row.Schema

	adds []AddFile
	// written is every file this epoch has put in the table's folder and
	// not deleted again, named by the commit or not.
	written []string
	totals  counts
	// mixed is set when one commit could name a row both added and
	// removed, or held once as an Int and once as a Float: the files are
	// then merged before they are named.
	mixed bool
	done  bool
}

// Stage begins staging an epoch's delta for this table. isNew is false when
// the writer has already committed this epoch or a later one. There is
// nothing to write then: Commit will name no file and say so. The Staged
// still works, for a caller that replays an epoch and has to look at all
// of it again (see Review).
//
// The staged files are safe from Vacuum while the epoch runs, whatever its
// retention (see stagingMarker).
func (writer *Writer) Stage(ctx context.Context, epoch uint64) (staged *Staged, found bool, err error) {
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if _, err := writer.refresh(ctx, ""); err != nil {
		return nil, false, err
	}
	txn := strings.ToLower(rand.Text())
	staged = &Staged{writer: writer, epoch: epoch, txn: txn, version: writer.known + 1,
		marker: stagingMarker{store: writer.s, owner: writer.id.stagingOwner(), txn: txn}}
	return staged, !writer.has || writer.last.Epoch < epoch, nil
}

// Add writes one piece of a typed table's delta as a data file of its own
// and keeps it staged. See Writer.Commit for what a change is.
func (staged *Staged) Add(ctx context.Context, changes iter.Seq2[any, int64]) error {
	rows, err := typedRows(changes)
	if err != nil {
		return staged.writer.s.errorf("encode row: %w", err)
	}
	if staged.schema != nil {
		return staged.writer.s.errorf("staged epoch %d: a typed piece after a dynamic one", staged.epoch)
	}
	staged.typed = true
	return staged.add(ctx, nil, rows)
}

// AddRows writes one piece of a dynamic table's delta as a data file of its
// own and keeps it staged. A piece with no rows writes nothing, but its
// schema still counts.
//
// The schema may grow from one piece to the next, as a table's may from one
// epoch to the next (see CommitRows); the commit records the last one. A
// schema the table could not take fails here, before the piece is written.
func (staged *Staged) AddRows(ctx context.Context, schema *row.Schema, changes zset.Batch[row.Row]) error {
	if staged.typed {
		return staged.writer.s.errorf("staged epoch %d: a dynamic piece after a typed one", staged.epoch)
	}
	if schema == nil {
		schema = row.MustSchema()
	}
	grown, err := staged.grow(schema)
	if err != nil {
		return err
	}
	if err := staged.add(ctx, grown, changes); err != nil {
		return err
	}
	staged.schema = grown
	return nil
}

// grow returns the schema of the pieces so far and of the next one, which
// is whichever of the two is the wider.
func (staged *Staged) grow(next *row.Schema) (*row.Schema, error) {
	before := staged.schema
	if before == nil || before == next {
		return next, nil
	}
	forward := row.Diff(before, next)
	switch {
	case len(forward) == 0:
		return before, nil
	case row.MaxImpact(forward) < row.ImpactBreaking:
		if row.MaxImpact(forward) >= row.ImpactWiden {
			staged.mixed = true // files written before this hold the narrower kind
		}
		return next, nil
	case row.MaxImpact(row.Diff(next, before)) < row.ImpactBreaking:
		return before, nil
	}
	return nil, staged.writer.s.errorf("staged epoch %d: a piece has schema %v, which does not follow from %v, the schema of the pieces before it",
		staged.epoch, next, before)
}

// add checks a piece against the table and writes it.
func (staged *Staged) add(ctx context.Context, schema *row.Schema, changes zset.Batch[row.Row]) error {
	if staged.done {
		return staged.writer.s.errorf("staged epoch %d: adding to it after it was committed or discarded", staged.epoch)
	}
	staged.writer.mu.Lock()
	_, _, err := staged.writer.schemaFor(schema)
	staged.writer.mu.Unlock()
	if err != nil {
		return err
	}
	file, written, err := staged.write(ctx, schema, changes)
	if err != nil || file.Rows == 0 {
		return err
	}
	staged.adds = append(staged.adds, file)
	staged.totals.sum(written)
	staged.mixed = staged.mixed || written.removed > 0
	return nil
}

// write stores changes as a data file of its own, under a name no other
// file has. Nothing is named in the log, so the write needs no ordering of
// its own: the entry that will name it is an ordered write, which comes
// after it (see storage.SyncGroup).
func (staged *Staged) write(ctx context.Context, schema *row.Schema, changes zset.Batch[row.Row]) (AddFile, counts, error) {
	if !slices.ContainsFunc(changes, func(change zset.Change[row.Row]) bool { return change.Weight != 0 }) {
		return AddFile{}, counts{}, nil
	}
	ctx = storage.Defer(ctx)
	if err := staged.marker.touch(ctx); err != nil {
		return AddFile{}, counts{}, err
	}
	path := dataPath(staged.version, staged.txn+"-"+strings.ToLower(rand.Text()))
	// Recorded before the write: one that fails may still have landed.
	staged.written = append(staged.written, path)
	return staged.writer.s.writeRowsFile(ctx, path, schema, changes)
}

// Files is how many data files are staged.
func (staged *Staged) Files() int { return len(staged.adds) }

// Schema is the schema of the rows staged so far, nil for a typed table.
func (staged *Staged) Schema() *row.Schema { return staged.schema }

// Review calls visit with the changes of each staged file, in the order
// they were staged, and keeps of each what visit returns. Returning the
// batch as it was given leaves the file alone; returning fewer changes
// writes the file again without the others. It is how a rule that judges
// the whole epoch reads an epoch that memory cannot hold, one file at a
// time.
func (staged *Staged) Review(ctx context.Context, visit func(changes zset.Batch[row.Row]) (zset.Batch[row.Row], error)) error {
	if staged.done {
		return staged.writer.s.errorf("staged epoch %d: reading it after it was committed or discarded", staged.epoch)
	}
	files := staged.adds
	kept := make([]AddFile, 0, len(files))
	var totals counts
	for _, file := range files {
		changes, err := readRowFiles(ctx, staged.writer.s, staged.schema, []AddFile{file}, nil)
		if err != nil {
			return err
		}
		left, err := visit(changes)
		if err != nil {
			return err
		}
		if len(left) == len(changes) {
			kept = append(kept, file)
			totals.sum(countsOf(changes))
			continue
		}
		rewritten, written, err := staged.write(ctx, staged.schema, left)
		if err != nil {
			return err
		}
		if rewritten.Rows > 0 {
			kept = append(kept, rewritten)
			totals.sum(written)
		}
		staged.drop(ctx, file.Path)
	}
	staged.adds, staged.totals = kept, totals
	return nil
}

// Settle adds up the delta: after it, the staged files hold each row once,
// with its net weight, if any piece took a row out, and are as they were
// staged if none did. Commit settles by itself. A caller that judges the
// epoch first settles before it looks, so that it does not judge a row
// that a later piece took out again.
func (staged *Staged) Settle(ctx context.Context) error {
	if staged.done {
		return staged.writer.s.errorf("staged epoch %d: settling it after it was committed or discarded", staged.epoch)
	}
	if !staged.mixed {
		return nil
	}
	return staged.merge(ctx)
}

// Counts returns how many changes are staged, and the sums of their
// positive and of their negative weights (removed is positive).
func (staged *Staged) Counts() (changes int, added, removed int64) {
	return int(staged.totals.changes), staged.totals.added, staged.totals.removed
}

// Commit names every staged file in one new version of the table. After
// it, the epoch is committed whole: a reader sees all of the files or, if
// this never runs, none of them.
//
// What it names is the epoch's delta with nothing left to cancel. Pieces
// that only add rows are named as they were staged. Once any piece took a
// row out, a row can be added in one file and removed in another, so the
// files are first merged (see merge).
//
// A Staged whose Commit failed cannot be used again: stage the epoch anew.
func (staged *Staged) Commit(ctx context.Context) (version int64, committed bool, err error) {
	if staged.done {
		return 0, false, staged.writer.s.errorf("staged epoch %d: committed twice", staged.epoch)
	}
	if err := staged.Settle(ctx); err != nil {
		return 0, false, err
	}
	if err := staged.marker.check(ctx); err != nil {
		return 0, false, err
	}
	schema := staged.schema
	if schema == nil && !staged.typed {
		schema = row.MustSchema()
	}
	writer := staged.writer
	writer.mu.Lock()
	defer writer.mu.Unlock()
	writer.lastBytes, writer.lastCommit = 0, CommitStats{}
	if _, err := writer.refresh(ctx, ""); err != nil {
		return 0, false, err
	}
	if writer.has && writer.last.Epoch >= staged.epoch {
		return writer.last.Version, false, nil // Discard deletes the files
	}
	if _, _, err := writer.schemaFor(schema); err != nil {
		return 0, false, err
	}
	// From here the log may name the files even when the claim reports an
	// error (a lost response), so nothing may delete them any more. If it
	// does not name them, Vacuum collects them once the marker lapses.
	staged.done = true
	version, committed, err = writer.claimVersion(ctx, staged.epoch, schema, staged.txn, staged.adds, staged.totals)
	if err != nil {
		return version, committed, err
	}
	if committed {
		named := make(map[string]bool, len(staged.adds))
		for _, file := range staged.adds {
			named[file.Path] = true
		}
		staged.written = slices.DeleteFunc(staged.written, func(path string) bool { return named[path] })
	}
	staged.clean(ctx)
	return version, committed, nil
}

// merge replaces the staged files with files that hold the same delta
// consolidated: each row once, with the sum of its weights, and no row
// whose weights cancelled out.
//
// The files together may be more than memory holds, so the rows are split
// into parts by a hash of their content and merged a part at a time. All
// the changes of one row are in one part, and a part is about as large as
// the largest staged file, which was held in memory when it was written.
// The split depends on the rows alone, so the files are the same on every
// run. One part, the usual case, keeps the rows in the order they were
// staged.
func (staged *Staged) merge(ctx context.Context) error {
	var largest int64
	for _, file := range staged.adds {
		largest = max(largest, file.Rows)
	}
	if largest == 0 {
		return nil
	}
	parts := (totalRows(staged.adds) + largest - 1) / largest
	var merged []AddFile
	var totals counts
	for part := range parts {
		var changes zset.Batch[row.Row]
		for _, file := range staged.adds {
			held, err := readRowFiles(ctx, staged.writer.s, staged.schema, []AddFile{file}, nil)
			if err != nil {
				return err
			}
			if parts == 1 {
				changes = append(changes, held...)
				continue
			}
			for _, change := range held {
				if int64(contentHash(change.Row)%uint64(parts)) == part {
					changes = append(changes, change)
				}
			}
		}
		file, written, err := staged.write(ctx, staged.schema, zset.Consolidate(changes))
		if err != nil {
			return err
		}
		if file.Rows > 0 {
			merged = append(merged, file)
			totals.sum(written)
		}
	}
	staged.adds, staged.totals, staged.mixed = merged, totals, false
	return nil
}

// contentHash is a hash of a row's content (FNV-1a). Unlike the hash maps
// use, it is the same in every process.
func contentHash(content row.Row) uint64 {
	const offsetBasis, prime = 14695981039346656037, 1099511628211
	hash := uint64(offsetBasis)
	encoded := content.Encoding()
	for i := 0; i < len(encoded); i++ {
		hash = (hash ^ uint64(encoded[i])) * prime
	}
	return hash
}

// Discard throws the staged files away. Nothing names them, so a reader
// never saw them and the table is as it was before the epoch; this only
// saves the space they take. It does nothing once Commit has tried to claim
// a version.
//
// It reports no error for a file it cannot delete: the files are already
// invisible, and failing a run that has otherwise ended would turn tidying
// up into a failure of its own. Vacuum collects what is left.
func (staged *Staged) Discard(ctx context.Context) {
	if staged.done {
		return
	}
	staged.done = true
	staged.clean(ctx)
	staged.adds, staged.totals = nil, counts{}
}

// clean deletes the files in written, and then the marker that kept Vacuum
// away from them.
func (staged *Staged) clean(ctx context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardTimeout)
	defer cancel()
	for _, path := range staged.written {
		_ = staged.writer.s.b.Delete(ctx, path)
	}
	staged.written = nil
	staged.marker.remove(ctx)
}

// drop deletes one staged file that the commit will not name.
func (staged *Staged) drop(ctx context.Context, path string) {
	if staged.writer.s.b.Delete(ctx, path) != nil {
		return // still in written: tried again at the end
	}
	staged.written = slices.DeleteFunc(staged.written, func(written string) bool { return written == path })
}

// countsOf counts a batch as writing it would.
func countsOf(changes zset.Batch[row.Row]) counts {
	var total counts
	for _, change := range changes {
		if change.Weight != 0 {
			total.add(change.Weight)
		}
	}
	return total
}

// The staging marker.
//
// A staged file is written long before the log names it, and until then it
// looks to Vacuum exactly like the leftover of a crashed writer. Its age
// does not tell them apart: an epoch over a very large file can take longer
// than the retention period. So a staged epoch leaves a marker in the
// table, _staging/<writer>.<txn>, and Vacuum keeps every data file whose
// name carries the txn of a live marker.
//
// A marker is live while its epoch keeps touching it. A crashed epoch
// stops, and the next epoch its writer stages takes the marker away: a
// writer runs one epoch at a time. If there is no next one, the marker
// lapses after stagingLife. Vacuum then collects the files.
const (
	stagingPrefix = "_staging/"
	// stagingLife is how long after its last touch a marker is believed.
	// It is much longer than any one piece of an epoch takes, because
	// believing a dead marker costs a little space for a day and doubting
	// a live one costs the epoch.
	stagingLife = 24 * time.Hour
	// stagingTouch is how old a marker gets before the epoch touches it
	// again.
	stagingTouch = time.Hour
)

// stagingMarker is the marker of one staged epoch.
type stagingMarker struct {
	store   *store
	owner   string // the writer, as stagingOwner names it
	txn     string
	touched time.Time // when it was last written; zero before the first time
}

func (marker *stagingMarker) key() string { return stagingPrefix + marker.owner + "." + marker.txn }

// stagingOwner names a writer in the key of its marker. A pipeline may have
// any name, so the key holds a hash of it.
func (writerID WriterID) stagingOwner() string {
	sum := sha256.Sum256([]byte(writerID.Pipeline + "\x00" + writerID.Table))
	return hex.EncodeToString(sum[:8])
}

// touch writes the marker if it is new or getting old. It runs before each
// staged file is written, so no staged file is ever without one.
func (marker *stagingMarker) touch(ctx context.Context) error {
	now := time.Now()
	if !marker.touched.IsZero() && now.Sub(marker.touched) < stagingTouch {
		return nil
	}
	if err := marker.store.b.Put(ctx, marker.key(), strings.NewReader(now.UTC().Format(time.RFC3339)+"\n")); err != nil {
		return marker.store.errorf("write the staging marker: %w", err)
	}
	isFirst := marker.touched.IsZero()
	marker.touched = now
	if isFirst {
		return marker.replaceOlder(ctx)
	}
	return nil
}

// replaceOlder takes away the markers of this writer's earlier epochs,
// which ended without doing so. If one is running after all, in a process
// that lost the pipeline to this one, it finds its marker gone and does not
// commit (see check).
func (marker *stagingMarker) replaceOlder(ctx context.Context) error {
	var older []string
	for info, err := range marker.store.b.List(ctx, stagingPrefix+marker.owner+".") {
		if err != nil {
			return marker.store.errorf("list the staging markers: %w", err)
		}
		if info.Key != marker.key() {
			older = append(older, info.Key)
		}
	}
	for _, key := range older {
		if err := marker.store.b.Delete(ctx, key); err != nil {
			return marker.store.errorf("delete the staging marker %s: %w", key, err)
		}
	}
	return nil
}

// check fails if the marker is gone: the epoch stalled for longer than
// stagingLife, and Vacuum may have taken its files. The epoch must then be
// run again rather than commit files that are not there.
func (marker *stagingMarker) check(ctx context.Context) error {
	if marker.touched.IsZero() {
		return nil // nothing was staged
	}
	if _, err := marker.store.b.Stat(ctx, marker.key()); err != nil {
		return marker.store.errorf("the staging marker %s is gone, so the staged files may be too: %w", marker.key(), err)
	}
	return nil
}

func (marker *stagingMarker) remove(ctx context.Context) {
	if !marker.touched.IsZero() {
		_ = marker.store.b.Delete(ctx, marker.key())
	}
}

// stagingMarkers lists the markers in the table: the txns of the live ones,
// and the keys of those that lapsed.
func (store *store) stagingMarkers(ctx context.Context) (live map[string]bool, lapsed []string, err error) {
	live = map[string]bool{}
	for info, err := range store.b.List(ctx, stagingPrefix) {
		if err != nil {
			return nil, nil, fmt.Errorf("list staging markers: %w", err)
		}
		if !info.ModTime.IsZero() && time.Since(info.ModTime) > stagingLife {
			lapsed = append(lapsed, info.Key)
			continue
		}
		_, txn, _ := strings.Cut(strings.TrimPrefix(info.Key, stagingPrefix), ".")
		live[txn] = true
	}
	return live, lapsed, nil
}

// stagedTxn returns the txn in the name of a staged data file, or "" for a
// data file that was not staged (see Staged.write).
func stagedTxn(path string) string {
	name := strings.TrimPrefix(path, dataPrefix)
	_, name, _ = strings.Cut(name, "-") // the version
	txn, _, found := strings.Cut(name, "-")
	if !found {
		return ""
	}
	return txn
}

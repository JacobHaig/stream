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

	"github.com/uhstray-io/stream/internal/nodemem"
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
	written map[string]bool
	totals  counts
	// mixed is set when one commit could name a row both added and
	// removed, or held once as an Int and once as a Float: the files are
	// then merged before they are named.
	mixed bool
	done  bool

	// isNew is false when the table had this epoch before it was staged.
	isNew bool
	// hold is the most a merge of the pieces keeps in memory, 0 for the
	// node's bound (see HoldAtMost).
	hold int64
	// contents is set while the pieces are the table's new contents and
	// not a change to them: it collects the pieces until Settle turns them
	// into the difference (see Replace). base is what they start from.
	contents *merger
	base     []AddFile
	// replaced is set once the difference is staged, which nothing can be
	// added to. distinct is how many different rows the new contents have.
	replaced bool
	distinct int64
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
	staged.isNew = !writer.has || writer.last.Epoch < epoch
	return staged, staged.isNew, nil
}

// HoldAtMost sets how many bytes of rows adding up the pieces may keep in
// memory before it goes on with files. It is a target for what this Staged
// holds and not a limit on the process. Without it the target is the
// node's memory bound (package nodemem). Call it before the first piece.
func (staged *Staged) HoldAtMost(bytes int64) { staged.hold = max(bytes, 1) }

func (staged *Staged) holdLimit() int64 {
	if staged.hold > 0 {
		return staged.hold
	}
	return nodemem.Detect().Bytes
}

// Replace makes the pieces the table's new contents: Commit writes only
// the difference between them and what the table holds, and nothing if
// there is none. It is how a recompute commits a table that may be larger
// than memory. The pieces may take rows out again, as long as their sum
// does not. Call it before the first piece, on a dynamic table.
//
// If the table has this epoch already, the difference is with what the
// epoch before left in it. So it is the same difference again, for a sink
// that missed the epoch and for a rule that judges it, and Commit writes
// nothing.
func (staged *Staged) Replace() { staged.contents = staged.newMerger(0) }

// ReplaceSince is Replace with pieces that are a change to what this writer
// left in the table at the end of an epoch. The new contents are those rows
// and the pieces together, whatever the table took in since.
//
// It is for a table that is ahead of its pipeline: a crash left it with an
// epoch the pipeline never finished, and the pieces hold that epoch's rows
// again. The files both versions name cancel out unread. It fails if the
// log no longer says what the table held then.
func (staged *Staged) ReplaceSince(ctx context.Context, epoch uint64) error {
	held, err := staged.writer.s.stateAtEpoch(ctx, staged.writer.id, epoch)
	if err != nil {
		return err
	}
	staged.Replace()
	staged.base = held.live
	return nil
}

// Add writes one piece of a typed table's delta as a data file of its own
// and keeps it staged. See Writer.Commit for what a change is.
func (staged *Staged) Add(ctx context.Context, changes iter.Seq2[any, int64]) error {
	rows, err := typedRows(changes)
	if err != nil {
		return staged.writer.s.errorf("encode row: %w", err)
	}
	if staged.schema != nil || staged.contents != nil {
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
	if staged.contents != nil {
		err = staged.gain(ctx, grown, changes)
	} else {
		err = staged.add(ctx, grown, changes)
	}
	if err != nil {
		return err
	}
	staged.schema = grown
	return nil
}

// gain adds a piece to the table's new contents.
func (staged *Staged) gain(ctx context.Context, schema *row.Schema, changes zset.Batch[row.Row]) error {
	if err := staged.check(schema); err != nil {
		return err
	}
	if staged.mixed {
		// A column widened. The rows so far were told apart as Ints, so
		// they are taken in again as the Floats they are now.
		before := staged.contents
		staged.contents, staged.mixed = staged.newMerger(0), false
		if err := before.finish(ctx, func(rows zset.Batch[row.Row]) error {
			rows, _ = widenInts(schema, rows)
			return staged.contents.add(ctx, gainedSide, rows)
		}); err != nil {
			return err
		}
	}
	changes, _ = widenInts(schema, changes)
	return staged.contents.add(ctx, gainedSide, changes)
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
	if err := staged.check(schema); err != nil {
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

// check fails if a piece with this schema cannot be added.
func (staged *Staged) check(schema *row.Schema) error {
	if staged.done {
		return staged.writer.s.errorf("staged epoch %d: adding to it after it was committed or discarded", staged.epoch)
	}
	if staged.replaced {
		return staged.writer.s.errorf("staged epoch %d: adding to the table's new contents after they were compared with the old", staged.epoch)
	}
	staged.writer.mu.Lock()
	defer staged.writer.mu.Unlock()
	_, _, err := staged.writer.schemaFor(schema)
	return err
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
	if staged.written == nil {
		staged.written = map[string]bool{}
	}
	staged.written[path] = true
	return staged.writer.s.writeRowsFile(ctx, path, schema, changes)
}

// Files is how many data files are staged.
func (staged *Staged) Files() int { return len(staged.adds) }

// Schema is the schema of the rows staged so far, nil for a typed table.
func (staged *Staged) Schema() *row.Schema { return staged.schema }

// Review calls visit with the changes of each staged file, in the order
// they were staged, and keeps of each what visit returns. Returning the
// batch as it was given leaves the file alone. Returning another one, with
// fewer changes or with other weights, writes the file again. visit may not
// change the batch it was given. It is how a rule that judges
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
		// Another batch of the same length can have other weights.
		if len(left) == len(changes) && (len(left) == 0 || &left[0] == &changes[0]) {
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
//
// After Replace the staged files are the difference with what the table
// holds. No piece can be added to them.
func (staged *Staged) Settle(ctx context.Context) error {
	if staged.done {
		return staged.writer.s.errorf("staged epoch %d: settling it after it was committed or discarded", staged.epoch)
	}
	switch {
	case staged.contents != nil:
		return staged.settleContents(ctx)
	case staged.mixed:
		return staged.merge(ctx)
	}
	return nil
}

// settleContents stages the difference between the new contents and what
// the table holds, not counting this epoch if it has it.
//
// What the table holds is read under the schema it has, and the new
// contents under theirs. When a column widened, an Int the table holds is
// another row than the Float it becomes, so it is written again.
func (staged *Staged) settleContents(ctx context.Context) error {
	tableStore := staged.writer.s
	now, err := staged.before(ctx)
	if err != nil {
		return err
	}
	if now.schema == nil && len(now.live) > 0 {
		return tableStore.errorf("staged epoch %d: the table is typed (it has no schema), so its contents cannot be replaced with rows", staged.epoch)
	}
	// The definition that gave the table its last columns can be gone: an
	// epoch superseded it. The rows it left are taken out with the columns
	// they have, and the table keeps its schema (see Writer.schemaFor).
	if staged.schema == nil || isOlderForm(staged.schema, now.schema) {
		staged.schema = now.schema
	}
	merge := staged.contents
	take := func(files, other []AddFile, schema *row.Schema, side int) error {
		shared := make(map[string]bool, len(other))
		for _, file := range other {
			shared[file.Path] = true
		}
		for _, file := range files {
			if shared[file.Path] {
				continue // in both versions: it cancels out
			}
			if err := tableStore.eachFileBatch(ctx, file, schema, func(rows zset.Batch[row.Row]) error {
				return merge.add(ctx, side, rows)
			}); err != nil {
				return err
			}
		}
		return nil
	}
	if err := take(staged.base, now.live, staged.schema, gainedSide); err != nil {
		return err
	}
	if err := take(now.live, staged.base, now.schema, storedSide); err != nil {
		return err
	}
	if err := staged.stageSum(ctx, merge); err != nil {
		return err
	}
	staged.distinct, staged.replaced = merge.distinct, true
	staged.contents, staged.base = nil, nil
	return nil
}

// isOlderForm reports whether rows of schema given fit the stored schema,
// and not the other way round.
func isOlderForm(given, stored *row.Schema) bool {
	return row.MaxImpact(row.Diff(stored, given)) >= row.ImpactBreaking &&
		row.MaxImpact(row.Diff(given, stored)) < row.ImpactBreaking
}

// before returns the table as it is without this epoch.
func (staged *Staged) before(ctx context.Context) (state, error) {
	return staged.writer.s.stateBefore(ctx, staged.writer.id, staged.epoch, !staged.isNew)
}

// Distinct returns how many different rows the new contents have, after
// Settle (see Replace).
func (staged *Staged) Distinct() int64 { return staged.distinct }

// Contents calls visit with what the table will hold once this epoch is
// committed, and with its schema. It is for a reader of the table inside
// the epoch that writes it. Each batch has at most count changes, and may
// be kept. Every weight is positive, but equal rows can come in separate
// changes. visit is called at least once, if only for the schema.
//
// What is held at a time is one batch, unless rows were taken out of the
// table. Those have to be added up first, as a merge of the pieces is (see
// HoldAtMost). Call Contents after Settle.
func (staged *Staged) Contents(ctx context.Context, count int, visit func(schema *row.Schema, rows zset.Batch[row.Row]) error) error {
	tableStore := staged.writer.s
	if err := staged.Settle(ctx); err != nil {
		return err
	}
	latest, err := tableStore.latest(ctx)
	if err != nil {
		return err
	}
	now, err := tableStore.stateAt(ctx, latest)
	if err != nil {
		return err
	}
	files, schema, onlyAdds := now.live, now.schema, now.noRemovals
	if staged.isNew {
		files = slices.Concat(files, staged.adds)
		onlyAdds = onlyAdds && staged.totals.removed == 0
		if staged.schema != nil {
			schema = staged.schema
		}
	}
	visited := false
	var part zset.Batch[row.Row]
	var size int64
	// The most changes there can still be, and the most a part can hold.
	var left int64
	for _, file := range files {
		left += file.Rows
	}
	most := min(int64(count), staged.holdLimit()/changeOverhead+1)
	flush := func() error {
		rows := part
		part, size, visited = nil, 0, true
		return visit(schema, rows)
	}
	give := func(rows zset.Batch[row.Row]) error {
		for _, change := range rows {
			if change.Weight < 0 {
				return tableStore.errorf("version %d: row %v has negative total weight %d (corrupt table)", latest, change.Row, change.Weight)
			}
			if part == nil {
				part = make(zset.Batch[row.Row], 0, max(min(left, most), 1))
			}
			part = append(part, change)
			left--
			size += int64(len(change.Row.Encoding())) + changeOverhead
			if len(part) >= count || size >= staged.holdLimit() {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		return nil
	}
	use := give
	var merge *merger
	if !onlyAdds {
		merge = staged.newMerger(0)
		use = func(rows zset.Batch[row.Row]) error { return merge.add(ctx, gainedSide, rows) }
	}
	for _, file := range files {
		if err := tableStore.eachFileBatch(ctx, file, schema, use); err != nil {
			return err
		}
	}
	if merge != nil {
		if err := merge.finish(ctx, give); err != nil {
			return err
		}
	}
	if len(part) > 0 || !visited {
		return flush()
	}
	return nil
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
	writer.lastCommit = CommitStats{}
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
		for _, file := range staged.adds {
			delete(staged.written, file.Path)
		}
	}
	staged.clean(ctx)
	return version, committed, nil
}

// merge replaces the staged files with files that hold the same delta
// consolidated: each row once, with the sum of its weights, and no row
// whose weights cancelled out. The files together may be more than memory
// holds (see merger).
func (staged *Staged) merge(ctx context.Context) error {
	merge := staged.newMerger(0)
	for _, file := range staged.adds {
		if err := staged.writer.s.eachFileBatch(ctx, file, staged.schema, func(rows zset.Batch[row.Row]) error {
			return merge.add(ctx, gainedSide, rows)
		}); err != nil {
			return err
		}
	}
	return staged.stageSum(ctx, merge)
}

// stageSum makes what a merger adds up to the staged files. A merger that
// split gives many small batches, which are put together into files of
// about half of what it may hold.
func (staged *Staged) stageSum(ctx context.Context, merge *merger) error {
	var files []AddFile
	var totals counts
	var rows zset.Batch[row.Row]
	var size int64
	flush := func() error {
		file, written, err := staged.write(ctx, staged.schema, rows)
		rows, size = nil, 0
		if err != nil || file.Rows == 0 {
			return err
		}
		files = append(files, file)
		totals.sum(written)
		return nil
	}
	if err := merge.finish(ctx, func(sum zset.Batch[row.Row]) error {
		size += heldSize(sum)
		if rows == nil {
			rows = sum
		} else {
			rows = append(rows, sum...)
		}
		if size >= merge.limit/2 {
			return flush()
		}
		return nil
	}); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	staged.adds, staged.totals, staged.mixed = files, totals, false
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
	for path := range staged.written {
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
	delete(staged.written, path)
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

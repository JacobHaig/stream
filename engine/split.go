package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// An epoch too large to hold.
//
// A source file is one epoch whatever its size, so that a reader of any
// table sees the whole file or none of it (ADR-0025). A file that does not
// fit the node is read a piece at a time, and the epoch runs in rounds:
//
//	read a piece -> graph (one round) -> stage each table's output
//	...
//	last round, with no piece -> what could only be known at the end
//	audit the whole epoch -> commit: one log entry for each table
//
// Until the last line nothing a reader can see has changed, and nothing
// the pipeline's checkpoints know of. A failure anywhere throws the staged
// files away, and the epoch starts again from the last committed offset,
// with the operator state as that commit saved it.
//
// What is held in memory is one piece, the operators' state, and the
// changes of the nodes that only know their answer at the end (see
// dataflow.SplitRun).

// stagingWriter is implemented by a tableWriter that can write an epoch's
// data a piece at a time and name it all in one commit. An epoch read in
// pieces holds the delta of a table whose writer cannot.
type stagingWriter interface {
	Stage(ctx context.Context, epoch uint64) (staged *table.Staged, isNew bool, err error)
}

// splitSources returns the sources this epoch has to read in pieces, nil if
// there are none.
func (run *runner) splitSources(ctx context.Context, rec offsetRecord) (map[dataflow.NodeID]bool, error) {
	var split map[dataflow.NodeID]bool
	for _, src := range run.g.Sources() {
		planned, found := rec.Sources[src.Name()]
		chunked, ok := src.(dataflow.ChunkedSource)
		if !found || !ok || bytes.Equal(planned.From, planned.To) {
			continue
		}
		var inPieces bool
		if err := guard("source "+src.Name()+": read", func() (err error) {
			inPieces, err = chunked.ReadsInPieces(ctx, planned.From, planned.To)
			return err
		}); err != nil {
			return nil, err
		}
		if inPieces {
			if split == nil {
				split = map[dataflow.NodeID]bool{}
			}
			split[src.ID()] = true
		}
	}
	return split, nil
}

// errPiecesStopped is what a source gets back when the epoch wants no more
// of its pieces.
var errPiecesStopped = errors.New("engine: the epoch stopped reading")

// pieces reads a source's range a piece at a time, and records what the
// read cost once all of it is read. Only the source runs inside the guard:
// what the epoch does with a piece is not the source's failure.
func (run *runner) pieces(ctx context.Context, src dataflow.Source, from, upto []byte) iter.Seq2[any, error] {
	return func(yield func(any, error) bool) {
		stopped := false
		var took time.Duration
		var rows int64
		origins := originsOf(src)
		timer := dataflow.StartTimer()
		err := guard("source "+src.Name()+": read", func() error {
			return src.(dataflow.ChunkedSource).ReadChunked(origins.reading(run.ingestion[src.Name()].Context(ctx)), from, upto, func(piece any) error {
				took += timer.Elapsed()
				piece = origins.attach(piece)
				if counter, ok := piece.(interface{ Len() int }); ok {
					rows += int64(counter.Len())
				}
				if stopped || !yield(piece, nil) {
					stopped = true
					return errPiecesStopped
				}
				timer = dataflow.StartTimer()
				return nil
			})
		})
		switch {
		case stopped:
		case err != nil:
			yield(nil, err)
		default:
			run.readStat(src, from, upto, nil, took+timer.Elapsed())
			run.reads[src.Name()].rows += rows
		}
	}
}

// executeSplit runs an epoch with at least one source read in pieces, from
// the reads to the commit of every table. batches holds what the other
// sources gave.
func (run *runner) executeSplit(ctx context.Context, rec offsetRecord, split map[dataflow.NodeID]bool,
	batches map[dataflow.NodeID]any) (*dataflow.Result, []TableEvent, error) {
	epoch := &splitEpoch{run: run, epoch: rec.Epoch, flow: run.g, graph: run.g.StartSplit(split)}
	defer epoch.discard(ctx)
	if err := epoch.open(ctx); err != nil {
		return nil, nil, err
	}
	for _, src := range run.g.Sources() {
		if !split[src.ID()] {
			continue
		}
		planned := rec.Sources[src.Name()]
		if err := epoch.readAll(ctx, src, planned.From, planned.To, batches); err != nil {
			return nil, nil, err
		}
	}
	if len(batches) > 0 { // no split source gave a piece to send them with
		if err := epoch.round(ctx, batches, false); err != nil {
			return nil, nil, err
		}
	}
	if err := epoch.round(ctx, nil, true); err != nil {
		return nil, nil, err
	}
	if err := run.hook(hookAfterExec, rec.Epoch); err != nil {
		return nil, nil, err
	}
	tables, err := epoch.commit(ctx)
	return epoch.graph.Result(), tables, err
}

// splitEpoch is one epoch on its way through the graph in rounds.
type splitEpoch struct {
	run    *runner
	epoch  uint64
	flow   *dataflow.Graph
	graph  *dataflow.SplitRun // the current run of flow; a recompute makes one or two
	tables []*splitTable
	// recompute says whether a table's pieces are its new contents, for a
	// recompute (see piecesOf). It is nil in any other epoch.
	recompute func(table string) bool
	// opening guards the runner's quarantine writers, which tables open
	// when they first hold a row back.
	opening sync.Mutex
}

// readAll runs one round for each piece of a source. The batches of the
// other sources go with the first, and are taken out of the map.
func (epoch *splitEpoch) readAll(ctx context.Context, src dataflow.Source, from, upto []byte, batches map[dataflow.NodeID]any) error {
	run := epoch.run
	for piece, err := range run.pieces(ctx, src, from, upto) {
		if err != nil {
			return err
		}
		if err := run.contracts.checkIngest(src.Name(), piece); err != nil {
			return err
		}
		batches[src.ID()] = piece
		if err := epoch.round(ctx, batches, false); err != nil {
			return err
		}
		clear(batches)
	}
	return nil
}

// round runs the graph once and stages what each table gained.
func (epoch *splitEpoch) round(ctx context.Context, batches map[dataflow.NodeID]any, last bool) error {
	run := epoch.run
	run.clock.lap("read")
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	result, err := epoch.graph.Round(ctx, batches, last)
	if err != nil {
		return orKind(ErrorKindCompute, err)
	}
	run.clock.lap("compute")
	if err := epoch.each(func(_ int, one *splitTable) error {
		return one.take(ctx, result.Output(one.node.ID()), epoch.graph.Ran(one.node.ID()))
	}); err != nil {
		return err
	}
	run.clock.lap("write")
	run.measureState(epoch.flow)
	return run.hook(hookAfterPiece, epoch.epoch)
}

// each calls visit for every table, at most Parallelism() at once.
func (epoch *splitEpoch) each(visit func(index int, one *splitTable) error) error {
	errs := make([]error, len(epoch.tables))
	slots := make(chan struct{}, epoch.flow.Parallelism())
	var group sync.WaitGroup
	for index, one := range epoch.tables {
		group.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			errs[index] = visit(index, one)
		})
	}
	group.Wait()
	return errors.Join(errs...)
}

// open prepares every table of the graph to be staged.
func (epoch *splitEpoch) open(ctx context.Context) error {
	run := epoch.run
	for _, node := range epoch.flow.Tables() {
		one := &splitTable{epoch: epoch, node: node, released: released{}, takenOut: released{}}
		epoch.tables = append(epoch.tables, one)
		// A dynamic table's delta is read back by what judges it and by
		// its sinks, so it is staged even when the table has it already.
		readBack := run.audits(node.Name()) || run.older[node.Name()] || (one.dynamic() && len(node.Sinks()) > 0)
		var err error
		if one.rows, err = one.stage(ctx, node.Name(), run.writers[node.Name()], node, readBack); err != nil {
			return err
		}
		if !one.dynamic() {
			if one.sinks, err = openSinks(ctx, node, epoch.epoch); err != nil {
				return err
			}
		}
	}
	// The quarantine table of a recomputed table is rebuilt with it, also
	// when no row is held back any more. And when this epoch takes the
	// place of one that was planned before, any quarantine table may hold
	// rows of that one.
	supersedes := epoch.epoch > run.epoch+1
	for _, one := range epoch.tables {
		if one.dynamic() && (supersedes || epoch.recomputes(one)) {
			if err := one.openQuarantine(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

// stage returns the parts of the table, or of its quarantine table. node is
// nil for the second.
func (one *splitTable) stage(ctx context.Context, name string, writer tableWriter, node dataflow.Table, readBack bool) (tableParts, error) {
	epoch, pieces := one.epoch, aChange
	if one.dynamic() {
		var err error
		if pieces, err = epoch.run.piecesOf(ctx, epoch.epoch, name, writer, epoch.recomputes(one)); err != nil {
			return nil, err
		}
	}
	return stageTable(ctx, stagePlan{name: name, writer: writer, epoch: epoch.epoch, node: node, readBack: readBack,
		pieces: pieces, since: epoch.run.epoch, hold: epoch.holdShare()})
}

func (epoch *splitEpoch) recomputes(one *splitTable) bool {
	return epoch.recompute != nil && epoch.recompute(one.node.Name())
}

// holdShare is how much one table may hold while what it staged is added
// up. The tables of an epoch do so at the same time, so each has a share of
// the node's memory bound.
func (epoch *splitEpoch) holdShare() int64 {
	whole := stageHold
	if whole == 0 {
		whole = epoch.run.memory.merging()
	}
	if whole == 0 {
		whole = nodemem.Detect().Bytes
	}
	return max(whole/int64(len(epoch.flow.Tables())), 1)
}

// discard throws away everything that is staged and not committed.
func (epoch *splitEpoch) discard(ctx context.Context) {
	for _, one := range epoch.tables {
		if one.rows != nil {
			one.rows.discard(ctx)
		}
		if one.quarantine != nil {
			one.quarantine.discard(ctx)
		}
		for _, sink := range one.sinks {
			if sink.staged != nil {
				sink.staged.Discard(ctx)
			}
		}
	}
}

// commit judges the epoch, now that all of it is there, and then commits
// each table and sink. Nothing before the first commit can be seen.
func (epoch *splitEpoch) commit(ctx context.Context) ([]TableEvent, error) {
	run := epoch.run
	if err := epoch.each(func(_ int, one *splitTable) error { return one.settle(ctx) }); err != nil {
		return nil, err
	}
	run.clock.lap("write")
	staged := make([]*Staged, len(epoch.tables))
	for index, one := range epoch.tables {
		staged[index] = one.judged()
	}
	run.staged = staged
	refused := run.auditAll(ctx, staged)
	run.clock.lap("audit")
	if refused != nil {
		return auditEvents(staged), refused
	}
	// The sinks of a dynamic table get what the audit left of the delta, so
	// they are filled only now.
	if err := epoch.each(func(_ int, one *splitTable) error {
		if err := one.settleQuarantine(ctx); err != nil {
			return err
		}
		return one.fillSinks(ctx)
	}); err != nil {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx) // canceled before the commit: stop here
	}
	ctx, cancel := run.commitContext(ctx)
	defer cancel()
	events := make([]TableEvent, len(epoch.tables))
	err := epoch.each(func(index int, one *splitTable) error {
		start := time.Now()
		event, err := one.commit(ctx)
		event.DurationMS = time.Since(start).Milliseconds()
		events[index] = event
		return err
	})
	return events, err
}

// splitTable is one table's part of a split epoch.
type splitTable struct {
	epoch *splitEpoch
	node  dataflow.Table
	rows  tableParts
	// quarantine is the rows kept out so far, nil while there are none,
	// heldWeight how many the epoch kept out, and released those it took
	// back.
	quarantine tableParts
	heldWeight int64
	released   released
	// takenOut is what the epoch takes out of the table itself, if it holds
	// rows of an earlier definition.
	takenOut released
	staged   *Staged
	sinks    []*splitSink
	// muted is set while the rows that pass the table are not to be staged:
	// a recompute gives the graph rows a table holds already, and runs the
	// history past a table that takes in only new data.
	muted bool
}

func (one *splitTable) dynamic() bool {
	_, dynamic := one.node.(*dataflow.RowTable)
	return dynamic
}

// take stages what the table gained in one round, and the rows its
// expectations kept out of it.
func (one *splitTable) take(ctx context.Context, delta any, ran bool) error {
	if one.muted {
		return nil
	}
	if ran {
		if err := one.hold(ctx, quarantinedRows(one.node)); err != nil {
			return err
		}
	}
	if delta == nil {
		return nil
	}
	if batch, ok := delta.(dataflow.RowBatch); ok && one.epoch.run.older[one.node.Name()] && !one.epoch.recomputes(one) {
		one.takenOut.add(batch.Rows)
	}
	if err := one.rows.add(ctx, delta); err != nil {
		return fmt.Errorf("table %s: stage epoch %d: %w", one.node.Name(), one.epoch.epoch, err)
	}
	for _, sink := range one.sinks {
		if err := sink.add(ctx, delta); err != nil {
			return err
		}
	}
	return nil
}

// settle adds the parts up, so that the audit sees what would commit.
func (one *splitTable) settle(ctx context.Context) error {
	if err := one.rows.settle(ctx); err != nil {
		return fmt.Errorf("table %s: merge epoch %d: %w", one.node.Name(), one.epoch.epoch, err)
	}
	absent, err := one.leaveOut(ctx, one.takenOut, one.node.Name(), one.epoch.run.writers[one.node.Name()], one.rows)
	leftOut(one.node, absent)
	return err
}

// hold stages rows for the table's quarantine table.
func (one *splitTable) hold(ctx context.Context, held []QuarantineRow) error {
	if len(held) == 0 {
		return nil
	}
	if err := one.openQuarantine(ctx); err != nil {
		return err
	}
	schema, err := quarantineSchema(inputSchemaOf(one.node))
	if err != nil {
		return permanent(fmt.Errorf("table %s: %w", one.node.Name(), err))
	}
	one.heldWeight += weightAdded(held)
	batch := quarantineBatch(held)
	if !one.epoch.recomputes(one) {
		one.released.add(batch)
	}
	if err := one.quarantine.add(ctx, dataflow.RowBatch{Schema: schema, Rows: batch}); err != nil {
		return fmt.Errorf("table %s: quarantine stage epoch %d: %w", one.node.Name(), one.epoch.epoch, err)
	}
	return nil
}

// openQuarantine prepares the table's quarantine table to be staged, if it
// is not yet.
func (one *splitTable) openQuarantine(ctx context.Context) error {
	if one.quarantine != nil {
		return nil
	}
	one.epoch.opening.Lock()
	writer, err := one.epoch.run.quarantineWriter(ctx, one.node)
	one.epoch.opening.Unlock()
	if err != nil {
		return err
	}
	one.quarantine, err = one.stage(ctx, QuarantineName(one.node.Name()), writer, nil, false)
	return err
}

// settleQuarantine adds the parts of the quarantine table up, once the
// audit has held back what it holds back.
func (one *splitTable) settleQuarantine(ctx context.Context) error {
	if one.quarantine == nil {
		return nil
	}
	if err := one.quarantine.settle(ctx); err != nil {
		return fmt.Errorf("table %s: merge the quarantine of epoch %d: %w", one.node.Name(), one.epoch.epoch, err)
	}
	_, err := one.leaveOut(ctx, one.released, QuarantineName(one.node.Name()), one.epoch.run.quarantine[one.node.Name()], one.quarantine)
	return err
}

// leaveOut takes out of what is staged for a table the rows that it would
// take back and that the table does not hold, and returns how many of each.
// Call it once they are settled.
func (one *splitTable) leaveOut(ctx context.Context, rows released, name string, writer tableWriter, staged tableParts) (map[row.Row]int64, error) {
	review := func(visit func(zset.Batch[row.Row]) zset.Batch[row.Row]) error {
		return staged.review(ctx, func(rows zset.Batch[row.Row]) (zset.Batch[row.Row], error) { return visit(rows), nil })
	}
	absent, err := rows.neverHeld(ctx, name, writer, one.epoch.epoch, staged.schema(), func(visit func(zset.Batch[row.Row])) error {
		return review(func(rows zset.Batch[row.Row]) zset.Batch[row.Row] { visit(rows); return rows })
	})
	if err == nil && len(absent) > 0 {
		err = review(func(rows zset.Batch[row.Row]) zset.Batch[row.Row] { return without(rows, absent) })
	}
	if err != nil {
		return nil, fmt.Errorf("table %s: %w", one.node.Name(), err)
	}
	return absent, nil
}

// judged describes the table to the audit.
func (one *splitTable) judged() *Staged {
	one.staged = one.epoch.run.measured(one.epoch.epoch, one.node)
	one.staged.Schema = one.rows.schema()
	one.staged.parts = one
	return one.staged
}

// fillSinks gives the sinks of a dynamic table the delta that is about to
// commit. A typed table's sinks took theirs round by round: no audit
// changes a typed delta.
func (one *splitTable) fillSinks(ctx context.Context) error {
	if !one.dynamic() || len(one.node.Sinks()) == 0 {
		return nil
	}
	var err error
	if one.sinks, err = openSinks(ctx, one.node, one.epoch.epoch); err != nil {
		return err
	}
	give := func(rows zset.Batch[row.Row]) error {
		for _, sink := range one.sinks {
			if err := sink.add(ctx, dataflow.RowBatch{Schema: one.rows.schema(), Rows: rows}); err != nil {
				return err
			}
		}
		return nil
	}
	if err := give(nil); err != nil { // the schema, when there are no rows
		return err
	}
	return one.rows.review(ctx, func(rows zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
		return rows, give(rows)
	})
}

// commit commits the quarantined rows, the table and its sinks, in the
// order of an ordinary epoch (see commitTableTimed).
func (one *splitTable) commit(ctx context.Context) (TableEvent, error) {
	run, name := one.epoch.run, one.node.Name()
	event := TableEvent{Name: name, Expectations: one.staged.Expectations, Gates: one.staged.Gates,
		Dropped: one.node.DroppedRows(), Quarantined: one.heldWeight}
	event.Rows, event.Added, event.Removed = one.rows.counts()
	if one.quarantine != nil {
		if changes, _, _ := one.quarantine.counts(); changes > 0 {
			version, _, err := one.quarantine.commit(ctx)
			if err != nil {
				return event, fmt.Errorf("table %s: quarantine commit epoch %d: %w", name, one.epoch.epoch, err)
			}
			event.QuarantineVersion = version
		}
	}
	event.schema = one.rows.schema()
	if event.Rows > 0 || (event.schema != nil && !event.schema.Equal(run.meta[name].Schema)) {
		markCommit(run.writers[name], one.node)
		version, committed, err := one.rows.commit(ctx)
		if err != nil {
			return event, fmt.Errorf("table %s: commit epoch %d: %w", name, one.epoch.epoch, err)
		}
		event.Version, event.Committed = version, committed
		event.measure(run.writers[name])
	}
	for _, sink := range one.sinks {
		if err := guard("sink "+sink.sink.Name()+": commit", func() error { return sink.commit(ctx) }); err != nil {
			return event, fmt.Errorf("table %s: sink %s: commit epoch %d: %w", name, sink.sink.Name(), one.epoch.epoch, err)
		}
	}
	return event, nil
}

// tableParts collects an epoch's delta for one stored table, a part at a
// time, and commits it once.
type tableParts interface {
	add(ctx context.Context, delta any) error
	// settle is called after the last part, before schema, counts and
	// review.
	settle(ctx context.Context) error
	// schema is nil for a typed table.
	schema() *row.Schema
	counts() (changes int, added, removed int64)
	// review visits the delta and keeps what visit returns of it. It is
	// for dynamic tables.
	review(ctx context.Context, visit func(zset.Batch[row.Row]) (zset.Batch[row.Row], error)) error
	commit(ctx context.Context) (version int64, committed bool, err error)
	discard(ctx context.Context)
	// contents visits what the table holds once the epoch is committed
	// (see table.Staged.Contents), and distinct is how many different rows
	// that is. They are for a recompute, after settle.
	contents(ctx context.Context, count int, visit func(*row.Schema, zset.Batch[row.Row]) error) error
	distinct() int
}

// stagePlan says what to stage, and how.
type stagePlan struct {
	name   string
	writer tableWriter
	epoch  uint64
	// node is nil for a quarantine table, which is dynamic.
	node dataflow.Table
	// readBack says that something will read the delta back.
	readBack bool
	// pieces is what the pieces are, and since the epoch they are a change
	// to if they are aChangeSinceCommit.
	pieces piecesAre
	since  uint64
	// hold is the most bytes of rows to keep in memory while the pieces
	// are added up.
	hold int64
}

// stageTable returns the tableParts of a table. If the table has the epoch
// already and nothing will read the delta back, it is counted and not
// written. A table that is compared with what it holds is always staged:
// the difference is what is left to commit, which is nothing then.
func stageTable(ctx context.Context, plan stagePlan) (tableParts, error) {
	name, node, writer, epoch := plan.name, plan.node, plan.writer, plan.epoch
	stager, ok := writer.(stagingWriter)
	if !ok && plan.pieces != aChange {
		return nil, permanent(fmt.Errorf("table %s: its storage cannot stage an epoch, which a recompute needs", name))
	}
	if !ok {
		gathered := dataflow.GatherRows()
		if node != nil {
			gathered = node.Gather()
		}
		return &gatheredParts{name: name, node: node, writer: writer, epoch: epoch, parts: gathered}, nil
	}
	parts := &stagedParts{name: name, node: node}
	var isNew bool
	if err := guard("table "+name+": commit", func() (err error) {
		parts.staged, isNew, err = stager.Stage(ctx, epoch)
		return err
	}); err != nil {
		return nil, fmt.Errorf("table %s: stage epoch %d: %w", name, epoch, err)
	}
	parts.staged.HoldAtMost(plan.hold)
	switch plan.pieces {
	case theContents:
		parts.staged.Replace()
	case aChangeSinceCommit:
		if err := parts.staged.ReplaceSince(ctx, plan.since); err != nil {
			return nil, fmt.Errorf("table %s: epoch %d replaces one that was not finished: read the table at epoch %d: %w", name, epoch, plan.since, err)
		}
	default:
		parts.skip = !isNew && !plan.readBack
	}
	return parts, nil
}

// stagedParts writes each part to storage as it comes.
type stagedParts struct {
	name   string
	node   dataflow.Table
	staged *table.Staged

	// skip is set when the table has the epoch already: the rows are
	// counted in skipped, for the epoch's event, and none is written.
	skip    bool
	skipped struct {
		changes        int
		added, removed int64
		schema         *row.Schema
	}
}

func (parts *stagedParts) add(ctx context.Context, delta any) error {
	if parts.skip {
		changes, added, removed := countDelta(parts.node, delta)
		parts.skipped.changes += changes
		parts.skipped.added += added
		parts.skipped.removed += removed
		if batch, ok := delta.(dataflow.RowBatch); ok && batch.Schema != nil {
			parts.skipped.schema = batch.Schema
		}
		return nil
	}
	return guard("table "+parts.name+": commit", func() error {
		if batch, ok := delta.(dataflow.RowBatch); ok {
			if batch.Schema == nil {
				return nil
			}
			return parts.staged.AddRows(ctx, batch.Schema, batch.Rows)
		}
		return parts.staged.Add(ctx, parts.node.Changes(delta))
	})
}

func (parts *stagedParts) settle(ctx context.Context) error {
	return guard("table "+parts.name+": commit", func() error { return parts.staged.Settle(ctx) })
}

func (parts *stagedParts) schema() *row.Schema {
	if parts.skip {
		return parts.skipped.schema
	}
	return parts.staged.Schema()
}

func (parts *stagedParts) counts() (changes int, added, removed int64) {
	if parts.skip {
		return parts.skipped.changes, parts.skipped.added, parts.skipped.removed
	}
	return parts.staged.Counts()
}

func (parts *stagedParts) review(ctx context.Context, visit func(zset.Batch[row.Row]) (zset.Batch[row.Row], error)) error {
	return parts.staged.Review(ctx, visit)
}

func (parts *stagedParts) commit(ctx context.Context) (version int64, committed bool, err error) {
	err = guard("table "+parts.name+": commit", func() (err error) {
		version, committed, err = parts.staged.Commit(ctx)
		return err
	})
	return version, committed, err
}

func (parts *stagedParts) discard(ctx context.Context) { parts.staged.Discard(ctx) }

func (parts *stagedParts) contents(ctx context.Context, count int, visit func(*row.Schema, zset.Batch[row.Row]) error) error {
	return parts.staged.Contents(ctx, count, visit)
}

func (parts *stagedParts) distinct() int { return int(parts.staged.Distinct()) }

// gatheredParts holds the delta in memory, for a writer that cannot stage.
type gatheredParts struct {
	name   string
	node   dataflow.Table
	writer tableWriter
	epoch  uint64
	parts  dataflow.Gathered
	whole  any
}

func (parts *gatheredParts) add(_ context.Context, delta any) error { return parts.parts.Add(delta) }

func (parts *gatheredParts) settle(context.Context) error {
	parts.whole = parts.parts.Take()
	return nil
}

func (parts *gatheredParts) schema() *row.Schema {
	batch, _ := parts.whole.(dataflow.RowBatch)
	return batch.Schema
}

func (parts *gatheredParts) counts() (changes int, added, removed int64) {
	return countDelta(parts.node, parts.whole)
}

func (parts *gatheredParts) review(_ context.Context, visit func(zset.Batch[row.Row]) (zset.Batch[row.Row], error)) error {
	batch, ok := parts.whole.(dataflow.RowBatch)
	if !ok || len(batch.Rows) == 0 {
		return nil
	}
	kept, err := visit(batch.Rows)
	if err != nil {
		return err
	}
	parts.whole = dataflow.RowBatch{Schema: batch.Schema, Rows: kept}
	return nil
}

func (parts *gatheredParts) commit(ctx context.Context) (version int64, committed bool, err error) {
	if parts.whole == nil {
		parts.whole = parts.parts.Take() // a quarantine table, which nobody settles
	}
	err = guard("table "+parts.name+": commit", func() (err error) {
		if batch, ok := parts.whole.(dataflow.RowBatch); ok {
			version, committed, err = parts.writer.CommitRows(ctx, parts.epoch, batch.Schema, batch.Rows)
			return err
		}
		version, committed, err = parts.writer.Commit(ctx, parts.epoch, parts.node.Changes(parts.whole))
		return err
	})
	return version, committed, err
}

func (parts *gatheredParts) discard(context.Context) {}

// A recompute stages every table, so it never asks these.

func (parts *gatheredParts) contents(context.Context, int, func(*row.Schema, zset.Batch[row.Row]) error) error {
	return fmt.Errorf("table %s: its contents cannot be read before the commit", parts.name)
}

func (parts *gatheredParts) distinct() int { return 0 }

// splitSink is an extra sink of a table in a split epoch: staged if the
// sink can, and otherwise given the whole delta at the end, because a sink
// takes one Commit for an epoch and ignores a second.
type splitSink struct {
	sink   dataflow.Sink
	epoch  uint64
	staged dataflow.StagedDelta
	parts  dataflow.Gathered
}

func openSinks(ctx context.Context, node dataflow.Table, epoch uint64) ([]*splitSink, error) {
	var sinks []*splitSink
	for _, sink := range node.Sinks() {
		opened := &splitSink{sink: sink, epoch: epoch, parts: node.Gather()}
		if stager, ok := sink.(dataflow.EpochStager); ok {
			if err := guard("sink "+sink.Name()+": commit", func() (err error) {
				opened.staged, err = stager.StageEpoch(ctx, epoch)
				return err
			}); err != nil {
				return sinks, fmt.Errorf("table %s: sink %s: stage epoch %d: %w", node.Name(), sink.Name(), epoch, err)
			}
		}
		sinks = append(sinks, opened)
	}
	return sinks, nil
}

func (sink *splitSink) add(ctx context.Context, delta any) error {
	if sink.staged == nil {
		return sink.parts.Add(delta)
	}
	return guard("sink "+sink.sink.Name()+": commit", func() error { return sink.staged.Add(ctx, delta) })
}

func (sink *splitSink) commit(ctx context.Context) error {
	if sink.staged != nil {
		return sink.staged.Commit(ctx)
	}
	return sink.sink.Commit(ctx, sink.epoch, sink.parts.Take())
}

package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// A recompute by difference.
//
// A table whose definition changed is computed again from the beginning of
// its sources, and only the difference with what it holds is committed.
// The history of a source can be far larger than one epoch, so a recompute
// runs in rounds as a large epoch does (split.go): it reads the history a
// piece at a time and stages what each table gains. Once all of it is
// staged, each table's new contents are compared with its stored ones, in
// memory as far as they fit (table/merge.go), and the differences are
// committed as one epoch.
//
// The tables that need no recompute are kept, with their state. They take
// in the epoch's new data first, as in any epoch. The recomputed tables
// then read the contents the kept ones will have after the epoch, again a
// piece at a time.
//
// The next piece of an input is read while the graph runs over the one before
// it. What is held in memory is what a large epoch holds (see split.go), two
// pieces of each input instead of one, and for each table the share of the
// node's memory bound that comparing it may take.

// recomputeChunk is the most stored rows a recompute feeds the graph at a
// time. Tests lower it.
var recomputeChunk = 1 << 17

// stageHold is how many bytes of rows the tables of one epoch together may
// hold while what they staged is added up. 0 means the node's memory bound.
// Tests lower it.
var stageHold int64

// piecesAre says what the pieces a table stages in an epoch are.
type piecesAre uint8

const (
	// aChange: what the epoch adds to the table and takes out of it.
	aChange piecesAre = iota
	// theContents: the whole of what the table holds after the epoch.
	theContents
	// aChangeSinceCommit is a change to what the table held at the
	// pipeline's last committed epoch, not to what it holds now.
	aChangeSinceCommit
)

// piecesOf says what a stored table is given in an epoch. It is asked for a
// table and for its quarantine table apart, because a crash can fall
// between their commits.
//
// A crash can leave a table ahead of the pipeline: it committed an epoch
// that was planned and never finished, and that this one supersedes under a
// later number. This epoch reads that one's input again. So its rows are in
// the pieces and in the table, and counting them once means comparing with
// what the table held before them.
func (run *runner) piecesOf(ctx context.Context, epoch uint64, name string, writer tableWriter, recomputed bool) (piecesAre, error) {
	if recomputed {
		return theContents, nil
	}
	if epoch <= run.epoch+1 {
		return aChange, nil // it supersedes nothing
	}
	last, has, err := writer.LastEpoch(ctx)
	if err != nil {
		return aChange, fmt.Errorf("table %s: %w", name, err)
	}
	if has && last > run.epoch {
		return aChangeSinceCommit, nil
	}
	return aChange, nil
}

// recomputing is a recompute epoch under way.
type recomputing struct {
	*splitEpoch
	rec  offsetRecord
	prog *program
	own  []string        // the table each node computes (see owners)
	redo map[string]bool // the tables the plan recomputes, and those below them
	// partial says that the other tables are kept. Without it every table
	// runs from the beginning: it is then compared too, and has no
	// difference if nothing about it changed.
	partial bool
	// keeps are the tables with new_data_only that take in only the epoch's
	// new data though the plan does not name them, because nothing about
	// them changed (see keptByPolicy).
	keeps map[string]bool
	// history is set while the graph runs over what the epoch before this
	// one had read already, which is not for a table that takes in only
	// new data.
	history bool
	// bound are the schemas the graph's sources were compiled for, by
	// source name.
	bound map[string]*row.Schema
	// skips are the tables below a recomputed one that keep their rows
	// and state (recomputePlan.Keep), when their state could be restored.
	skips map[string]bool
}

func (epoch *recomputing) newDataOnly(name string) bool {
	return epoch.keeps[name] || slices.Contains(epoch.rec.Recompute.NewDataOnly, name)
}

// keptByPolicy returns the tables with new_data_only that a recompute of
// every table would compute again though nothing about them changed. They can
// hold rows of an earlier definition, which the history does not give, and
// the owner said that stored rows stay. A table whose source widened a column
// is not one of them: its stored values have to be written again.
func keptByPolicy(prog *program, stored map[string]tableMeta, redo map[string]bool) map[string]bool {
	keeps := map[string]bool{}
	for _, info := range prog.tables {
		_, known := stored[info.Name]
		policy := plan.RefreshPolicy(info.Properties[plan.RefreshPolicyProperty])
		if known && policy == plan.RefreshNewDataOnly && !redo[info.Name] {
			keeps[info.Name] = true
		}
	}
	return keeps
}

// executeRecompute runs a recompute epoch up to the commit of its tables.
// The graph it builds becomes the pipeline's, with its state.
//
// Tables listed in NewDataOnly commit only the output of the epoch's new
// data.
func (run *runner) executeRecompute(ctx context.Context, rec offsetRecord) (*dataflow.Result, []TableEvent, error) {
	// Compile against the source schemas at the end of the epoch: a
	// widened column (Int to Float) must be bound as widened, and the
	// stored values are rewritten through the new graph.
	bound := map[string]*row.Schema{}
	schemas := run.inputSchemas(rec.ends(), nil)
	prog, err := compile(ctx, run.def.p, func(ctx context.Context, source plan.Source) (*row.Schema, error) {
		schema, err := schemas(ctx, source)
		bound[source.Name()] = schema
		return schema, err
	}, run.meta)
	if err != nil {
		var unbound *plan.BindError
		if errors.As(err, &unbound) {
			return nil, nil, permanent(err)
		}
		return nil, nil, err
	}
	epoch, err := run.startRecompute(ctx, rec, prog)
	if err != nil {
		return nil, nil, err
	}
	epoch.bound = bound
	run.older = olderRows(prog, run.meta, epoch)
	defer func() {
		epoch.discard(ctx)
		if run.g != epoch.flow { // it failed before the graph was taken over
			if err := epoch.flow.Close(); err != nil {
				run.log.Warn("close the operator state of a failed recompute", "pipeline", run.def.name, "error", err)
			}
		}
	}()
	if err := epoch.open(ctx); err != nil {
		return nil, nil, err
	}
	switch {
	case epoch.partial && len(epoch.skips) > 0:
		err = epoch.runSkipping(ctx)
	case epoch.partial:
		err = epoch.runPartial(ctx)
	case len(rec.Recompute.NewDataOnly) > 0 || len(epoch.keeps) > 0:
		err = epoch.runNewDataApart(ctx)
	default:
		err = epoch.runPart(ctx, nil, epoch.sources(nil, fromTheStart))
	}
	if err != nil {
		return nil, nil, err
	}
	if err := run.hook(hookAfterExec, rec.Epoch); err != nil {
		return nil, nil, err
	}

	run.replaceGraph(epoch.flow)
	run.prog, run.lineage = prog, false
	tables, err := epoch.commit(ctx)
	if err != nil {
		return nil, nil, err
	}
	// A table counts as recomputed if the plan says so. The others gave
	// their stored rows again, or took in only the epoch's new data.
	for index := range tables {
		if name := tables[index].Name; epoch.redo[name] && !epoch.newDataOnly(name) {
			tables[index].Recomputed = true
			tables[index].RowsComputed = epoch.tables[index].rows.distinct()
		}
	}
	return epoch.graph.Result(), tables, nil
}

// startRecompute builds the graph of a recompute and gives the tables it
// can keep the state they were committed with.
func (run *runner) startRecompute(ctx context.Context, rec offsetRecord, prog *program) (*recomputing, error) {
	graph, err := run.buildGraph(prog)
	if err != nil {
		return nil, permanent(err)
	}
	epoch := &recomputing{rec: rec, prog: prog, own: owners(graph)}
	epoch.redo = recomputedTables(graph, epoch.own, rec.Recompute)
	if skips := skipped(graph, rec.Recompute); len(skips) > 0 {
		// A kept table's first pass reads the tables above it as the
		// pipeline's last commit left them, which a table that has some
		// of this epoch already does not give.
		fresh, err := run.untouched(ctx, graph, run.epoch+1)
		if err != nil {
			return nil, errors.Join(err, graph.Close())
		}
		if !fresh {
			for name := range skips {
				epoch.redo[name] = true
			}
			run.recomputedAfterAll(rec.Recompute, "an earlier try of this epoch is in some tables already")
		}
	}
	if len(rec.Recompute.NewDataOnly) == 0 && len(epoch.redo) < len(graph.Tables()) && !slices.Contains(epoch.own, "?") {
		kept, touched, err := run.restoreKept(ctx, graph, epoch.own, epoch.redo)
		epoch.partial = kept
		if touched && !kept {
			// Some nodes may hold the state they were committed with, and
			// every one of them has to start empty now.
			err = errors.Join(err, graph.Close())
			if err == nil {
				graph, err = run.buildGraph(prog)
			}
		}
		if err != nil {
			return nil, err
		}
	}
	if epoch.partial {
		epoch.skips = map[string]bool{}
		for name := range skipped(graph, rec.Recompute) {
			if !epoch.redo[name] {
				epoch.skips[name] = true
			}
		}
	} else {
		for name := range skipped(graph, rec.Recompute) {
			epoch.redo[name] = true
		}
		epoch.keeps = keptByPolicy(prog, run.meta, epoch.redo)
		run.recomputedAfterAll(rec.Recompute, "the saved operator state does not fit the new graph")
	}
	epoch.splitEpoch = &splitEpoch{run: run, epoch: rec.Epoch, flow: graph,
		recompute: func(name string) bool {
			if epoch.partial {
				return epoch.redo[name]
			}
			return !epoch.newDataOnly(name)
		}}
	if err := epoch.checkGivenRows(run.meta); err != nil {
		return nil, errors.Join(err, graph.Close())
	}
	return epoch, nil
}

// restoreKept restores the state of the tables that are not recomputed,
// which it finds by table and place. kept is false when it cannot tell
// which state is whose, or the state does not fit; every table is then
// recomputed. touched says that it may have restored some nodes.
func (run *runner) restoreKept(ctx context.Context, graph *dataflow.Graph, own []string, redo map[string]bool) (kept, touched bool, err error) {
	base := run.kept
	if base == nil {
		base = run.manifest
	}
	if base == nil {
		return false, false, nil
	}
	var jobs []restoreJob
	places := map[string]int{}
	for _, node := range graph.Nodes() {
		if !node.Stateful() {
			continue
		}
		table := own[node.ID()]
		place := places[table]
		places[table]++
		if table == "" || redo[table] {
			continue
		}
		index := slices.IndexFunc(base.Nodes, func(saved nodeManifest) bool {
			return saved.Table == table && saved.Seq == place && saved.Label == node.Label()
		})
		if index < 0 {
			return false, false, nil
		}
		jobs = append(jobs, restoreJob{id: node.ID(), nm: base.Nodes[index]})
	}
	if err := run.restoreNodes(ctx, graph, base.Epoch, jobs); err != nil {
		var misfit *restoreFailed
		if errors.As(err, &misfit) {
			return false, true, nil
		}
		return false, true, err
	}
	return true, true, nil
}

// runPartial runs a recompute that keeps some tables.
func (epoch *recomputing) runPartial(ctx context.Context) error {
	run := epoch.run
	keep := func(table string) bool { return !epoch.redo[table] }
	again := func(table string) bool { return epoch.redo[table] }

	// 1. The kept tables take in the epoch's new data.
	if fresh := epoch.sources(keep, theNewData); len(fresh) > 0 {
		if err := epoch.runPart(ctx, epoch.without(keep), fresh); err != nil {
			return err
		}
		run.keptRes = epoch.graph.Result()
	}

	// 2. The recomputed tables run from the beginning, on the history of
	// their sources and on the contents of the kept tables they read.
	history := epoch.sources(again, fromTheStart)
	for index, table := range epoch.flow.Tables() {
		if keep(table.Name()) && epoch.reads(again, table.ID()) {
			history = append(history, epoch.storedRows(epoch.tables[index]))
		}
	}
	return epoch.runPart(ctx, epoch.without(again), history)
}

// runSkipping runs a recompute that keeps tables below a recomputed one
// (the skips): their state stays, and they must not see the history again.
// So the recomputed tables run first over the history before the epoch,
// with the stored contents of the kept tables they read; then every table
// takes in the epoch's new data, the kept ones with the state they were
// committed with and the recomputed ones from where the first run left
// them. A kept table below a recomputed one thus gets that table's change
// over the new data, which on the columns it reads is the change the old
// definition would have given.
func (epoch *recomputing) runSkipping(ctx context.Context) error {
	again := func(table string) bool { return epoch.redo[table] }
	history := epoch.sources(again, beforeTheEpoch)
	var counted []dataflow.NodeID
	for index, table := range epoch.flow.Tables() {
		if again(table.Name()) {
			counted = append(counted, table.ID())
		} else if epoch.reads(again, table.ID()) {
			history = append(history, epoch.storedRows(epoch.tables[index]))
		}
	}
	if err := epoch.runPart(ctx, epoch.without(again), history); err != nil {
		return err
	}
	return epoch.runPart(ctx, nil, epoch.sources(nil, theNewData), counted...)
}

// skipped returns the tables of the graph that the plan keeps.
func skipped(graph *dataflow.Graph, plan *recomputePlan) map[string]bool {
	skips := map[string]bool{}
	for _, name := range plan.Keep {
		if graph.Table(name) != nil {
			skips[name] = true
		}
	}
	return skips
}

// recomputedAfterAll records that the tables the plan keeps are computed
// again, and why. Their rows come out the same.
func (run *runner) recomputedAfterAll(plan *recomputePlan, why string) {
	var changed []TableChange
	for index, decision := range run.decisions {
		if decision.Decision == DecisionKeep && slices.Contains(plan.Keep, decision.Table) {
			run.decisions[index].Decision = DecisionRecompute
			if decision.Action != ActionCheckOnly {
				run.decisions[index].Action = ActionRecompute
			}
			run.decisions[index].Reason = strings.TrimSuffix(decision.Reason, keptNote) + "; it is computed again all the same, because " + why
			changed = append(changed, run.decisions[index])
		}
	}
	run.emitDecisions(changed)
}

// runNewDataApart runs a recompute with tables that take in only the
// epoch's new data. Every table runs over the history and then over the new
// data, and those tables keep only what the second run gives. Their gates
// measure the rows that are stored in place of the first run's.
func (epoch *recomputing) runNewDataApart(ctx context.Context) error {
	var counted []dataflow.NodeID // the tables both runs count for
	for _, one := range epoch.tables {
		if !epoch.newDataOnly(one.node.Name()) {
			counted = append(counted, one.node.ID())
		}
	}
	epoch.history = true
	if err := epoch.runPart(ctx, nil, epoch.sources(nil, beforeTheEpoch)); err != nil {
		return err
	}
	epoch.history = false
	for _, one := range epoch.tables {
		if epoch.newDataOnly(one.node.Name()) {
			if err := epoch.run.measureStored(ctx, one.node); err != nil {
				return err
			}
		}
	}
	return epoch.runPart(ctx, nil, epoch.sources(nil, theNewData), counted...)
}

// The ranges of a source a recompute reads.
func fromTheStart(planned sourceRange) (from, upto []byte)   { return nil, planned.To }
func beforeTheEpoch(planned sourceRange) (from, upto []byte) { return nil, planned.From }
func theNewData(planned sourceRange) (from, upto []byte)     { return planned.From, planned.To }

// reads reports whether a node of the selected tables reads the node.
func (epoch *recomputing) reads(selected func(table string) bool, input dataflow.NodeID) bool {
	return slices.ContainsFunc(epoch.flow.Nodes(), func(node dataflow.Node) bool {
		return selected(epoch.own[node.ID()]) && slices.Contains(node.Inputs(), input)
	})
}

// without returns the nodes of the tables that are not selected.
func (epoch *recomputing) without(selected func(table string) bool) map[dataflow.NodeID]bool {
	others := map[dataflow.NodeID]bool{}
	for _, node := range epoch.flow.Nodes() {
		if table := epoch.own[node.ID()]; table != "" && !selected(table) {
			others[node.ID()] = true
		}
	}
	return others
}

// runPart runs the graph once over the inputs, in as many rounds as they
// have pieces, and stages what each table gains. The nodes in given do not
// run. A recompute is one such run or two; the rules of the tables in
// continued go on counting from the run before.
func (epoch *recomputing) runPart(ctx context.Context, given map[dataflow.NodeID]bool, inputs []partInput, continued ...dataflow.NodeID) error {
	readers := make([]*pieceReader, len(inputs))
	split := map[dataflow.NodeID]bool{}
	batches := map[dataflow.NodeID]any{}
	for index, input := range inputs {
		next, stop := iter.Pull2(input.pieces(ctx))
		reader := &pieceReader{next: next, stop: stop}
		defer reader.close()
		readers[index] = reader
		// Whether an input comes in pieces decides how the nodes below it
		// run, and one that does not is held to the first round. The only
		// way to tell is to look for a second piece.
		first, some, err := reader.take()
		if err != nil {
			return err
		}
		if !some {
			continue
		}
		second, more, err := reader.take()
		if err != nil {
			return err
		}
		if !more {
			batches[input.node] = first
			continue
		}
		split[input.node] = true
		reader.ahead = []any{first, second}
	}
	for _, one := range epoch.tables {
		one.muted = given[one.node.ID()] || (epoch.history && epoch.newDataOnly(one.node.Name()))
	}
	epoch.graph = epoch.flow.StartSplitGiven(split, given)
	epoch.graph.Continue(continued...)
	for index, input := range inputs {
		for split[input.node] {
			piece, more, err := readers[index].take()
			if err != nil {
				return err
			}
			if !more {
				break
			}
			batches[input.node] = piece
			readers[index].readAhead()
			if err := epoch.round(ctx, batches, false); err != nil {
				return err
			}
			clear(batches)
		}
	}
	return epoch.round(ctx, batches, true)
}

// partInput is a source or a kept table whose rows a run of the graph
// reads.
type partInput struct {
	node   dataflow.NodeID
	pieces func(ctx context.Context) iter.Seq2[any, error]
}

// pieceReader takes an input's pieces one at a time. It is for one goroutine.
type pieceReader struct {
	next  func() (any, error, bool)
	stop  func()
	ahead []any // pieces already read
	// reading gives the piece that is being read ahead, nil if none is.
	reading chan readPiece
}

type readPiece struct {
	piece any
	some  bool
	err   error
}

// readAhead starts to read the piece that the next take returns, unless one
// is there already. The input's own code then runs beside the caller, until
// the next take or close.
func (reader *pieceReader) readAhead() {
	if len(reader.ahead) > 0 || reader.reading != nil {
		return
	}
	reading := make(chan readPiece, 1)
	reader.reading = reading
	go func() {
		piece, err, some := reader.next()
		reading <- readPiece{piece: piece, some: some, err: err}
	}()
}

// close stops the input, once it is done with the piece it reads.
func (reader *pieceReader) close() {
	if reader.reading != nil {
		<-reader.reading
		reader.reading = nil
	}
	reader.stop()
}

func (reader *pieceReader) take() (piece any, some bool, err error) {
	if len(reader.ahead) > 0 {
		piece = reader.ahead[0]
		reader.ahead[0] = nil
		reader.ahead = reader.ahead[1:]
		return piece, true, nil
	}
	if reader.reading != nil {
		read := <-reader.reading
		reader.reading = nil
		return read.piece, read.some, read.err
	}
	piece, err, some = reader.next()
	return piece, some, err
}

// sources returns the sources that the selected tables read (nil selects
// all of them) and that have something in the range.
func (epoch *recomputing) sources(selected func(table string) bool, rangeOf func(sourceRange) (from, upto []byte)) []partInput {
	var inputs []partInput
	for _, source := range epoch.flow.Sources() {
		planned, found := epoch.rec.Sources[source.Name()]
		if !found || (selected != nil && !epoch.reads(selected, source.ID())) {
			continue
		}
		from, upto := rangeOf(planned)
		if bytes.Equal(from, upto) {
			continue
		}
		inputs = append(inputs, partInput{node: source.ID(), pieces: func(ctx context.Context) iter.Seq2[any, error] {
			return epoch.sourcePieces(ctx, source, from, upto)
		}})
	}
	return inputs
}

// sourcePieces reads a range of a source. A range that ends before the
// epoch does can have an older schema than the graph was compiled for, and
// its rows are then given as the graph reads them.
func (epoch *recomputing) sourcePieces(ctx context.Context, source dataflow.Source, from, upto []byte) iter.Seq2[any, error] {
	return func(yield func(any, error) bool) {
		bound := epoch.bound[source.Name()]
		for piece, err := range epoch.run.pieces(ctx, source, from, upto) {
			if err != nil && from == nil && errors.Is(err, storage.ErrNotExist) {
				err = permanent(fmt.Errorf("recompute (%s): source %s cannot replay its history: %w; "+
					"set the table property %s = '%s' on the changed tables to apply their new definition to new data only, or run a full refresh",
					epoch.rec.Recompute, source.Name(), err, plan.RefreshPolicyProperty, plan.RefreshNewDataOnly))
			}
			if batch, dynamic := piece.(dataflow.RowBatch); dynamic && err == nil {
				piece = grown(batch, bound)
			}
			if !yield(piece, err) {
				return
			}
		}
	}
}

// grown returns the rows of an older schema as rows of the one it grew
// into: a column that was added is NULL in them, and the whole numbers of a
// column that became Float are floats. So a row has one form whenever it
// was read, and is taken out again by the same form. Each row is still the
// record it was read from, so it keeps its origin. When bound is not a
// later form of the batch's schema the batch is returned as it is, for the
// graph to refuse (ErrSchemaChanged).
func grown(batch dataflow.RowBatch, bound *row.Schema) dataflow.RowBatch {
	if batch.Schema == nil || bound == nil {
		return batch
	}
	changes := row.Diff(batch.Schema, bound)
	if len(changes) == 0 || row.MaxImpact(changes) >= row.ImpactBreaking {
		return batch
	}
	// The source may keep the rows it gave, so they are not changed here.
	floats := bound.FloatColumns()
	rows := make(zset.Batch[row.Row], len(batch.Rows))
	var builder row.Builder
	for index, change := range batch.Rows {
		change.Row, _ = row.WidenInts(&builder, change.Row, floats)
		rows[index] = change
	}
	return dataflow.RowBatch{Schema: bound, Rows: rows, Origins: batch.Origins}
}

// storedRows reads what a kept table holds after this epoch, the epoch's
// change to it included, though nothing of it is committed yet.
func (epoch *recomputing) storedRows(kept *splitTable) partInput {
	return partInput{node: kept.node.ID(), pieces: func(ctx context.Context) iter.Seq2[any, error] {
		return func(yield func(any, error) bool) {
			stopped := false
			name := kept.node.Name()
			err := guard("table "+name+": read", func() error {
				return kept.rows.contents(ctx, recomputeChunk, func(schema *row.Schema, rows zset.Batch[row.Row]) error {
					if !yield(dataflow.RowBatch{Schema: schema, Rows: rows}, nil) {
						stopped = true
						return errPiecesStopped
					}
					return nil
				})
			})
			if err != nil && !stopped {
				yield(nil, fmt.Errorf("recompute: read table %s: %w", name, err))
			}
		}
	}}
}

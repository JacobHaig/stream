package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// Superseding a half-committed epoch.
//
// An epoch can stop after some of its tables committed and before its
// commit record. The next start runs it again: the tables that have it
// skip it, the others catch up, and nothing is written twice.
//
// That holds only while the pipeline still means what it meant when the
// epoch was planned. After a change of definition, a table that skips the
// epoch would keep rows of a definition that is gone while the checkpoints
// name the new one. So the offset log records which definition planned an
// epoch, and one planned under another definition is never run again. The
// next epoch number supersedes it. It covers the same input from the last
// committed epoch on, and takes back what the superseded epoch left:
//
//   - A table that is recomputed commits the difference with what it
//     holds, which already counts what was left.
//   - Every other table commits its change plus its leftover: what it held
//     at the last committed epoch, minus what it holds now. A table that
//     would write the same rows again writes nothing, so a reader of its
//     change feed sees no retraction.
//   - An extra sink that missed the superseded epoch of its table is given
//     it first (settleSinks), so that the change above fits it too.
//
// All of it is computed from epoch numbers, not from what the table holds
// at the moment, so a crash while superseding repeats the same change.

// definition is a digest of the tables the program computes, "" for a
// typed pipeline, whose definition the engine cannot read.
func (p *program) definition() string {
	if !p.dynamic {
		return ""
	}
	digest := sha256.New()
	for _, info := range p.tables {
		fmt.Fprintf(digest, "%q %s\n", info.Name, info.Fingerprint)
	}
	if p.backfill != nil {
		// A backfill keeps the tables' fingerprints, so its key is what
		// sets its epochs apart from the pipeline's own.
		fmt.Fprintf(digest, "backfill %q\n", p.backfill.Key)
	}
	return hex.EncodeToString(digest.Sum(nil))
}

// leftover is the change that takes a stored table from what it holds
// before epoch back to what it held at the last committed epoch. It is
// empty unless epoch supersedes one that the table had committed.
func (run *runner) leftover(ctx context.Context, writer tableWriter, location, name string, epoch uint64) (dataflow.RowBatch, error) {
	var none dataflow.RowBatch
	if epoch <= run.epoch+1 || writer == nil {
		return none, nil
	}
	last, found, err := writer.LastEpoch(ctx)
	if err != nil {
		return none, fmt.Errorf("table %s: %w", name, err)
	}
	if !found || last <= run.epoch {
		return none, nil
	}
	return run.between(ctx, location, name, epoch-1, run.epoch)
}

// between is the change of a stored table from what this pipeline's epoch
// from left in it to what its epoch upto left.
func (run *runner) between(ctx context.Context, location, name string, from, upto uint64) (dataflow.RowBatch, error) {
	var change dataflow.RowBatch
	_, old, err := run.e.cfg.tables.snapshotAt(ctx, location, run.def.name, name, from)
	if err != nil {
		return change, fmt.Errorf("read table %s at epoch %d: %w", name, from, err)
	}
	schema, rows, err := run.e.cfg.tables.snapshotAt(ctx, location, run.def.name, name, upto)
	if err != nil {
		return change, fmt.Errorf("read table %s at epoch %d: %w", name, upto, err)
	}
	return dataflow.RowBatch{Schema: schema, Rows: difference(rows, old)}, nil
}

// withLeftover returns the change of table in epoch with its leftover.
func (run *runner) withLeftover(ctx context.Context, table dataflow.Table, epoch uint64, change dataflow.RowBatch) (dataflow.RowBatch, error) {
	left, err := run.leftover(ctx, run.writers[table.Name()], table.Location(), table.Name(), epoch)
	if err != nil || len(left.Rows) == 0 {
		return change, err
	}
	if change.Schema == nil {
		change.Schema = left.Schema
	}
	change.Rows = zset.Consolidate(zset.Concat(change.Rows, left.Rows))
	return change, nil
}

// withLeftovers is withLeftover for the output of an ordinary epoch: it
// returns the function that gives each table's change.
func (run *runner) withLeftovers(ctx context.Context, epoch uint64, res *dataflow.Result) (func(dataflow.Table) any, error) {
	output := func(table dataflow.Table) any { return res.Output(table.ID()) }
	if epoch <= run.epoch+1 || !run.prog.dynamic {
		return output, nil
	}
	changes := map[string]dataflow.RowBatch{}
	for _, table := range run.g.Tables() {
		change, err := rowsOf(res, table)
		if err != nil {
			return nil, err
		}
		if changes[table.Name()], err = run.withLeftover(ctx, table, epoch, change); err != nil {
			return nil, err
		}
	}
	return func(table dataflow.Table) any { return changes[table.Name()] }, nil
}

// fitStored returns the change with the stored table's schema when the
// change takes back rows with more columns than its own schema has: the
// superseded definition added a column, and the one that runs now does not
// have it. A change that does not follow from the stored schema is left as
// it is, and the table refuses it.
func (run *runner) fitStored(ctx context.Context, location, name string, epoch uint64, change dataflow.RowBatch) (dataflow.RowBatch, error) {
	if epoch <= run.epoch+1 || change.Schema == nil || !slices.ContainsFunc(change.Rows, func(one zset.Change[row.Row]) bool {
		return one.Row.Len() > change.Schema.Len()
	}) {
		return change, nil
	}
	stored, _, err := run.e.cfg.tables.snapshotAt(ctx, location, run.def.name, name, epoch-1)
	if err != nil {
		return change, fmt.Errorf("read table %s at epoch %d: %w", name, epoch-1, err)
	}
	if row.MaxImpact(row.Diff(change.Schema, stored)) < row.ImpactBreaking {
		change.Schema = stored
	}
	return change, nil
}

// settleSinks gives every extra sink the superseded epochs that its table
// committed. A sink commits after its table, so a crash can come between
// the two. Commits are idempotent by epoch: a sink that has the epoch
// ignores it. It runs at start, with the writers open.
func (run *runner) settleSinks(ctx context.Context) error {
	ctx = run.group().Ordered(ctx)
	for _, table := range run.g.Tables() {
		if len(table.Sinks()) == 0 {
			continue
		}
		for epoch := run.epoch + 1; epoch <= run.superseded; epoch++ {
			change, err := run.between(ctx, table.Location(), table.Name(), epoch-1, epoch)
			if err != nil {
				return err
			}
			if len(change.Rows) == 0 {
				continue
			}
			for _, sink := range table.Sinks() {
				if err := guard("sink "+sink.Name()+": commit", func() error { return sink.Commit(ctx, epoch, change) }); err != nil {
					return fmt.Errorf("table %s: sink %s: commit epoch %d: %w", table.Name(), sink.Name(), epoch, err)
				}
			}
		}
	}
	return nil
}

// rowsOf is the rows a table of a dynamic graph produced. A table with no
// output at all produced nothing, which is the empty batch; a table whose
// output is of another kind means this graph was built for another sort of
// pipeline, and reading the empty batch out of it would write the table
// empty without a word. No graph does that today.
func rowsOf(res *dataflow.Result, table dataflow.Table) (dataflow.RowBatch, error) {
	out := res.Output(table.ID())
	batch, ok := out.(dataflow.RowBatch)
	if out != nil && !ok {
		return batch, permanent(fmt.Errorf("table %s: the graph produced %T, not rows", table.Name(), out))
	}
	return batch, nil
}

// difference returns the consolidated change from stored to c (both
// consolidated): c minus stored.
func difference(c, stored zset.Batch[row.Row]) zset.Batch[row.Row] {
	all := make(zset.Batch[row.Row], 0, len(c)+len(stored))
	all = append(all, c...)
	for _, s := range stored {
		all = append(all, zset.Change[row.Row]{Row: s.Row, Weight: -s.Weight})
	}
	return zset.Consolidate(all)
}

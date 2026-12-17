package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/internal/memstat"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/zset"
)

// tableMeta is what the checkpoints remember about a dynamic table: the
// definition it was last committed with and its schema. Every commit record
// carries it for every dynamic table, so it survives checkpoint retention.
type tableMeta struct {
	Fingerprint string      `json:"fingerprint,omitempty"`
	Definition  string      `json:"definition,omitempty"`
	Schema      *row.Schema `json:"schema,omitempty"`
}

// recomputePlan marks an epoch as a recompute by difference in the offset
// log, so a replay after a crash does the same.
type recomputePlan struct {
	// Reasons maps what caused the recompute (a table, or "source <name>")
	// to the reason.
	Reasons map[string]string `json:"reasons"`
	// NewDataOnly are tables whose new definition applies to new data
	// only (refresh_policy = 'new_data_only'): they get the new rows of the
	// epoch, not a recomputed history.
	NewDataOnly []string `json:"new_data_only,omitempty"`
}

func (p *recomputePlan) String() string {
	var parts []string
	for _, k := range slices.Sorted(maps.Keys(p.Reasons)) {
		parts = append(parts, k+": "+p.Reasons[k])
	}
	return strings.Join(parts, "; ")
}

// Decision is what the engine does with a dynamic table when a pipeline
// starts, after comparing its definition and schema with the stored ones.
type Decision string

// The decisions.
const (
	// DecisionNew: the pipeline has no committed epoch yet.
	DecisionNew Decision = "new"
	// DecisionUnchanged: same definition and schema.
	DecisionUnchanged Decision = "unchanged"
	// DecisionSchemaGrew: columns were appended; stored rows stay valid.
	DecisionSchemaGrew Decision = "schema_grew"
	// DecisionRecompute: the table is recomputed and only the difference
	// with its stored contents is written.
	DecisionRecompute Decision = "recompute"
	// DecisionNewDataOnly: the definition changed and the table's
	// refresh_policy is new_data_only: the new definition applies to new
	// data only.
	DecisionNewDataOnly Decision = "new_data_only"
	// DecisionBreaking: a column was renamed, dropped or narrowed. The
	// pipeline fails until it gets a full refresh.
	DecisionBreaking Decision = "breaking"
	// DecisionFullRefresh: the table was dropped and is rebuilt from the
	// beginning of its sources by a full refresh, requested for its
	// pipeline or for an upstream pipeline (the reason says which).
	DecisionFullRefresh Decision = "full_refresh"
)

// TableChange is the decision for one table, with its reason.
type TableChange struct {
	Table    string
	Decision Decision
	Reason   string
}

// decide compares the compiled tables of a dynamic pipeline with the stored
// metadata (plan §3). committed says whether the pipeline has committed an
// epoch. It returns one decision per table, the recompute to plan (nil if
// none), and an error naming every breaking change.
func decide(prog *program, stored map[string]tableMeta, committed bool) ([]TableChange, *recomputePlan, error) {
	var out []TableChange
	rc := &recomputePlan{Reasons: map[string]string{}}
	var breaking []string
	for _, t := range prog.tables {
		policy := plan.RefreshPolicy(t.Properties[plan.RefreshPolicyProperty])
		d := decideTable(t, stored, committed, policy, changedInputs(prog, stored, t))
		if d.Decision == DecisionRecompute {
			d.Reason += lookupNote(t)
		}
		out = append(out, d)
		switch d.Decision {
		case DecisionRecompute:
			rc.Reasons[t.Name] = d.Reason
		case DecisionNewDataOnly:
			rc.NewDataOnly = append(rc.NewDataOnly, t.Name)
		case DecisionBreaking:
			breaking = append(breaking, fmt.Sprintf("table %s: %s", t.Name, d.Reason))
		}
	}
	if committed {
		for _, name := range slices.Sorted(maps.Keys(stored)) {
			if prog.table(name) == nil {
				out = append(out, TableChange{name, DecisionRecompute, "table removed from the pipeline; its stored data is left in place"})
				rc.Reasons[name] = "table removed"
			}
		}
	}
	if len(breaking) > 0 {
		return out, nil, permanent(fmt.Errorf("full refresh needed: %s", strings.Join(breaking, "; ")))
	}
	if len(rc.Reasons) == 0 {
		// Only new_data_only changes (or none): the old state is kept.
		return out, nil, nil
	}
	return out, rc, nil
}

// changedInputs returns the inputs of t that changed since the stored
// commit: the pipeline tables whose fingerprint differs from the stored
// one (or that are new). When none did, t's fingerprint changed through a
// source it reads (a source's name or options are in it), so the sources
// are named.
func changedInputs(prog *program, stored map[string]tableMeta, t *plan.TableInfo) []string {
	var tables, sources []string
	for _, in := range t.Inputs {
		u := prog.table(in)
		if u == nil {
			sources = append(sources, in)
			continue
		}
		if m, ok := stored[in]; !ok || m.Fingerprint != u.Fingerprint {
			tables = append(tables, in)
		}
	}
	if len(tables) > 0 {
		return tables
	}
	return sources
}

func decideTable(t *plan.TableInfo, stored map[string]tableMeta, committed bool, policy plan.RefreshPolicy, changed []string) TableChange {
	d := TableChange{Table: t.Name}
	if !committed {
		d.Decision, d.Reason = DecisionNew, "first run"
		return d
	}
	m, ok := stored[t.Name]
	if !ok {
		if policy == plan.RefreshNewDataOnly {
			d.Decision, d.Reason = DecisionNewDataOnly, "new table; refresh_policy = new_data_only, so it starts with new data only"
			return d
		}
		d.Decision, d.Reason = DecisionRecompute, "new table: computed from the history of its inputs"
		return d
	}

	changes, impact := schemaChanges(m.Schema, t.Schema, m.Definition == t.Definition)
	if impact == row.ImpactBreaking {
		d.Decision, d.Reason = DecisionBreaking, describeChanges(changes)
		return d
	}
	if impact == row.ImpactWiden {
		d.Decision, d.Reason = DecisionRecompute, describeChanges(changes)
		return d
	}
	if m.Fingerprint != t.Fingerprint {
		why := "definition changed"
		if m.Definition == t.Definition {
			why = fmt.Sprintf("an input changed (%s)", strings.Join(changed, ", "))
		}
		if policy == plan.RefreshNewDataOnly {
			d.Decision, d.Reason = DecisionNewDataOnly, why+"; refresh_policy = new_data_only: the new definition applies to new data only"
			return d
		}
		d.Decision, d.Reason = DecisionRecompute, why
		return d
	}
	if impact == row.ImpactAppend {
		d.Decision, d.Reason = DecisionSchemaGrew, describeChanges(changes)
		return d
	}
	d.Decision, d.Reason = DecisionUnchanged, "same definition and schema"
	return d
}

// lookupNote is added to the reason of a recompute of a table with a
// lookup join: the recompute joins every left row with the right side as
// it is now, as a full refresh would, so rows it output earlier (joined
// with an older right side) may change.
func lookupNote(t *plan.TableInfo) string {
	if t == nil || !hasLookup(t.Explain) {
		return ""
	}
	return "; lookup join rows use the current right side; earlier output may change"
}

func hasLookup(x *plan.Explain) bool {
	if x == nil {
		return false
	}
	if x.Op == "join" && strings.Contains(x.Detail, " LOOKUP JOIN") {
		return true
	}
	return slices.ContainsFunc(x.Children, hasLookup)
}

// schemaChanges compares a stored schema with a current one. When the
// definition is the same, a current schema that is an older form of the
// stored one is not a change: the stored table grew at run time (a star
// picked up a new source column) and the compiler saw an older sample of
// the source. When the definition changed, a missing column is a real drop.
func schemaChanges(stored, current *row.Schema, sameDefinition bool) ([]row.Change, row.Impact) {
	if stored == nil || current == nil {
		return nil, 0
	}
	changes := row.Diff(stored, current)
	impact := row.MaxImpact(changes)
	if impact > row.ImpactAppend && sameDefinition {
		if back := row.Diff(current, stored); row.MaxImpact(back) <= row.ImpactWiden && onlyGrowth(back) {
			return nil, 0
		}
	}
	return changes, impact
}

// onlyGrowth reports whether every change appends or widens a column.
func onlyGrowth(changes []row.Change) bool {
	for _, c := range changes {
		if c.Impact != row.ImpactAppend && c.Impact != row.ImpactWiden {
			return false
		}
	}
	return true
}

func describeChanges(changes []row.Change) string {
	parts := make([]string, len(changes))
	for i, c := range changes {
		parts[i] = c.String()
	}
	return strings.Join(parts, ", ")
}

// schemaSource is implemented by dynamic sources that know their schema at
// an offset and the schema changes of an epoch (files.RowsSource and
// table.RowsSource).
type schemaSource interface {
	SchemaAt(ctx context.Context, at []byte) (*row.Schema, error)
	SchemaChanges(ctx context.Context, from, to []byte) ([]row.Change, error)
}

// sourceSchemas returns the schema function for compiling a dynamic
// pipeline: a source is bound against its schema at the committed offset,
// so that the compiled tables describe the data the stored tables hold;
// columns that arrive later are picked up at run time.
func sourceSchemas(offsets map[string][]byte) sourceSchemaFunc {
	return func(ctx context.Context, src plan.Source) (*row.Schema, error) {
		if off := offsets[src.Name()]; off != nil {
			if s, ok := src.(schemaSource); ok {
				sch, err := s.SchemaAt(ctx, off)
				if err != nil {
					return nil, err
				}
				if sch != nil {
					return sch, nil
				}
			}
		}
		return src.Schema(ctx)
	}
}

// sourceSchemaEvents reports the schema changes of the planned epoch for
// every dynamic source, and returns the widenings and breaking changes.
func (r *runner) sourceSchemaEvents(ctx context.Context, rec offsetRecord) (widen, breaking map[string]string, err error) {
	for _, src := range r.g.Sources() {
		s, ok := src.Origin().(schemaSource)
		rng, planned := rec.Sources[src.Name()]
		if !ok || !planned || bytes.Equal(rng.From, rng.To) {
			continue
		}
		var changes []row.Change
		if err := guard("source "+src.Name()+": schema changes", func() (err error) {
			changes, err = s.SchemaChanges(ctx, rng.From, rng.To)
			return err
		}); err != nil {
			return nil, nil, err
		}
		if rng.From == nil {
			var sch *row.Schema
			if err := guard("source "+src.Name()+": schema", func() (err error) {
				sch, err = s.SchemaAt(ctx, rng.To)
				return err
			}); err != nil {
				return nil, nil, err
			}
			r.ev.emit(Event{Type: EventSchemaChanged, Epoch: rec.Epoch, Source: src.Name(),
				Schema: sch.String(), Message: "initial schema"})
			continue
		}
		if len(changes) == 0 {
			continue
		}
		r.ev.emit(Event{Type: EventSchemaChanged, Epoch: rec.Epoch, Source: src.Name(),
			Changes: changeStrings(changes), Message: describeChanges(changes)})
		switch row.MaxImpact(changes) {
		case row.ImpactWiden:
			if widen == nil {
				widen = map[string]string{}
			}
			widen["source "+src.Name()] = describeChanges(changes)
		case row.ImpactBreaking:
			if breaking == nil {
				breaking = map[string]string{}
			}
			breaking["source "+src.Name()] = describeChanges(changes)
		}
	}
	return widen, breaking, nil
}

func changeStrings(changes []row.Change) []string {
	out := make([]string, len(changes))
	for i, c := range changes {
		out[i] = c.String()
	}
	return out
}

// tableSchemaEvent reports a change of a dynamic table's schema between its
// last commit and this epoch; the first commit reports the initial schema.
// It returns the changes (nil for the first commit).
func (r *runner) tableSchemaEvent(epoch uint64, name string, old, cur *row.Schema) []row.Change {
	if cur == nil {
		return nil
	}
	if old == nil {
		r.ev.emit(Event{Type: EventSchemaChanged, Epoch: epoch, Table: name, Schema: cur.String(), Message: "initial schema"})
		return nil
	}
	changes := row.Diff(old, cur)
	if len(changes) == 0 {
		return nil
	}
	r.ev.emit(Event{Type: EventSchemaChanged, Epoch: epoch, Table: name, Schema: cur.String(),
		Changes: changeStrings(changes), Message: describeChanges(changes)})
	return changes
}

// updateDecisions makes the decisions of an update (Engine.RunPipeline)
// that continues from the graph in memory: the definitions and schemas are
// those the last epoch committed, so every table is unchanged. A column that arrives in the update makes its tables
// schema_grew (grewAtRunTime), a widening makes them recompute (widened).
func (r *runner) updateDecisions() {
	if !r.prog.dynamic {
		if ds, err := r.typedDecisions(false); err == nil {
			r.decisions = ds
			r.emitDecisions(ds)
		}
		return
	}
	ds := make([]TableChange, 0, len(r.prog.tables))
	for _, t := range r.prog.tables {
		ds = append(ds, TableChange{t.Name, DecisionUnchanged, "same definition and schema"})
	}
	r.decisions = ds
	r.emitDecisions(ds)
}

// typedDecisions returns the decisions of a typed pipeline's tables: new
// (first run) or unchanged. Typed pipelines have no schema evolution.
func (r *runner) typedDecisions(first bool) ([]TableChange, error) {
	sh, err := shapeOf(r.def.p)
	if err != nil {
		return nil, permanent(err)
	}
	d := TableChange{Decision: DecisionUnchanged, Reason: "same definition"}
	if first {
		d.Decision, d.Reason = DecisionNew, "first run"
	}
	ds := make([]TableChange, 0, len(sh.tables))
	for _, t := range sh.tables {
		d.Table = t.name
		ds = append(ds, d)
	}
	return ds, nil
}

// grewAtRunTime updates the decisions of the tables whose schema grew while
// epoch ran: a source got a new column after the pipeline was compiled, so
// the table was decided unchanged (or new, and an earlier epoch of the run
// created it) but its schema changed. The decision becomes schema_grew, in
// the epoch's events and in the Status.
func (r *runner) grewAtRunTime(epoch uint64, grew map[string][]row.Change) {
	var ds []TableChange
	for i, d := range r.decisions {
		changes := grew[d.Table]
		if len(changes) == 0 || (d.Decision != DecisionUnchanged && d.Decision != DecisionNew) {
			continue
		}
		r.decisions[i] = TableChange{d.Table, DecisionSchemaGrew, describeUpstream(changes)}
		ds = append(ds, r.decisions[i])
	}
	for _, d := range ds {
		r.ev.emit(Event{Type: EventTableDecision, Epoch: epoch, Table: d.Table, Decision: d.Decision, Message: d.Reason})
	}
	r.e.setStatus(r.def, func(s *Status) {
		for _, d := range ds {
			if i := slices.IndexFunc(s.Tables, func(ts TableStatus) bool { return ts.Name == d.Table }); i >= 0 {
				s.Tables[i].Decision, s.Tables[i].Reason = d.Decision, d.Reason
			}
		}
	})
}

// describeUpstream describes schema changes that came from an input of a
// table, as in "column seq added upstream".
func describeUpstream(changes []row.Change) string {
	parts := make([]string, len(changes))
	for i, c := range changes {
		if c.Op == row.AddColumn {
			parts[i] = fmt.Sprintf("column %s added upstream", c.Column)
		} else {
			parts[i] = c.String() + " upstream"
		}
	}
	return strings.Join(parts, ", ")
}

// executeRecompute runs a recompute by difference: a fresh graph reads every
// source from the beginning up to the planned end offsets, which gives the
// full new contents of every table under the current definitions. Each
// table then commits only the difference with its stored contents (nothing
// when they are equal), as a normal idempotent epoch. Tables listed in
// NewDataOnly commit only the output of the new data of the epoch. The
// fresh graph's state becomes the pipeline's state.
func (r *runner) executeRecompute(ctx context.Context, rec offsetRecord, attempt int) (*dataflow.Result, []TableEvent, error) {
	epoch := rec.Epoch
	// Compile against the source schemas at the end of the epoch: a
	// widened column (Int to Float) must be bound as widened, and the
	// stored values are rewritten through the new graph.
	prog, err := compile(ctx, r.def.p, r.inputSchemas(rec.ends(), nil), r.meta)
	if err != nil {
		var be *plan.BindError
		if errors.As(err, &be) {
			return nil, nil, permanent(err)
		}
		return nil, nil, err
	}
	graph, err := r.buildGraph(prog)
	if err != nil {
		return nil, nil, permanent(err)
	}
	read := func(src dataflow.Source, from, to []byte) (any, error) {
		var b any
		var alloc memstat.Counter
		alloc.Start()
		timer := dataflow.StartTimer()
		err := guard("source "+src.Name()+": read", func() (err error) {
			b, err = src.Read(r.ingestion[src.Name()].Context(ctx), from, to)
			return err
		})
		took := timer.Elapsed()
		bytes, objects := alloc.Since()
		r.clock.add("read", took, bytes, objects)
		if err == nil {
			r.readStat(src, from, to, b, took)
		}
		if err != nil && from == nil && errors.Is(err, storage.ErrNotExist) {
			return nil, permanent(fmt.Errorf("recompute (%s): source %s cannot replay its history: %w; "+
				"set the table property %s = '%s' on the changed tables to apply their new definition to new data only, or run a full refresh",
				rec.Recompute, src.Name(), err, plan.RefreshPolicyProperty, plan.RefreshNewDataOnly))
		}
		return b, err
	}
	exec := func(rangeOf func(sourceRange) (from, to []byte), newDataOnly []string) (*dataflow.Result, error) {
		batches := map[dataflow.NodeID]any{}
		for _, src := range graph.Sources() {
			rng, ok := rec.Sources[src.Name()]
			if !ok {
				continue
			}
			from, to := rangeOf(rng)
			if bytes.Equal(from, to) {
				continue
			}
			b, err := read(src, from, to)
			if err != nil {
				return nil, err
			}
			batches[src.ID()] = b
		}
		if len(newDataOnly) > 0 {
			return graph.ContinueRecompute(ctx, batches, nil, newDataOnly)
		}
		return graph.Exec(ctx, batches)
	}

	if len(rec.Recompute.NewDataOnly) == 0 {
		if res, tables, ok, err := r.recomputePart(ctx, rec, prog, graph, read); ok || err != nil {
			return res, tables, err
		}
	}

	// contents[t] is the full new contents; fresh[t] the output of the new
	// data only (split mode).
	var res *dataflow.Result
	contents := map[string]dataflow.RowBatch{}
	fresh := map[string]dataflow.RowBatch{}
	if len(rec.Recompute.NewDataOnly) == 0 {
		res, err = exec(func(s sourceRange) ([]byte, []byte) { return nil, s.To }, nil)
		if err != nil {
			return nil, nil, err
		}
		for _, t := range graph.Tables() {
			output, err := rowsOf(res, t)
			if err != nil {
				return nil, nil, err
			}
			contents[t.Name()] = dataflow.RowBatch{Schema: output.Schema, Rows: zset.Consolidate(output.Rows)}
		}
	} else {
		hist, err := exec(func(s sourceRange) ([]byte, []byte) { return nil, s.From }, nil)
		if err != nil {
			return nil, nil, err
		}
		res, err = exec(func(s sourceRange) ([]byte, []byte) { return s.From, s.To }, rec.Recompute.NewDataOnly)
		if err != nil {
			return nil, nil, err
		}
		for _, t := range graph.Tables() {
			historyRows, err := rowsOf(hist, t)
			if err != nil {
				return nil, nil, err
			}
			newRows, err := rowsOf(res, t)
			if err != nil {
				return nil, nil, err
			}
			sch := newRows.Schema
			if sch == nil {
				sch = historyRows.Schema
			}
			contents[t.Name()] = dataflow.RowBatch{Schema: sch, Rows: zset.Consolidate(zset.Concat(historyRows.Rows, newRows.Rows))}
			fresh[t.Name()] = dataflow.RowBatch{Schema: sch, Rows: zset.Consolidate(newRows.Rows)}
		}
	}
	if err := r.hook(hookAfterExec, epoch); err != nil {
		return nil, nil, err
	}

	// Diff each table with what is stored, and commit the difference.
	deltas := map[string]dataflow.RowBatch{}
	computed := map[string]int{}
	for _, t := range graph.Tables() {
		c := contents[t.Name()]
		computed[t.Name()] = len(c.Rows)
		if slices.Contains(rec.Recompute.NewDataOnly, t.Name()) {
			delta, err := r.newDataOnlyDelta(ctx, t, fresh[t.Name()])
			if err != nil {
				return nil, nil, err
			}
			deltas[t.Name()] = delta
			continue
		}
		var stored zset.Batch[row.Row]
		if err := guard("table "+t.Name()+": snapshot", func() (err error) {
			_, stored, err = r.e.cfg.tables.snapshot(ctx, t.Location())
			return err
		}); err != nil {
			return nil, nil, fmt.Errorf("recompute: read table %s: %w", t.Name(), err)
		}
		diff := zset.Consolidate(zset.Concat(c.Rows, zset.Negate(stored)))
		deltas[t.Name()] = dataflow.RowBatch{Schema: c.Schema, Rows: diff}
	}
	r.g, r.prog, r.lineage = graph, prog, false
	// Every table of this path ran from the beginning of its sources, so
	// every quarantine table is rebuilt with its table.
	r.recomputing = map[string]bool{}
	for _, rebuilt := range graph.Tables() {
		r.recomputing[rebuilt.Name()] = !slices.Contains(rec.Recompute.NewDataOnly, rebuilt.Name())
	}
	tables, err := r.commitTables(ctx, epoch, func(t dataflow.Table) any { return deltas[t.Name()] })
	if err != nil {
		return nil, nil, err
	}
	// Every table ran from the beginning, but only those that the plan
	// recomputes (and their downstream) count as recomputed. The others
	// gave their stored rows again, and a new_data_only table wrote only
	// the epoch's new data.
	redo := recomputedTables(graph, owners(graph), rec.Recompute)
	for i := range tables {
		if redo[tables[i].Name] && !slices.Contains(rec.Recompute.NewDataOnly, tables[i].Name) {
			tables[i].Recomputed = true
			tables[i].RowsComputed = computed[tables[i].Name]
		}
	}
	return res, tables, nil
}

// newDataOnlyDelta is what a table with refresh_policy = new_data_only
// commits in a recompute: the epoch's new data, which it keeps on top of
// its stored rows.
//
// A crash can leave the table ahead of the pipeline: it committed an epoch
// that was planned and never finished, and that this recompute supersedes
// under a later number. Those rows are the same new data, written under the
// old definition, and the policy keeps them. So the delta is what the table
// must change to hold its rows as of the pipeline's last committed epoch
// plus the new data: fresh + at - now, where at is what it held then and
// now is what it holds. With no crash the two are equal and the delta is
// fresh, as it was before.
func (runner *runner) newDataOnlyDelta(ctx context.Context, table dataflow.Table, fresh dataflow.RowBatch) (dataflow.RowBatch, error) {
	ahead, err := runner.tableAhead(ctx, table.Name())
	if err != nil || !ahead {
		return fresh, err
	}
	_, heldThen, err := runner.e.cfg.tables.snapshotAt(ctx, table.Location(), runner.def.name, table.Name(), runner.epoch)
	if err != nil {
		return fresh, fmt.Errorf("recompute: read table %s at epoch %d: %w", table.Name(), runner.epoch, err)
	}
	_, now, err := runner.e.cfg.tables.snapshot(ctx, table.Location())
	if err != nil {
		return fresh, fmt.Errorf("recompute: read table %s: %w", table.Name(), err)
	}
	rows := zset.Consolidate(zset.Concat(fresh.Rows, heldThen, zset.Negate(now)))
	return dataflow.RowBatch{Schema: fresh.Schema, Rows: rows}, nil
}

// tableAhead reports whether the table committed an epoch past the
// pipeline's last committed one, which a crash between a table commit and
// the commit record leaves behind.
func (runner *runner) tableAhead(ctx context.Context, name string) (bool, error) {
	writer, ok := runner.writers[name]
	if !ok {
		return false, nil
	}
	last, has, err := writer.LastEpoch(ctx)
	if err != nil {
		return false, fmt.Errorf("table %s: %w", name, err)
	}
	return has && last > runner.epoch, nil
}

// recomputePart is a recompute that leaves alone the tables it does not
// need to recompute: those whose definition is unchanged and whose inputs
// are not recomputed. They keep their state and process the epoch's new
// data as in a normal epoch; their sources are not read from the
// beginning. The recomputed tables run from the beginning of their
// sources, with the stored contents of the kept tables they read as input.
// It returns ok false, having done nothing, when it cannot tell which
// state belongs to which table (the full recompute then runs).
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

func (r *runner) recomputePart(ctx context.Context, rec offsetRecord, prog *program, g *dataflow.Graph,
	read func(src dataflow.Source, from, to []byte) (any, error)) (*dataflow.Result, []TableEvent, bool, error) {
	base := r.kept
	if base == nil {
		base = r.manifest
	}
	if base == nil {
		return nil, nil, false, nil
	}
	own := owners(g)
	if slices.Contains(own, "?") {
		return nil, nil, false, nil
	}

	redo := recomputedTables(g, own, rec.Recompute)
	if len(redo) == len(g.Tables()) {
		return nil, nil, false, nil
	}

	// Restore the kept tables' state, found by table and place.
	var jobs []restoreJob
	seq := map[string]int{}
	for _, n := range g.Nodes() {
		if !n.Stateful() {
			continue
		}
		table := own[n.ID()]
		s := seq[table]
		seq[table]++
		if table == "" || redo[table] {
			continue
		}
		i := slices.IndexFunc(base.Nodes, func(nm nodeManifest) bool {
			return nm.Table == table && nm.Seq == s && nm.Label == n.Label()
		})
		if i < 0 {
			return nil, nil, false, nil
		}
		jobs = append(jobs, restoreJob{id: n.ID(), nm: base.Nodes[i]})
	}
	if err := r.restoreNodes(ctx, g, base.Epoch, jobs); err != nil {
		var rf *restoreFailed
		if errors.As(err, &rf) {
			return nil, nil, false, nil
		}
		return nil, nil, false, err
	}

	// readFor reads every source that a node of the selected tables reads.
	readFor := func(selected func(table string) bool, rangeOf func(sourceRange) (from, to []byte)) (map[dataflow.NodeID]any, error) {
		batches := map[dataflow.NodeID]any{}
		for _, src := range g.Sources() {
			rng, ok := rec.Sources[src.Name()]
			if !ok {
				continue
			}
			used := false
			for _, n := range g.Nodes() {
				if selected(own[n.ID()]) && slices.Contains(n.Inputs(), src.ID()) {
					used = true
					break
				}
			}
			from, to := rangeOf(rng)
			if !used || bytes.Equal(from, to) {
				continue
			}
			b, err := read(src, from, to)
			if err != nil {
				return nil, err
			}
			batches[src.ID()] = b
		}
		return batches, nil
	}
	// given returns the nodes of the other tables, as not run.
	given := func(selected func(table string) bool) map[dataflow.NodeID]any {
		m := map[dataflow.NodeID]any{}
		for _, n := range g.Nodes() {
			if t := own[n.ID()]; t != "" && !selected(t) {
				m[n.ID()] = nil
			}
		}
		return m
	}
	keep := func(t string) bool { return !redo[t] }
	again := func(t string) bool { return redo[t] }

	// 1. The kept tables process the epoch's new data.
	batches, err := readFor(keep, func(s sourceRange) ([]byte, []byte) { return s.From, s.To })
	if err != nil {
		return nil, nil, true, err
	}
	kept := map[string]dataflow.RowBatch{}
	if len(batches) > 0 {
		res, err := g.ExecGiven(ctx, batches, given(keep))
		if err != nil {
			return nil, nil, true, err
		}
		r.keptRes = res
		for _, t := range g.Tables() {
			if keep(t.Name()) {
				output, err := rowsOf(res, t)
				if err != nil {
					return nil, nil, true, err
				}
				kept[t.Name()] = output
			}
		}
	}

	for _, t := range g.Tables() {
		if keep(t.Name()) {
			if kept[t.Name()], err = r.withLeftover(ctx, t, rec.Epoch, kept[t.Name()]); err != nil {
				return nil, nil, true, err
			}
		}
	}

	// 2. The recomputed tables run from the beginning, reading the kept
	// tables' contents after this epoch. The contents are fed in chunks,
	// one run of the graph per chunk, so that a large table is never held
	// in memory whole; the operators are incremental, so the sum of the
	// runs' outputs is the output of one run over all of it.
	split := true // a node that is not split-safe needs the contents in one run
	for _, n := range g.Nodes() {
		if again(own[n.ID()]) && !dataflow.SplitSafe(n) {
			split = false
		}
	}
	var feeds []recomputeFeed
	defer func() {
		for _, f := range feeds {
			f.stop()
		}
	}()
	for _, t := range g.Tables() {
		if !keep(t.Name()) {
			continue
		}
		read := false
		for _, n := range g.Nodes() {
			if again(own[n.ID()]) && slices.Contains(n.Inputs(), t.ID()) {
				read = true
				break
			}
		}
		if !read {
			continue
		}
		var extra dataflow.RowBatch
		last, ok, err := r.writers[t.Name()].LastEpoch(ctx)
		if err != nil {
			return nil, nil, true, err
		}
		if d := kept[t.Name()]; (!ok || last < rec.Epoch) && len(d.Rows) > 0 {
			extra = d // the epoch's change is not stored yet
		}
		f, err := r.openFeed(ctx, t, extra, split)
		if err != nil {
			return nil, nil, true, err
		}
		feeds = append(feeds, f)
	}
	batches, err = readFor(again, func(s sourceRange) ([]byte, []byte) { return nil, s.To })
	if err != nil {
		return nil, nil, true, err
	}
	outs := map[string][]zset.Batch[row.Row]{}
	schemas := map[string]*row.Schema{}
	var res *dataflow.Result
	for first := true; ; first = false {
		in := given(again)
		more := false
		for i := range feeds {
			b, ok, err := feeds[i].next()
			if err != nil {
				return nil, nil, true, err
			}
			more = more || ok
			in[feeds[i].id] = b
		}
		if !first && !more {
			break
		}
		var run *dataflow.Result
		if first {
			run, err = g.ExecGiven(ctx, batches, in)
			batches = nil
		} else {
			run, err = g.ContinueRecompute(ctx, nil, in, nil)
		}
		if err != nil {
			return nil, nil, true, err
		}
		for _, t := range g.Tables() {
			if keep(t.Name()) {
				continue
			}
			output, err := rowsOf(run, t)
			if err != nil {
				return nil, nil, true, err
			}
			if len(output.Rows) > 0 {
				outs[t.Name()] = append(outs[t.Name()], output.Rows)
			}
			if output.Schema != nil {
				schemas[t.Name()] = output.Schema
			}
		}
		res = dataflow.SumResults(res, run)
	}
	if err := r.hook(hookAfterExec, rec.Epoch); err != nil {
		return nil, nil, true, err
	}

	// Commit the kept tables' change and the recomputed tables' difference.
	deltas := map[string]dataflow.RowBatch{}
	computed := map[string]int{}
	for _, t := range g.Tables() {
		if keep(t.Name()) {
			deltas[t.Name()] = kept[t.Name()]
			continue
		}
		c := zset.Consolidate(zset.Concat(outs[t.Name()]...))
		delete(outs, t.Name())
		computed[t.Name()] = len(c)
		var stored zset.Batch[row.Row]
		if err := guard("table "+t.Name()+": snapshot", func() (err error) {
			_, stored, err = r.e.cfg.tables.snapshot(ctx, t.Location())
			return err
		}); err != nil {
			return nil, nil, true, fmt.Errorf("recompute: read table %s: %w", t.Name(), err)
		}
		deltas[t.Name()] = dataflow.RowBatch{Schema: schemas[t.Name()], Rows: difference(c, stored)}
	}
	r.g, r.prog, r.lineage = g, prog, false
	// The kept tables took in the epoch's new data as in any other epoch;
	// the rest ran from the beginning, so their quarantine tables are
	// rebuilt with them.
	r.recomputing = map[string]bool{}
	for _, rebuilt := range g.Tables() {
		r.recomputing[rebuilt.Name()] = !keep(rebuilt.Name())
	}
	tables, err := r.commitTables(ctx, rec.Epoch, func(t dataflow.Table) any { return deltas[t.Name()] })
	if err != nil {
		return nil, nil, true, err
	}
	for i := range tables {
		if redo[tables[i].Name] {
			tables[i].Recomputed = true
			tables[i].RowsComputed = computed[tables[i].Name]
		}
	}
	return res, tables, true, nil
}

// recomputeChunk is the number of stored rows a recompute feeds the graph
// at a time. Tests lower it.
var recomputeChunk = 1 << 17

// recomputeFeed feeds the stored contents of a kept table to a recompute,
// a chunk at a time, then the epoch's change of the table if it is not
// stored yet.
type recomputeFeed struct {
	id     dataflow.NodeID
	schema *row.Schema
	next   func() (dataflow.RowBatch, bool, error) // ok is false when done
	stop   func()
}

// openFeed opens the feed of kept table t. extra is the epoch's change of
// t that is not stored yet (empty if none). Unless split is true, the feed
// gives all of it in one chunk.
func (r *runner) openFeed(ctx context.Context, t dataflow.Table, extra dataflow.RowBatch, split bool) (recomputeFeed, error) {
	f := recomputeFeed{id: t.ID(), stop: func() {}}
	var chunks iter.Seq2[zset.Batch[row.Row], error]
	err := guard("table "+t.Name()+": read", func() (err error) {
		if !split || r.e.cfg.tables.chunks == nil || hasRemovals(extra.Rows) {
			// Consolidate the stored rows with the change, as one chunk.
			var stored zset.Batch[row.Row]
			f.schema, stored, err = r.e.cfg.tables.snapshot(ctx, t.Location())
			if len(extra.Rows) > 0 {
				stored = zset.Consolidate(zset.Concat(stored, extra.Rows))
			}
			chunks = func(yield func(zset.Batch[row.Row], error) bool) { yield(stored, nil) }
			extra.Rows = nil
			return err
		}
		f.schema, chunks, err = r.e.cfg.tables.chunks(ctx, t.Location(), recomputeChunk)
		return err
	})
	if err != nil {
		return f, fmt.Errorf("recompute: read table %s: %w", t.Name(), err)
	}
	if extra.Schema != nil {
		f.schema = extra.Schema
	}
	pull, stop := iter.Pull2(chunks)
	f.stop = stop
	done := false
	f.next = func() (dataflow.RowBatch, bool, error) {
		if !done {
			b, err, ok := pull()
			switch {
			case ok && err != nil:
				return dataflow.RowBatch{}, false, fmt.Errorf("recompute: read table %s: %w", t.Name(), err)
			case ok:
				return dataflow.RowBatch{Schema: f.schema, Rows: b}, true, nil
			}
			done = true
			if len(extra.Rows) > 0 {
				return dataflow.RowBatch{Schema: f.schema, Rows: extra.Rows}, true, nil
			}
		}
		return dataflow.RowBatch{Schema: f.schema}, false, nil
	}
	return f, nil
}

// hasRemovals reports whether b has a negative weight.
func hasRemovals(b zset.Batch[row.Row]) bool {
	return slices.ContainsFunc(b, func(c zset.Change[row.Row]) bool { return c.Weight < 0 })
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

// recomputedTables returns the tables a recompute recomputes: those the
// plan names, those that read a source whose column widened, and every
// table downstream of one. own is owners(g).
func recomputedTables(g *dataflow.Graph, own []string, rc *recomputePlan) map[string]bool {
	redo := map[string]bool{}
	for key := range rc.Reasons {
		if src, ok := strings.CutPrefix(key, "source "); ok {
			for _, n := range g.Nodes() {
				for _, in := range n.Inputs() {
					if s, ok := g.Node(in).(dataflow.Source); ok && g.Node(in).Kind() == dataflow.KindSource && s.Name() == src && own[n.ID()] != "" {
						redo[own[n.ID()]] = true
					}
				}
			}
		} else if g.Table(key) != nil {
			redo[key] = true
		}
	}
	for _, t := range g.Tables() { // topological order
		for _, n := range g.Nodes() {
			if own[n.ID()] != t.Name() {
				continue
			}
			for _, in := range n.Inputs() {
				if u, ok := g.Node(in).(dataflow.Table); ok && g.Node(in).Kind() == dataflow.KindTable && in != t.ID() && redo[u.Name()] {
					redo[t.Name()] = true
				}
			}
		}
	}
	return redo
}

func (commit commitRecord) dynamicTables() map[string]tableMeta {
	stored := make(map[string]tableMeta)
	for name, table := range commit.Tables {
		if table.Fingerprint != "" || table.Schema != nil {
			stored[name] = table.tableMeta
		}
	}
	return stored
}

// readCheckpoint reads what start needs: the latest committed epoch, its
// end offsets and table metadata, and the planned epochs after it.
type checkpointState struct {
	epoch     uint64 // latest committed epoch, or the epoch base
	committed bool   // a commit record exists
	offsets   map[string][]byte
	meta      map[string]tableMeta
	pending   []offsetRecord // planned epochs after epoch, in order
	trigger   time.Time      // when the committed epoch started planning; zero if none
}

func (r *runner) readCheckpoint(ctx context.Context) (checkpointState, error) {
	var cs checkpointState
	epoch, found, err := r.ckpt.latestCommit(ctx)
	if err != nil {
		return cs, err
	}
	cs.offsets = map[string][]byte{}
	if !found {
		// Nothing committed since the start or the last full refresh:
		// count on from the epoch base.
		if epoch, err = r.ckpt.base(ctx); err != nil {
			return cs, err
		}
	} else {
		rec, ok, err := r.ckpt.readOffsets(ctx, epoch)
		if err != nil {
			return cs, err
		}
		if !ok {
			return cs, permanent(fmt.Errorf("epoch %d is committed but its offset log is missing", epoch))
		}
		cs.offsets, cs.trigger = rec.ends(), rec.Time
		commit, err := r.ckpt.readCommit(ctx, epoch)
		if err != nil {
			return cs, err
		}
		cs.meta = commit.dynamicTables()
	}
	cs.epoch, cs.committed = epoch, found
	// Normally two planned epochs at most: a normal one, and the recompute
	// that superseded it. Read on to the first epoch with no offsets all
	// the same. A planned epoch left out of this list is one the next run
	// plans again from scratch, over a range of its own choosing, and the
	// rows the first plan claimed are then read twice or not at all.
	for e := epoch + 1; ; e++ {
		rec, ok, err := r.ckpt.readOffsets(ctx, e)
		if err != nil {
			return cs, err
		}
		if !ok {
			break
		}
		cs.pending = append(cs.pending, rec)
	}
	return cs, nil
}

// emitDecisions records the decision for every table.
func (r *runner) emitDecisions(ds []TableChange) {
	for _, d := range ds {
		r.ev.emit(Event{Type: EventTableDecision, Epoch: r.epoch, Table: d.Table, Decision: d.Decision, Message: d.Reason})
	}
	r.e.setStatus(r.def, func(s *Status) {
		for _, d := range ds {
			i := slices.IndexFunc(s.Tables, func(ts TableStatus) bool { return ts.Name == d.Table })
			if i >= 0 {
				s.Tables[i].Decision, s.Tables[i].Reason = d.Decision, d.Reason
			}
		}
	})
}

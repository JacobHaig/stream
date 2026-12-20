package engine

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
)

// tableMeta is what the checkpoints remember about a dynamic table: the
// definition it was last committed with and its schema. Every commit record
// carries it for every dynamic table, so it survives checkpoint retention.
type tableMeta struct {
	Fingerprint string      `json:"fingerprint,omitempty"`
	Definition  string      `json:"definition,omitempty"`
	Schema      *row.Schema `json:"schema,omitempty"`
	// OlderRows says that the table holds rows of an earlier definition, so
	// what its query takes back may not be in it (see olderrows.go).
	OlderRows bool `json:"older_rows,omitempty"`
	// Shape is the definition taken apart (plan.Shape), to tell a change
	// that keeps the stored rows from one that does not. Commits written
	// before it existed have none, and every change to such a table
	// counts as one that changes rows.
	Shape *plan.Shape `json:"shape,omitempty"`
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
	// Keep are tables below a recomputed one that keep their rows and
	// state: what changed above them leaves the rows they read as they
	// were (DecisionKeep). They take in the epoch's new data only.
	Keep []string `json:"keep,omitempty"`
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
	// DecisionKeep: an input changed, but not the rows this table reads,
	// and the table's own definition is the same (an indirectly
	// non-breaking change), or only its checks that report changed
	// (ActionCheckOnly). It keeps its rows and state, and is not computed
	// again.
	DecisionKeep Decision = "keep"
)

// Action is what an update does with a table, in the words of a plan.
type Action string

// The actions.
const (
	// ActionCreate: a new table, computed from the history of its inputs.
	ActionCreate Action = "create"
	// ActionRecompute: computed again from the history of its inputs;
	// only the difference with its stored rows is written.
	ActionRecompute Action = "recompute"
	// ActionFullRefresh: dropped and rebuilt from the beginning of its
	// sources. A breaking change needs one before it can run.
	ActionFullRefresh Action = "full_refresh"
	// ActionKeep: the stored rows and state stay; the table takes in new
	// data only.
	ActionKeep Action = "keep"
	// ActionCheckOnly: only checks that report changed (expectations with
	// the warn policy: in SQL, no ON VIOLATION clause). The rows and state
	// stay (DecisionKeep), and the engine measures the checks over the
	// stored rows, with no recompute and no write to the table: the event
	// is EventChecksRun. The checks of an AUTO CDC table read its change
	// events, so such a table is computed again to check them, and no row
	// changes.
	ActionCheckOnly Action = "check_only"
	// ActionRemove: the table left the pipeline; its stored data stays.
	ActionRemove Action = "remove"
)

// Category says where a table's change comes from and whether its stored
// rows stay, as SQLMesh names it. A table that nothing changed has none.
type Category string

// The categories.
const (
	// CategoryDirectlyBreaking: the table's own definition changed, and
	// its rows can change.
	CategoryDirectlyBreaking Category = "directly_breaking"
	// CategoryDirectlyNonBreaking: the table's own definition changed,
	// but only by added columns or changed checks: the rows of its other
	// columns stay as they are.
	CategoryDirectlyNonBreaking Category = "directly_non_breaking"
	// CategoryIndirectlyBreaking: the table's own definition is the same,
	// and a table or source upstream changed in a way that can change
	// its rows.
	CategoryIndirectlyBreaking Category = "indirectly_breaking"
	// CategoryIndirectlyNonBreaking: the table's own definition is the
	// same, and what changed upstream leaves the rows it reads as they
	// were.
	CategoryIndirectlyNonBreaking Category = "indirectly_non_breaking"
)

// TableChange is the decision for one table, with its reason, the action
// a plan shows for it and the category of its change.
type TableChange struct {
	Table    string
	Decision Decision
	Reason   string
	Action   Action
	Category Category
}

// actionOf is the action of a decision when nothing more is known.
func actionOf(decision Decision) Action {
	switch decision {
	case DecisionNew:
		return ActionCreate
	case DecisionRecompute:
		return ActionRecompute
	case DecisionBreaking, DecisionFullRefresh:
		return ActionFullRefresh
	}
	return ActionKeep
}

// decide compares the compiled tables of a dynamic pipeline with the stored
// metadata (plan §3). committed says whether the pipeline has committed an
// epoch. It returns one decision per table, the recompute to plan (nil if
// none), and an error naming every breaking change.
func decide(prog *program, stored map[string]tableMeta, committed bool) ([]TableChange, *recomputePlan, error) {
	var out []TableChange
	rc := &recomputePlan{Reasons: map[string]string{}}
	var breaking []string
	rowsStay := map[string]bool{}
	for _, t := range prog.tables {
		policy := plan.RefreshPolicy(t.Properties[plan.RefreshPolicyProperty])
		d := decideTable(t, stored, committed, policy, changedInputs(prog, stored, t))
		if d.Decision == DecisionRecompute {
			d.Reason += lookupNote(t)
		}
		if committed {
			rowsStay[t.Name] = classify(&d, t, prog, stored, rowsStay)
		} else {
			d.Action = ActionCreate
		}
		out = append(out, d)
	}
	keepAllTheSame(prog, out)
	for index, d := range out {
		switch d.Decision {
		case DecisionRecompute:
			rc.Reasons[d.Table] = d.Reason
		case DecisionNewDataOnly:
			rc.NewDataOnly = append(rc.NewDataOnly, d.Table)
		case DecisionBreaking:
			breaking = append(breaking, fmt.Sprintf("table %s: %s", d.Table, out[index].Reason))
		case DecisionKeep:
			rc.Keep = append(rc.Keep, d.Table)
		}
	}
	if committed {
		for _, name := range slices.Sorted(maps.Keys(stored)) {
			if prog.table(name) == nil {
				out = append(out, TableChange{Table: name, Decision: DecisionRecompute, Reason: "table removed from the pipeline; its stored data is left in place",
					Action: ActionRemove, Category: CategoryDirectlyBreaking})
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
		ds = append(ds, TableChange{Table: t.Name, Decision: DecisionUnchanged, Reason: "same definition and schema", Action: ActionKeep})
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
	d := TableChange{Decision: DecisionUnchanged, Reason: "same definition", Action: ActionKeep}
	if first {
		d.Decision, d.Reason, d.Action = DecisionNew, "first run", ActionCreate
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
		r.decisions[i] = TableChange{Table: d.Table, Decision: DecisionSchemaGrew, Reason: describeUpstream(changes), Action: ActionKeep}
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

// recomputedTables returns the tables a recompute recomputes: those the
// plan names, those that read a source whose column widened, and every
// table downstream of one, except the tables the plan keeps. own is
// owners(g).
func recomputedTables(g *dataflow.Graph, own []string, rc *recomputePlan) map[string]bool {
	redo := map[string]bool{}
	kept := map[string]bool{}
	for _, name := range rc.Keep {
		kept[name] = true
	}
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
				if u, ok := g.Node(in).(dataflow.Table); ok && g.Node(in).Kind() == dataflow.KindTable && in != t.ID() && redo[u.Name()] && !kept[t.Name()] {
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

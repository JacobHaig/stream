package engine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/table"
	"github.com/uhstray-io/stream/zset"
)

// Graded gates: what the engine does with what a gate measured.
//
// The table node keeps the running figures of the gates it can count
// (row_count, unique, range, outliers_iqr), and the engine measures the
// others: schema_matches from the schema of what the epoch stages, and
// reconcile from the stored tables once the epoch has committed. Then each
// gate's highest level decides:
//
//   - log: nothing more;
//   - quarantine: the epoch's rows that break the rule are kept out of the
//     table and written to its quarantine table, in the audit, before
//     anything is committed;
//   - fail_update: the audit refuses the epoch;
//   - pause_pipeline: the epoch commits, and the runner plans no further
//     epoch until ResumeGates.
//
// A NON BLOCKING gate can only log and pause, so it never stops an epoch.
//
// CheckPipeline measures every gate again over the stored tables, with
// nothing recomputed and no action taken: what a person runs to see
// whether the tables pass now, after a rule or the data changed.

// gateEvent turns what a gate measured into its event.
func gateEvent(result dataflow.GateResult) GateEvent {
	return GateEvent{Name: result.Name, Kind: result.Kind.String(), Rule: result.Rule, Levels: result.Grading.String(),
		Blocking: !result.Grading.NonBlocking, Passed: result.Passed, Value: result.Value, Failing: result.Failing,
		Units: result.Units, Severity: result.Severity.String(), Action: result.Action.String(), Detail: result.Detail,
		Error: result.Error}
}

// nodeGateEvents returns what a table's node measured, in the order its gates
// were declared. The gates the engine measures are not in it yet.
func nodeGateEvents(gated dataflow.Table) []GateEvent {
	var events []GateEvent
	for _, measured := range gated.Gates() {
		events = append(events, gateEvent(measured))
	}
	return events
}

// measureSchemaGates measures the schema_matches gates of a staged table
// against the schema of what it stages. A typed table has no schema, and
// is not measured.
func (staged *Staged) measureSchemaGates() {
	if staged.gated == nil || staged.Schema == nil {
		return
	}
	for _, gate := range staged.gated.GateRules() {
		check, ok := gate.Spec.(*plan.SchemaCheck)
		if gate.Kind != dataflow.GateSchema || !ok {
			continue
		}
		staged.Gates = append(staged.Gates, gateEvent(measureSchema(gate, check, staged.Schema)))
	}
	staged.Gates = orderGates(staged.gated.GateRules(), staged.Gates)
}

// measureSchema measures one schema_matches gate.
func measureSchema(gate dataflow.Gate[row.Row], check *plan.SchemaCheck, schema *row.Schema) dataflow.GateResult {
	matches, detail := check.Compare(schema)
	result := dataflow.GateResult{Name: gate.Name, Kind: gate.Kind, Rule: gate.Rule(), Detail: detail}
	failing := int64(0)
	if !matches {
		failing, result.Value = 1, 1
	}
	return dataflow.Grade(result, gate.Grading, failing, 1)
}

// orderGates puts events in the order their gates were declared.
func orderGates(rules []dataflow.Gate[row.Row], events []GateEvent) []GateEvent {
	place := map[string]int{}
	for at, rule := range rules {
		place[rule.Name] = at
	}
	slices.SortStableFunc(events, func(left, right GateEvent) int { return place[left.Name] - place[right.Name] })
	return events
}

// quarantineGates acts on the gates whose highest level quarantines: the
// rows of the epoch that break the rule are kept out of the table and held
// for its quarantine table, and the gates' figures are told so. The other
// gates are measured again over what is left, which is what the table will
// hold; a quarantining gate keeps the measure that made it act, with the
// count of the rows it held.
func (staged *Staged) quarantineGates(ctx context.Context) error {
	if staged.gated == nil {
		return nil
	}
	held := map[string]int64{}
	for _, gate := range staged.Gates {
		if gate.Action != dataflow.ActionQuarantine.String() || !gate.Blocking {
			continue
		}
		breaks := staged.gated.GateBreaks(gate.Name)
		if breaks == nil {
			continue
		}
		name := gate.Name
		err := staged.Filter(ctx, func(rows zset.Batch[row.Row]) (zset.Batch[row.Row], error) {
			kept := make(zset.Batch[row.Row], 0, len(rows))
			var out zset.Batch[row.Row]
			for _, change := range rows {
				if change.Weight > 0 && breaks(change.Row) {
					staged.Hold(change.Row, change.Weight, name)
					out = append(out, change)
					held[name] += change.Weight
					continue
				}
				kept = append(kept, change)
			}
			staged.gated.LeftOut(out)
			if len(out) == 0 {
				return rows, nil
			}
			return kept, nil
		})
		if err != nil {
			return err
		}
	}
	if len(held) == 0 {
		return nil
	}
	before := map[string]GateEvent{}
	for _, gate := range staged.Gates {
		before[gate.Name] = gate
	}
	measured := nodeGateEvents(staged.gated)
	for at, gate := range measured {
		if count, acted := held[gate.Name]; acted {
			measured[at] = before[gate.Name]
			measured[at].Quarantined = count
		}
	}
	for _, gate := range staged.Gates {
		if !dataflow.GateKindOf(gate.Kind).Measured() {
			measured = append(measured, gate)
		}
	}
	staged.Gates = orderGates(staged.gated.GateRules(), measured)
	return nil
}

// refusingGate returns the error of the first blocking gate whose level
// fails the update, nil when none does.
func (staged *Staged) refusingGate() error {
	for _, gate := range staged.Gates {
		if !gate.Blocking || gate.Action != dataflow.ActionFailUpdate.String() {
			continue
		}
		severity, _ := dataflow.ParseSeverity(gate.Severity)
		return &dataflow.GateError{Table: staged.Table, Gate: gate.Name, Rule: gate.Rule, Value: gate.Value,
			Severity: severity, Detail: gate.Detail}
	}
	return nil
}

// afterCommitGates runs once an epoch has committed: it measures the
// reconcile gates, which read the tables as committed, and pauses the
// pipeline if any gate of the epoch reached a level that says to.
func (run *runner) afterCommitGates(ctx context.Context, epoch uint64, tables []TableEvent) {
	for at := range tables {
		gated := run.rowTable(tables[at].Name)
		if gated == nil {
			continue
		}
		info := run.prog.table(tables[at].Name)
		if info == nil {
			continue
		}
		for _, gate := range gated.GateRules() {
			check, ok := gate.Spec.(*plan.ReconcileCheck)
			if gate.Kind != dataflow.GateReconcile || !ok {
				continue
			}
			result := run.e.measureReconcile(ctx, gate, check, info.Name, info.Location)
			tables[at].Gates = append(tables[at].Gates, gateEvent(result))
		}
		tables[at].Gates = orderGates(gated.GateRules(), tables[at].Gates)
	}
	for _, committed := range tables {
		for _, gate := range committed.Gates {
			if gate.Action != dataflow.ActionPausePipeline.String() {
				continue
			}
			message := fmt.Sprintf("gate %s of table %s reached %s: %s; the pipeline is paused until it is resumed",
				gate.Name, committed.Name, gate.Severity, gate.Rule)
			if run.gatePaused == "" {
				run.gatePaused = message
				run.ev.emit(Event{Type: EventGatePaused, Epoch: epoch, Message: message})
			}
			return
		}
	}
}

// rowTable returns the dataflow table of the given name, nil for none or a
// typed one.
func (run *runner) rowTable(name string) *dataflow.RowTable {
	if run.g == nil {
		return nil
	}
	for _, candidate := range run.g.Tables() {
		if candidate.Name() != name {
			continue
		}
		if gated, ok := candidate.(*dataflow.RowTable); ok {
			return gated
		}
	}
	return nil
}

// measureReconcile reads this table and the other one as they are stored
// and compares their totals. A read that fails is tried again as many
// times as the gate's RETRIES says; if the last try fails, the gate is
// reported as not measured.
func (engine *Engine) measureReconcile(ctx context.Context, gate dataflow.Gate[row.Row], check *plan.ReconcileCheck, name, location string) dataflow.GateResult {
	result := dataflow.GateResult{Name: gate.Name, Kind: gate.Kind, Rule: gate.Rule(), Grading: gate.Grading}
	var err error
	for attempt := 0; attempt <= gate.Grading.Retries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				result.Error = context.Cause(ctx).Error()
				return result
			case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
			}
		}
		var matches bool
		var detail string
		matches, detail, err = engine.reconcileOnce(ctx, check, name, location)
		if err == nil {
			failing := int64(0)
			if !matches {
				failing, result.Value = 1, 1
			}
			result = dataflow.Grade(result, gate.Grading, failing, 1)
			result.Detail = detail
			return result
		}
		if errors.Is(err, errReconcileShape) {
			break // the totals do not fit the tables; reading again will not help
		}
	}
	result.Error = err.Error()
	return result
}

// errReconcileShape marks a reconcile whose totals do not bind to the
// tables as stored.
var errReconcileShape = errors.New("reconcile")

// reconcileOnce reads both tables once and compares their totals.
func (engine *Engine) reconcileOnce(ctx context.Context, check *plan.ReconcileCheck, name, location string) (bool, string, error) {
	hereSchema, hereRows, err := engine.cfg.tables.snapshot(ctx, location)
	if err != nil {
		return false, "", fmt.Errorf("read table %s: %w", name, err)
	}
	thereSchema, thereRows, err := engine.cfg.tables.snapshot(ctx, check.OtherLocation)
	if err != nil {
		return false, "", fmt.Errorf("read table %s: %w", check.Other, err)
	}
	here, err := plan.NewTotal(check.Here, orEmpty(hereSchema), name)
	if err != nil {
		return false, "", fmt.Errorf("%w: %s: %w", errReconcileShape, name, err)
	}
	there, err := plan.NewTotal(check.There, orEmpty(thereSchema), check.Other)
	if err != nil {
		return false, "", fmt.Errorf("%w: %s: %w", errReconcileShape, check.Other, err)
	}
	here.Add(hereRows)
	there.Add(thereRows)
	return check.Compare(here, there)
}

// orEmpty is schema, or a schema of no columns for a table never written.
func orEmpty(schema *row.Schema) *row.Schema {
	if schema != nil {
		return schema
	}
	empty, _ := row.NewSchema()
	return empty
}

// ResumeGates lets a pipeline that a gate paused run again. The gate's
// figures are as the paused epoch left them, so the next epoch measures it
// again and may pause the pipeline again.
func (engine *Engine) ResumeGates(ctx context.Context, name string) error {
	_, runner, err := engine.enter(ctx, name)
	if err != nil {
		return err
	}
	defer engine.leave()
	if err := takeTurn(ctx, runner); err != nil {
		return err
	}
	defer func() { <-runner.turn }()
	runner.r.gatePaused = ""
	return nil
}

// GatePaused returns why a gate paused the pipeline, "" when none did.
func (engine *Engine) GatePaused(name string) string {
	engine.mu.Lock()
	defer engine.mu.Unlock()
	if engine.live == nil || engine.live.topo.runners[name] == nil {
		return ""
	}
	runner := engine.live.topo.runners[name]
	select {
	case runner.turn <- struct{}{}:
		defer func() { <-runner.turn }()
		return runner.r.gatePaused
	default:
		return "" // it is running, so not paused
	}
}

// ErrTypedChecks is the error of CheckPipeline for a typed pipeline: its
// gates are Go code over its own row types, so only a run measures them.
var ErrTypedChecks = errors.New("engine: the pipeline is typed: its gates are Go code over its own types, so run it to measure them")

// ErrUnknownTable is the error of CheckPipeline for a table the pipeline
// does not declare.
var ErrUnknownTable = errors.New("engine: unknown table")

// ChecksRun is what a check of the stored tables measured: one TableEvent
// per table with gates, holding the version read and the gates' results.
type ChecksRun struct {
	Pipeline string
	Time     time.Time
	Tables   []TableEvent
}

// Failed returns the gates of the run that reached at least the given
// severity.
func (checks ChecksRun) Failed(at dataflow.Severity) []GateEvent {
	return GatesAtLeast(checks.Tables, at)
}

// GatesAtLeast returns the gates of the tables that reached at least the
// given severity.
func GatesAtLeast(tables []TableEvent, at dataflow.Severity) []GateEvent {
	var found []GateEvent
	for _, measured := range tables {
		for _, gate := range measured.Gates {
			if severity, ok := dataflow.ParseSeverity(gate.Severity); ok && severity >= at {
				found = append(found, gate)
			}
		}
	}
	return found
}

// CheckOptions are the options of CheckPipeline.
type CheckOptions struct {
	// Actor names who asked for the check, for the event log.
	Actor string
	// Tables limits the check to these tables; all when empty.
	Tables []string
}

// CheckPipeline measures every gate of a pipeline's tables again over the
// tables as they are stored, without running the pipeline: nothing is
// recomputed, nothing is written but the event, and no action is taken.
// It waits until the pipeline is between updates. The result is written
// to the pipeline's event log as EventChecksRun.
func (engine *Engine) CheckPipeline(ctx context.Context, name string, options CheckOptions) (ChecksRun, error) {
	_, runner, err := engine.enter(ctx, name)
	if err != nil {
		return ChecksRun{}, err
	}
	defer engine.leave()
	if err := takeTurn(ctx, runner); err != nil {
		return ChecksRun{}, err
	}
	defer func() { <-runner.turn }()
	run := runner.r
	planned, ok := run.def.p.(planPipeline)
	if !ok {
		return ChecksRun{}, fmt.Errorf("pipeline %s: %w", name, ErrTypedChecks)
	}
	pipeline, err := planned.Plan()
	if err != nil {
		return ChecksRun{}, err
	}
	for _, name := range options.Tables {
		if !slices.ContainsFunc(pipeline.Tables, func(declared *plan.Table) bool { return declared.Name == name }) {
			return ChecksRun{}, fmt.Errorf("%w %s in pipeline %s", ErrUnknownTable, name, pipeline.Name)
		}
	}
	ctx = engine.pipelineContext(ctx, run.def)
	checks := ChecksRun{Pipeline: name, Time: time.Now().UTC()}
	for _, declared := range pipeline.Tables {
		if len(declared.Gates) == 0 || len(options.Tables) > 0 && !slices.Contains(options.Tables, declared.Name) {
			continue
		}
		location := cmpLocation(declared.Location, plan.TableLocation(pipeline.Storage, declared.Name))
		checks.Tables = append(checks.Tables, engine.checkTable(ctx, declared, location, pipeline.Storage))
	}
	run.ev.emit(Event{Type: EventChecksRun, Time: checks.Time, Tables: checks.Tables, Actor: options.Actor,
		Message: fmt.Sprintf("checked %d tables", len(checks.Tables))})
	flush, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	run.ev.flush(flush)
	return checks, nil
}

// cmpLocation is location, or fallback when it is empty.
func cmpLocation(location, fallback string) string {
	if location != "" {
		return location
	}
	return fallback
}

// checkTable measures the gates of one stored table.
func (engine *Engine) checkTable(ctx context.Context, declared *plan.Table, location, storage string) TableEvent {
	event := TableEvent{Name: declared.Name}
	fail := func(err error) TableEvent {
		for _, gate := range declared.Gates {
			event.Gates = append(event.Gates, GateEvent{Name: gate.Name, Rule: gate.Cond.String(), Error: err.Error(),
				Blocking: !gate.Grading.NonBlocking})
		}
		return event
	}
	snapshot, err := table.Read(ctx, location)
	if err != nil {
		return fail(fmt.Errorf("read table %s: %w", declared.Name, err))
	}
	event.Version = snapshot.Version
	for _, change := range snapshot.Rows {
		event.RowsTotal += change.Weight
	}
	compiled, err := plan.BindGates(declared, orEmpty(snapshot.Schema), storage)
	if err != nil {
		return fail(err)
	}
	measure := dataflow.NewGateMeasure(compiled)
	measure.Add(snapshot.Rows)
	for _, result := range measure.Results() {
		event.Gates = append(event.Gates, gateEvent(result))
	}
	for _, gate := range compiled {
		switch check := gate.Spec.(type) {
		case *plan.SchemaCheck:
			event.Gates = append(event.Gates, gateEvent(measureSchema(gate, check, snapshot.Schema)))
		case *plan.ReconcileCheck:
			event.Gates = append(event.Gates, gateEvent(engine.measureReconcile(ctx, gate, check, declared.Name, location)))
		}
	}
	event.Gates = orderGates(compiled, event.Gates)
	return event
}

// measureCheckOnly measures, over the stored rows, the checks that report
// of each table the decisions keep because only those checks changed
// (ActionCheckOnly), and records them in the event log as EventChecksRun.
// Nothing is computed again, and nothing is written to the tables. A
// table that cannot be read is named in the event's message.
func (run *runner) measureCheckOnly(ctx context.Context) {
	var names []string
	for _, decision := range run.decisions {
		if decision.Decision == DecisionKeep && decision.Action == ActionCheckOnly {
			names = append(names, decision.Table)
		}
	}
	if len(names) == 0 {
		return
	}
	planned, ok := run.def.p.(planPipeline)
	if !ok {
		return
	}
	pipeline, err := planned.Plan()
	if err != nil {
		return
	}
	ctx = run.e.pipelineContext(ctx, run.def)
	checks := ChecksRun{Pipeline: run.def.name, Time: time.Now().UTC()}
	var failed []string
	for _, declared := range pipeline.Tables {
		if !slices.Contains(names, declared.Name) {
			continue
		}
		location := cmpLocation(declared.Location, plan.TableLocation(pipeline.Storage, declared.Name))
		measured, err := measureReportChecks(ctx, declared, location)
		if err != nil {
			failed = append(failed, err.Error())
			continue
		}
		checks.Tables = append(checks.Tables, measured)
	}
	message := fmt.Sprintf("only the checks that report changed in %s: measured over the stored rows", strings.Join(names, ", "))
	if len(failed) > 0 {
		message += "; not measured: " + strings.Join(failed, "; ")
	}
	run.ev.emit(Event{Type: EventChecksRun, Time: checks.Time, Tables: checks.Tables, Actor: "plan", Message: message})
}

// measureReportChecks measures the checks that report (expectations with
// the warn policy) of a stored table over its rows: each row counts as
// passed or failed by its weight.
func measureReportChecks(ctx context.Context, declared *plan.Table, location string) (TableEvent, error) {
	snapshot, err := table.Read(ctx, location)
	if err != nil {
		return TableEvent{}, fmt.Errorf("read table %s: %w", declared.Name, err)
	}
	compiled, err := plan.BindReportChecks(declared, orEmpty(snapshot.Schema))
	if err != nil {
		return TableEvent{}, err
	}
	event := TableEvent{Name: declared.Name, Version: snapshot.Version}
	for _, change := range snapshot.Rows {
		event.RowsTotal += change.Weight
	}
	for _, check := range compiled {
		result := ExpectationEvent{Name: check.Name, Policy: check.Policy.String()}
		for _, change := range snapshot.Rows {
			if check.Check(change.Row) {
				result.Passed += change.Weight
			} else {
				result.Failed += change.Weight
			}
		}
		event.Expectations = append(event.Expectations, result)
	}
	return event, nil
}

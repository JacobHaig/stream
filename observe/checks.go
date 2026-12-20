package observe

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/uhstray-io/stream/engine"
)

// Gate is what one table-level rule (a gate, or check) measured: in an
// update, or in a checks-only run over the stored tables. The fields are
// those of engine.GateEvent.
type Gate struct {
	Name string `json:"name"`
	// Kind is row_count, unique, range, outliers_iqr, schema_matches or
	// reconcile.
	Kind string `json:"kind"`
	Rule string `json:"rule"`
	// Levels is the gate's grading as SQL writes it, such as
	// "WARN AT 1 THEN LOG ERROR AT 0.05 THEN FAIL UPDATE".
	Levels   string `json:"levels"`
	Blocking bool   `json:"blocking"`
	Passed   bool   `json:"passed"`
	Value    int64  `json:"value"`
	// Failing of Units is what the levels judge.
	Failing int64 `json:"failing"`
	Units   int64 `json:"units"`
	// Severity is the highest level reached (warn, error, critical) and
	// Action its action (log, fail_update, quarantine, pause_pipeline);
	// both are empty when Passed.
	Severity    string `json:"severity,omitempty"`
	Action      string `json:"action,omitempty"`
	Detail      string `json:"detail,omitempty"`
	Quarantined int64  `json:"quarantined,omitempty"`
	// Error is why the gate could not be measured.
	Error string `json:"error,omitempty"`
}

// gateOf converts an engine gate event.
func gateOf(event engine.GateEvent) Gate {
	return Gate{Name: event.Name, Kind: event.Kind, Rule: event.Rule, Levels: event.Levels, Blocking: event.Blocking,
		Passed: event.Passed, Value: event.Value, Failing: event.Failing, Units: event.Units, Severity: event.Severity,
		Action: event.Action, Detail: event.Detail, Quarantined: event.Quarantined, Error: event.Error}
}

// gatesOf converts the gate events of one table.
func gatesOf(events []engine.GateEvent) []Gate {
	gates := make([]Gate, len(events))
	for i, event := range events {
		gates[i] = gateOf(event)
	}
	return gates
}

// CheckSummary counts gates by the level they reached.
type CheckSummary struct {
	Passed   int `json:"passed"`
	Warn     int `json:"warn"`
	Error    int `json:"error"`
	Critical int `json:"critical"`
	// Unmeasured counts the gates that could not be measured.
	Unmeasured int `json:"unmeasured"`
	// Worst is the highest level any gate reached: "critical", "error",
	// "warn", or "" when every gate passed.
	Worst string `json:"worst,omitempty"`
}

// add counts one gate.
func (summary *CheckSummary) add(gate Gate) {
	switch {
	case gate.Error != "":
		summary.Unmeasured++
	case gate.Severity == "critical":
		summary.Critical++
		summary.Worst = "critical"
	case gate.Severity == "error":
		summary.Error++
		if summary.Worst != "critical" {
			summary.Worst = "error"
		}
	case gate.Severity == "warn":
		summary.Warn++
		if summary.Worst == "" {
			summary.Worst = "warn"
		}
	default:
		summary.Passed++
	}
}

// summarize counts the gates of every flow of an update, nil when none
// has a gate.
func summarize(flows []Flow) *CheckSummary {
	var summary *CheckSummary
	for _, flow := range flows {
		for _, gate := range flow.Gates {
			if summary == nil {
				summary = &CheckSummary{}
			}
			summary.add(gate)
		}
	}
	return summary
}

// TableChecks is what the gates of one table measured in a check run.
type TableChecks struct {
	Table string `json:"table"`
	// Version and Rows are the table version a checks-only run read and
	// its live rows; 0 for the checks of an update.
	Version int64  `json:"version,omitempty"`
	Rows    int64  `json:"rows,omitempty"`
	Gates   []Gate `json:"gates"`
}

// The sources of a check run.
const (
	ChecksOfUpdate = "update" // the gates as an update measured them
	ChecksRerun    = "rerun"  // a checks-only run over the stored tables
)

// CheckRun is one measure of a pipeline's gates: the last one of an
// update, or a checks-only run (POST /api/pipelines/{p}/checks/run,
// `stream check`).
type CheckRun struct {
	Pipeline string `json:"pipeline"`
	// Source is "update" or "rerun".
	Source   string        `json:"source"`
	UpdateID int64         `json:"update_id,string,omitempty"`
	Time     time.Time     `json:"time"`
	Actor    string        `json:"actor,omitempty"`
	Summary  CheckSummary  `json:"summary"`
	Tables   []TableChecks `json:"tables"`
}

// Checks is GET /api/pipelines/{p}/checks: the pipeline's check runs,
// newest first.
type Checks struct {
	Pipeline string     `json:"pipeline"`
	Runs     []CheckRun `json:"runs"`
}

// TableCheck is one check run as the table page shows it: the table's
// own gates in one run.
type TableCheck struct {
	Source   string    `json:"source"`
	UpdateID int64     `json:"update_id,string,omitempty"`
	Time     time.Time `json:"time"`
	Version  int64     `json:"version,omitempty"`
	Gates    []Gate    `json:"gates"`
}

// Failure is what the update page shows of a failed update: where it
// failed, the compiled SQL and the plan of the failing table, and the
// engine's error.
type Failure struct {
	Epoch     uint64 `json:"epoch,omitempty"`
	Table     string `json:"table,omitempty"`
	Operator  string `json:"operator,omitempty"`
	Error     string `json:"error"`
	ErrorKind string `json:"error_kind,omitempty"`
	// Location says where in words: the table, the operator and the epoch,
	// such as "table orders, operator project ..., epoch 7".
	Location string `json:"location,omitempty"`
	// SQL is the table's compiled definition, with its parameters bound
	// and its secrets masked; Plan is its operator tree.
	SQL  string `json:"sql,omitempty"`
	Plan string `json:"plan,omitempty"`
	// Gates are the table's gates as the failed epoch measured them.
	Gates []Gate `json:"gates,omitempty"`
}

// failureOf builds the failure of an epoch_failed or run_failed event.
func failureOf(event engine.Event, info *PipelineInfo) *Failure {
	failure := &Failure{Epoch: event.Epoch, Table: event.Table, Operator: event.Operator, Error: event.Error, ErrorKind: event.ErrorKind}
	var where []string
	if failure.Table != "" {
		where = append(where, "table "+failure.Table)
	}
	if failure.Operator != "" {
		where = append(where, "operator "+failure.Operator)
	}
	if failure.Epoch != 0 {
		where = append(where, fmt.Sprintf("epoch %d", failure.Epoch))
	}
	failure.Location = strings.Join(where, ", ")
	if table := info.Table(failure.Table); table != nil {
		failure.SQL, failure.Plan = table.Definition, PlanText(table.Explain)
	}
	for _, measured := range event.Tables {
		if measured.Name == failure.Table && len(measured.Gates) > 0 {
			failure.Gates = gatesOf(measured.Gates)
		}
	}
	return failure
}

// checkRunOf turns a finished update's gates into a check run, nil when
// no flow has a gate.
func checkRunOf(update *Update) *CheckRun {
	if update.Checks == nil || update.Ended == nil {
		return nil
	}
	run := &CheckRun{Pipeline: update.Pipeline, Source: ChecksOfUpdate, UpdateID: update.ID, Time: *update.Ended,
		Actor: update.Actor, Summary: *update.Checks, Tables: []TableChecks{}}
	for _, flow := range update.Flows {
		if len(flow.Gates) > 0 {
			run.Tables = append(run.Tables, TableChecks{Table: flow.Table, Gates: flow.Gates})
		}
	}
	return run
}

// rerunOf turns a checks_run event into a check run.
func rerunOf(event engine.Event, now time.Time) CheckRun {
	return rerun(event.Pipeline, event.Actor, now, event.Tables)
}

// CheckRunOf turns what engine.CheckPipeline measured into a check run,
// as the API answers a checks-only run.
func CheckRunOf(checks engine.ChecksRun, actor string) CheckRun {
	return rerun(checks.Pipeline, actor, checks.Time, checks.Tables)
}

func rerun(pipeline, actor string, at time.Time, tables []engine.TableEvent) CheckRun {
	run := CheckRun{Pipeline: pipeline, Source: ChecksRerun, Time: at, Actor: actor, Tables: []TableChecks{}}
	for _, measured := range tables {
		checks := TableChecks{Table: measured.Name, Version: measured.Version, Rows: measured.RowsTotal, Gates: gatesOf(measured.Gates)}
		for _, gate := range checks.Gates {
			run.Summary.add(gate)
		}
		run.Tables = append(run.Tables, checks)
	}
	return run
}

// keepReruns is how many checks-only runs a pipeline keeps in memory.
const keepReruns = 50

// Checks returns the check runs of a pipeline, newest first: those of its
// finished updates and its checks-only runs. limit caps the list; 0 is no
// cap.
func (recorder *Recorder) Checks(pipeline string, limit int) []CheckRun {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	pipe, ok := recorder.pipes[pipeline]
	if !ok {
		return []CheckRun{}
	}
	runs := slices.Clone(pipe.reruns)
	for _, update := range pipe.history {
		if run := checkRunOf(update); run != nil {
			runs = append(runs, *run)
		}
	}
	slices.SortStableFunc(runs, func(left, right CheckRun) int { return right.Time.Compare(left.Time) })
	if limit > 0 && len(runs) > limit {
		runs = runs[:limit]
	}
	return runs
}

// TableChecks returns the check runs of one table, newest first, at most
// limit of them.
func (recorder *Recorder) TableChecks(pipeline, table string, limit int) []TableCheck {
	out := []TableCheck{}
	for _, run := range recorder.Checks(pipeline, 0) {
		for _, checks := range run.Tables {
			if checks.Table == table {
				out = append(out, TableCheck{Source: run.Source, UpdateID: run.UpdateID, Time: run.Time,
					Version: checks.Version, Gates: checks.Gates})
			}
		}
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

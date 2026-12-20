package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/internal/masking"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
	"github.com/uhstray-io/stream/table"
)

// EventType names an event in the event log.
type EventType string

// The event types.
const (
	// EventRunStarted: the pipeline started (after waiting for upstreams).
	EventRunStarted EventType = "run_started"
	// EventFullRefresh: extra sinks were reset, tables dropped and
	// checkpoints deleted. Cause says why.
	EventFullRefresh EventType = "full_refresh"
	// EventRecovered: the pipeline loaded its last committed epoch.
	// Message says whether an unfinished epoch will be replayed.
	EventRecovered EventType = "recovered"
	// EventEpochPlanned: the offset log entry of an epoch was written.
	EventEpochPlanned EventType = "epoch_planned"
	// EventEpochStarted: an attempt to execute an epoch started.
	EventEpochStarted EventType = "epoch_started"
	// EventEpochCommitted: the epoch is done (its commit record exists).
	EventEpochCommitted EventType = "epoch_committed"
	// EventEpochRetry: an attempt failed with a retryable error; the epoch
	// will be tried again after a backoff.
	EventEpochRetry EventType = "epoch_retry"
	// EventEpochFailed: the epoch failed for good; the pipeline fails.
	EventEpochFailed EventType = "epoch_failed"
	// EventEpochSkipped: no source had new data.
	EventEpochSkipped EventType = "epoch_skipped"
	// EventRunCompleted: a Triggered run processed all available data.
	EventRunCompleted EventType = "run_completed"
	// EventRunStopped: the run stopped because its context was canceled.
	EventRunStopped EventType = "run_stopped"
	// EventRunFailed: the run failed.
	EventRunFailed EventType = "run_failed"
	// EventTableDecision: when a dynamic pipeline starts, what the engine
	// does with each table after comparing its definition and schema with
	// the stored ones (Decision, with the reason in Message).
	EventTableDecision EventType = "table_decision"
	// EventSchemaChanged: the schema of a source (Source) or a table
	// (Table) changed in an epoch. The first epoch reports the initial
	// schema (Message "initial schema"); later ones list Changes.
	EventSchemaChanged EventType = "schema_changed"
	// EventTableMaintenance: the engine optimized, checkpointed, cleaned
	// the log of or vacuumed a managed table. Measured says what it
	// decided from, Maintenance what each action did.
	EventTableMaintenance EventType = "table_maintenance"
	// EventWaiting: a dynamic pipeline cannot compile yet because its input
	// has no data or lacks a column (Message has the reason, with a
	// suggestion for a column name that looks mistyped), or it compiled
	// after waiting ("input is ready").
	EventWaiting EventType = "waiting"
	// EventBudgetUsage: what one committed epoch used of each dimension
	// the pipeline's budget names (Budget.Usage). The window totals of a
	// budget are these records folded together, so they survive a restart
	// and can be worked out by anyone who can read the log.
	EventBudgetUsage EventType = "budget_usage"
	// EventBudgetWarned: usage passed a limit's warn threshold. The
	// pipeline keeps running.
	EventBudgetWarned EventType = "budget_warned"
	// EventBudgetThrottled: usage passed a limit whose action is throttle.
	// The pipeline runs less often and reads less per epoch; its committed
	// output does not change.
	EventBudgetThrottled EventType = "budget_throttled"
	// EventBudgetPaused: usage passed a limit whose action is pause. No
	// epoch is planned until a resume or, where the limit says so, the
	// window reset.
	EventBudgetPaused EventType = "budget_paused"
	// EventBudgetFailed: usage passed a limit whose action is fail. The
	// pipeline stops with ErrorKindBudget.
	EventBudgetFailed EventType = "budget_failed"
	// EventBudgetResumed: a pipeline a budget held runs again.
	EventBudgetResumed EventType = "budget_resumed"
	// EventGatePaused: a gate reached a level whose action is to pause the
	// pipeline. The epoch committed; no further epoch runs until the
	// pipeline is resumed (Engine.ResumeGates). Message names the gate.
	EventGatePaused EventType = "gate_paused"
	// EventChecksRun: the gates were measured again over the stored
	// tables, with nothing recomputed (Engine.CheckPipeline). Tables holds
	// what each table's gates measured and the version they read.
	EventChecksRun EventType = "checks_run"
)

// BudgetEvents are the event types a cost budget writes.
var BudgetEvents = []EventType{EventBudgetUsage, EventBudgetWarned, EventBudgetThrottled,
	EventBudgetPaused, EventBudgetFailed, EventBudgetResumed}

// CauseRecompute is the Cause of the events of a recompute by difference.
const CauseRecompute = "recompute"

// Event is one entry of a pipeline's event log. Fields that do not apply to
// an event type are empty.
type Event struct {
	Time     time.Time `json:"time"`
	Pipeline string    `json:"pipeline"`
	Type     EventType `json:"type"`
	// Epoch is the epoch the event is about.
	Epoch uint64 `json:"epoch,omitempty"`
	// Attempt counts attempts of the epoch, from 1.
	Attempt int `json:"attempt,omitempty"`
	// DurationMS is how long the epoch (or run) took, in milliseconds.
	DurationMS int64 `json:"duration_ms,omitempty"`
	// Sources lists the planned offset range of each source.
	Sources []SourceEvent `json:"sources,omitempty"`
	// Nodes lists what each node did in the epoch.
	Nodes []NodeEvent `json:"nodes,omitempty"`
	// Stages lists how long each step of a committed epoch took, in
	// order: plan, offset_log, read, compute, write, checkpoint (see
	// StageEvent).
	Stages []StageEvent `json:"stages,omitempty"`
	// Tables lists what each table committed, with expectation counts.
	Tables []TableEvent `json:"tables,omitempty"`
	// Cause says why a full refresh happened: "requested" (FullRefresh)
	// or "upstream <pipeline>" (the cascade from a refreshed upstream). On
	// epoch events it is "recompute" for a recompute by difference. On a
	// run_started event it is why the update runs, from
	// RunOptions.Cause.
	Cause string `json:"cause,omitempty"`
	// Reason is the longer reason a run_started event's update runs, from
	// RunOptions.Reason: the words whoever asked for it used. It is on
	// the event so that a reader of the log alone can tell why an update
	// ran, without being in the process that asked for it.
	Reason string `json:"reason,omitempty"`
	// Settings is, on a run_started event, what RunOptions.Settings
	// named: the settings the update ran with.
	Settings string `json:"settings,omitempty"`
	// Actor is, on a run_started event, what RunOptions.Actor named: who
	// asked for the update. Empty when the service started it on its own.
	Actor string `json:"actor,omitempty"`
	// RunAs is, on a run_started event, what RunOptions.RunAs named: the
	// identity the update ran as.
	RunAs string `json:"run_as,omitempty"`
	// FullRefresh is set on a run_started event of an update that was
	// asked to rebuild the pipeline from the start of its sources
	// (RunOptions.FullRefresh). The full_refresh event reports the
	// refresh that actually ran; this field reports what was asked, which
	// a refresh that ends up waiting never reaches.
	FullRefresh bool `json:"full_refresh,omitempty"`
	// Table and Source name what a table_decision or schema_changed event
	// is about. On an epoch_failed event, Table is the table whose rule
	// or operator failed, when the engine can tell, and Operator is the
	// operator, such as "project (amount / quantity) AS price" or
	// "gate amounts".
	Table    string `json:"table,omitempty"`
	Source   string `json:"source,omitempty"`
	Operator string `json:"operator,omitempty"`
	// Decision is the decision of a table_decision event.
	Decision Decision `json:"decision,omitempty"`
	// Schema is the schema after a schema_changed event, as text.
	Schema string `json:"schema,omitempty"`
	// Changes lists the schema changes of a schema_changed event.
	Changes []string `json:"changes,omitempty"`
	Message string   `json:"message,omitempty"`
	Error   string   `json:"error,omitempty"`
	// ErrorKind says where a failure came from, so a reader does not have
	// to match on the text of Error. See the ErrorKind constants.
	ErrorKind string `json:"error_kind,omitempty"`
	// Metrics holds what the process did during a committed epoch.
	Metrics *EpochMetrics `json:"metrics,omitempty"`
	// Measured and Maintenance describe a table_maintenance event: the
	// size the engine measured, and what each action it chose did.
	Measured    *table.Stats       `json:"measured,omitempty"`
	Maintenance []MaintenanceEvent `json:"maintenance,omitempty"`
	// Budget carries an epoch's resource use and the breaches of a cost
	// budget. It is set on the budget_* events and nowhere else.
	Budget *BudgetEvent `json:"budget,omitempty"`
}

// BudgetEvent is what a cost budget writes to the event log: an epoch's
// usage on a budget_usage event, and the breach that caused a
// budget_warned, _throttled, _paused or _failed event.
//
// Every field is a number or a name, never a sentence, so that a reader
// counting breaches or rebuilding window totals never has to match on
// text. Message holds the sentence.
type BudgetEvent struct {
	// Usage is what the epoch used, by dimension, on a budget_usage event.
	// A dimension the budget does not name is absent, because the engine
	// did not measure it.
	Usage budget.Usage `json:"usage,omitempty"`
	// Limit is the limit a breach event is about, as declared.
	Limit budget.Limit `json:"limit,omitzero"`
	// Used is the window total measured, and Ratio is it over the limit.
	Used  float64 `json:"used,omitempty"`
	Ratio float64 `json:"ratio,omitempty"`
	// Action is what the engine did, and OverLimit is false when only the
	// warn threshold was passed.
	Action    budget.Action `json:"action,omitempty"`
	OverLimit bool          `json:"over_limit,omitempty"`
	// Estimated repeats Dimension.Estimated: CPU and memory are
	// process-wide figures, so a per-pipeline reading of them is an
	// estimate. Every reader that shows the number shows this too.
	Estimated bool `json:"estimated,omitempty"`
	// WindowEnd is when the window resets, zero for the epoch window.
	WindowEnd time.Time `json:"window_end,omitzero"`
	// Detail says more where there is more to say, such as how much of a
	// storage reading is versions kept for time travel.
	Detail string `json:"detail,omitempty"`
	// Status is where every limit of the budget stands after the event.
	Status []budget.Status `json:"status,omitempty"`
}

// MaintenanceEvent is what one maintenance action did.
type MaintenanceEvent struct {
	// Action is a table.Action (optimize, checkpoint, clean_log or
	// vacuum), or the table.Tier that dropped old history
	// (expire_snapshots or remove_orphans).
	Action string `json:"action"`
	// Version is the version the action wrote, 0 when it wrote none.
	Version int64 `json:"version,omitempty"`
	// Files is how many files the action wrote, recorded or deleted, and
	// Bytes how many bytes it wrote or freed. Entries is how many log
	// entries a clean_log deleted.
	Files      int   `json:"files,omitempty"`
	Bytes      int64 `json:"bytes,omitempty"`
	Entries    int   `json:"entries,omitempty"`
	DurationMS int64 `json:"duration_ms"`
}

// SourceEvent is the planned range (From, To] of one source, and on a
// committed epoch what reading that range cost.
type SourceEvent struct {
	Name string `json:"name"`
	From []byte `json:"from"`
	To   []byte `json:"to"`
	// Rows is the changes the epoch read from the source and Bytes the
	// size of the data it read; Bytes is 0 when the source cannot say.
	// ReadNS is how long the read took, in nanoseconds: a small read from
	// a fast source takes less than a microsecond, so coarser units would
	// record it as nothing. They are set on epoch_committed; an
	// epoch_planned event carries only the range.
	Rows            int64 `json:"rows,omitempty"`
	Bytes           int64 `json:"bytes,omitempty"`
	ReadNS          int64 `json:"read_ns,omitempty"`
	Retries         int64 `json:"retries,omitempty"`
	SkippedRecords  int64 `json:"skipped_records,omitempty"`
	SkippedSegments int64 `json:"skipped_segments,omitempty"`
	SkippedFiles    int64 `json:"skipped_files,omitempty"`
}

// The kinds of ErrorKind: where the failure happened.
const (
	ErrorKindSource      = "source"      // reading a source, or asking it for its latest offset
	ErrorKindCompute     = "compute"     // running the dataflow graph
	ErrorKindTable       = "table"       // committing a table
	ErrorKindSink        = "sink"        // committing an extra sink
	ErrorKindState       = "state"       // saving or restoring the operator state
	ErrorKindCheckpoint  = "checkpoint"  // writing the offset log or the commit record
	ErrorKindExpectation = "expectation" // an expectation with the fail policy
	ErrorKindGate        = "gate"        // a table-level gate, or an auditor, refused the epoch
	ErrorKindSchema      = "schema"      // a schema change the pipeline cannot take
	ErrorKindContract    = "contract"    // data that breaks a declared data contract
	ErrorKindUpstream    = "upstream"    // an upstream pipeline failed
	ErrorKindWaiting     = "waiting"     // the input is not there yet (not a failure)
	ErrorKindCanceled    = "canceled"    // the run was stopped
	ErrorKindTimeout     = "timeout"     // the update ran longer than RunOptions.Timeout
	ErrorKindOther       = "other"
	// ErrorKindBudget is declared in budget.go, beside what raises it.
)

// EpochMetrics is what the process did while one epoch ran. The numbers
// are process-wide: when several pipelines run at once, each epoch reports
// the whole process over its own window. Counters (AllocBytes,
// AllocObjects, GCCycles, GCPauseNS, CPUSeconds) are the change over the
// epoch; the rest are readings at the end of it.
type EpochMetrics struct {
	HeapBytes    int64 `json:"heap_bytes"`    // live and unswept heap objects
	MappedBytes  int64 `json:"mapped_bytes"`  // all memory the Go runtime mapped
	AllocBytes   int64 `json:"alloc_bytes"`   // heap bytes allocated during the epoch
	AllocObjects int64 `json:"alloc_objects"` // heap objects allocated during the epoch
	GCCycles     int64 `json:"gc_cycles"`     // GC cycles that finished during the epoch
	// GCPauseNS is the time the world was stopped for GC. The runtime
	// keeps pauses as a histogram, so this is the sum of its buckets
	// weighted by their middles: the right order of magnitude for an
	// epoch, not an exact total.
	GCPauseNS  int64   `json:"gc_pause_ns"`
	CPUSeconds float64 `json:"cpu_seconds"` // CPU time the process used
	Goroutines int64   `json:"goroutines"`
	// InputRows is the changes the epoch read from its sources, the sum
	// of its SourceEvent.Rows (Spark's numInputRows). EpochNS is how long
	// the epoch took, from the start of its planning to its commit, and
	// TriggerNS how long passed between the start of the planning of the
	// last committed epoch and of this one: the time its input had to
	// arrive. TriggerNS is 0 for the first epoch a pipeline commits.
	InputRows int64 `json:"input_rows"`
	EpochNS   int64 `json:"epoch_ns"`
	TriggerNS int64 `json:"trigger_ns,omitempty"`
	// InputRowsPerSec is InputRows over TriggerNS, the rate the input
	// arrived at (Spark's inputRowsPerSecond); 0 when TriggerNS is.
	// ProcessedRowsPerSec is InputRows over EpochNS, the rate the epoch
	// processed it at (Spark's processedRowsPerSecond).
	InputRowsPerSec     float64 `json:"input_rows_per_sec"`
	ProcessedRowsPerSec float64 `json:"processed_rows_per_sec"`
	// Retries counts the attempts of this epoch that failed before the one
	// that committed.
	Retries int `json:"retries,omitempty"`
}

// NodeEvent is what one node did in one epoch.
type NodeEvent struct {
	ID    int    `json:"id"`
	Label string `json:"label"`
	// Rows is the number of changes in the node's output, and RowsIn the
	// number in its inputs (for a source: what it read).
	Rows   int `json:"rows"`
	RowsIn int `json:"rows_in"`
	// DurationMS, DurationUS and DurationNS are the time the node spent in
	// the epoch, in milliseconds, microseconds and nanoseconds (most nodes
	// take less than a millisecond; a node with no input, less than a
	// microsecond).
	DurationMS int64 `json:"duration_ms"`
	DurationUS int64 `json:"duration_us"`
	DurationNS int64 `json:"duration_ns"`
	// StateBytes is the size of a stateful node's saved state after the
	// epoch: its full snapshot plus the deltas written since. 0 for a
	// stateless node.
	StateBytes int64 `json:"state_bytes,omitempty"`
	// StateRows is how many entries a stateful node holds after the epoch
	// (keys, groups or rows, depending on the operator), StateRowsUpdated
	// how many the epoch added or changed and StateRowsRemoved how many it
	// dropped. All 0 for a stateless node.
	StateRows        int64 `json:"state_rows,omitempty"`
	StateRowsUpdated int64 `json:"state_rows_updated,omitempty"`
	StateRowsRemoved int64 `json:"state_rows_removed,omitempty"`
	// StateRowsExpired is how many entries the epoch dropped because a
	// watermark passed them: closed groups, join rows nothing can match
	// any more. They are not in StateRowsRemoved.
	StateRowsExpired int64 `json:"state_rows_expired,omitempty"`
	// LateRows, on a table's watermark node, is how many rows the epoch
	// dropped because they came after the watermark (or had no time).
	LateRows int64 `json:"late_rows,omitempty"`
	// StateCommitNS is how long writing the node's state took at the
	// end of the epoch: encoding it and handing its file to storage
	// (Spark's commitTimeMs). The flush that makes the epoch durable is
	// shared by every node and counts in the checkpoint stage. 0 when the
	// node keeps no state or its state did not change.
	StateCommitNS int64 `json:"state_commit_ns,omitempty"`
	// AllocBytes and AllocObjects are the heap bytes and objects the node
	// allocated in the epoch. They are 0 unless the engine runs with
	// MeasureAllocations.
	AllocBytes   uint64 `json:"alloc_bytes,omitempty"`
	AllocObjects uint64 `json:"alloc_objects,omitempty"`
	// Origin says where the node's output came from, when the node did
	// not compute it: in a recompute by difference, the nodes of the
	// tables that are kept are not run from the beginning (see
	// NodeOrigin). Empty for a node that ran.
	Origin NodeOrigin `json:"origin,omitempty"`
}

// NodeOrigin says where a node's output came from in an epoch in which the
// node did not run.
type NodeOrigin string

const (
	// NodeStoredRows: the node is a kept table read by a recomputed one;
	// its output is the table's stored rows (Rows counts them), read from
	// the table, not from its sources.
	NodeStoredRows NodeOrigin = "stored_table_rows"
	// NodeSkipped: the node belongs to a kept table and did not run at
	// all in the epoch (no source had new data for the kept tables). A
	// kept table's node that ran over the epoch's new data, even with no
	// rows, reports that run with an empty Origin.
	NodeSkipped NodeOrigin = "skipped"
)

// StageEvent is the time one step of an epoch took. The steps are:
//
//   - plan: find the new data of each source (Spark's latestOffset).
//   - offset_log: write the plan to the offset log (Spark's walCommit).
//     An epoch whose plan an earlier run wrote has no offset_log step.
//   - read: read the sources' new data.
//   - compute: run the graph.
//   - write: commit the tables and their extra sinks.
//   - checkpoint: save the operator state and write the commit record.
//
// For a retried epoch they are the times of the attempt that committed
// (plan is the time of the planning, done once).
type StageEvent struct {
	Name       string `json:"name"`
	DurationMS int64  `json:"duration_ms"`
	DurationUS int64  `json:"duration_us"`
	// AllocBytes and AllocObjects are the heap bytes and objects the step
	// allocated. They are 0 unless the engine runs with
	// MeasureAllocations.
	AllocBytes   uint64 `json:"alloc_bytes,omitempty"`
	AllocObjects uint64 `json:"alloc_objects,omitempty"`
}

// TableEvent is what one table committed in one epoch.
type TableEvent struct {
	Name string `json:"name"`
	// Rows is the number of changes in the table's delta.
	Rows int `json:"rows"`
	// Added and Removed sum the positive and the negative weights of the
	// delta (Removed is positive): an update counts once in each.
	Added   int64 `json:"added"`
	Removed int64 `json:"removed"`
	// Version is the table version written, when Committed.
	Version int64 `json:"version,omitempty"`
	// Committed is false when the delta was empty or when the table already
	// had this epoch (a replay).
	Committed    bool               `json:"committed"`
	Expectations []ExpectationEvent `json:"expectations,omitempty"`
	// Gates is what each table-level rule measured over the table this
	// epoch leaves behind.
	Gates []GateEvent `json:"gates,omitempty"`
	// Quarantined is the added rows the table's Quarantine expectations
	// kept out of it, counted once per row, and QuarantineVersion the
	// version its quarantine table got for them, 0 when it wrote none.
	Quarantined       int64 `json:"quarantined,omitempty"`
	QuarantineVersion int64 `json:"quarantine_version,omitempty"`
	// Dropped is the added rows the table's Drop expectations kept out of
	// it, counted once per row. It is not the sum of the rules' own
	// Dropped counts: a row that breaks two rules is one row kept out, but
	// counts against each rule it broke.
	Dropped int64 `json:"dropped,omitempty"`
	// Recomputed is set for a table that a recompute by difference
	// recomputed: RowsComputed is the size of the table's recomputed
	// contents, and Rows the size of the difference written. The other
	// tables of a recompute epoch (unchanged, new_data_only) leave it
	// false.
	Recomputed   bool `json:"recomputed,omitempty"`
	RowsComputed int  `json:"rows_computed,omitempty"`
	// DurationMS is how long the table's commit took (the table and its
	// extra sinks). BytesWritten is what the commit wrote to the table's
	// location: data files and log. It is 0 when nothing was committed.
	DurationMS   int64 `json:"duration_ms"`
	BytesWritten int64 `json:"bytes_written"`
	// BytesData and BytesLog split BytesWritten into the data files and
	// the log entry. FilesAdded and FilesRemoved count the data files the
	// commit added and removed. RowsTotal is the table's live rows after
	// the commit, -1 when the writer cannot tell.
	BytesData    int64 `json:"bytes_data,omitempty"`
	BytesLog     int64 `json:"bytes_log,omitempty"`
	FilesAdded   int   `json:"files_added,omitempty"`
	FilesRemoved int   `json:"files_removed,omitempty"`
	RowsTotal    int64 `json:"rows_total,omitempty"`

	schema *row.Schema // a dynamic table's schema after the epoch
}

// ExpectationEvent counts the rows that passed and failed one expectation in
// one epoch.
type ExpectationEvent struct {
	Name   string `json:"name"`
	Policy string `json:"policy"`
	Passed int64  `json:"passed"`
	Failed int64  `json:"failed"`
	// Dropped counts the failed rows that were kept out of the table,
	// which is every failed row when Policy is "drop" and none otherwise.
	// A "fail" policy stops the epoch, so it writes no rows at all.
	Dropped int64 `json:"dropped,omitempty"`
	// Quarantined counts the failed rows that were kept out of the table
	// and written to its quarantine table, which is every failed row when
	// Policy is "quarantine" and none otherwise.
	Quarantined int64 `json:"quarantined,omitempty"`
}

// GateEvent is what one table-level rule measured over the table an epoch
// leaves behind. It is recorded for a committed epoch and for an epoch a
// gate refused, so a stopped pipeline explains itself from the log alone,
// and for a check of the stored tables (EventChecksRun).
type GateEvent struct {
	Name string `json:"name"`
	// Kind is what the gate measures: "row_count", "unique", "range",
	// "outliers_iqr", "schema_matches" or "reconcile".
	Kind string `json:"kind"`
	// Rule is what Value was checked against, such as
	// "row_count() BETWEEN 1 AND 10".
	Rule string `json:"rule"`
	// Levels is the gate's grading as SQL writes it, such as
	// "WARN AT 1 THEN LOG ERROR AT 0.05 THEN FAIL UPDATE".
	Levels string `json:"levels"`
	// Blocking says whether the gate may stop the update (it is not
	// declared NON BLOCKING).
	Blocking bool `json:"blocking"`
	// Passed says whether the gate reached no level.
	Passed bool `json:"passed"`
	// Value is the measured figure: the table's live rows for a row_count
	// gate, the keys held more than once for a unique gate, the rows that
	// break a range or outliers_iqr gate, and 1 when a schema_matches or
	// reconcile gate fails.
	Value int64 `json:"value"`
	// Failing of Units is what the levels judge: rows, keys, or the table
	// as one unit.
	Failing int64 `json:"failing"`
	Units   int64 `json:"units"`
	// Severity is the highest level reached ("warn", "error",
	// "critical"), and Action that level's action ("log", "fail_update",
	// "quarantine", "pause_pipeline"). Both are empty when Passed.
	Severity string `json:"severity,omitempty"`
	Action   string `json:"action,omitempty"`
	// Detail names an example of the breach when the epoch produced one,
	// or says what was compared.
	Detail string `json:"detail,omitempty"`
	// Quarantined is the rows a QUARANTINE action kept out of the table.
	Quarantined int64 `json:"quarantined,omitempty"`
	// Error is why the gate could not be measured; it then reaches no
	// level and is not Passed.
	Error string `json:"error,omitempty"`
}

// eventLog sends events to slog and buffers them for the JSON Lines files
// under <checkpoints>/<pipeline>/events/. Each flush writes one new file
// (object stores cannot append), named <run>-<seq>.jsonl. The history then
// merges the files and deletes expired ones.
type eventLog struct {
	pipeline string
	log      *slog.Logger
	run      string // run id: start time of Engine.Run
	on       func(Event)
	mask     func(string) string   // nil leaves the text as it is
	flushed  func(pipeline string) // called after a flush lands, if set
	history  *eventHistory         // nil leaves every file where it is

	// onMu serialises the calls to on. Most events come from the
	// pipeline's own goroutine, but a managed table's maintenance runs on
	// its own (see maintainer), and a watcher of one pipeline should not
	// have to expect two of its events at once.
	onMu sync.Mutex

	mu     sync.Mutex
	bucket storage.Bucket // the pipeline's checkpoint directory
	seq    int
	buf    []Event
	held   *Event // kept back by hold, nil if none
}

// newEventLog returns the event log of a pipeline whose checkpoint
// directory is bucket.
func newEventLog(cfg config, pipeline string, bucket storage.Bucket, runID string) *eventLog {
	return &eventLog{pipeline: pipeline, log: cfg.log, run: runID, bucket: bucket, on: cfg.onEvent, mask: cfg.mask, flushed: cfg.onFlush,
		history: newEventHistory(bucket, pipeline, cfg.log, cfg.eventRetention)}
}

// lastRun is the time, in Unix nanoseconds, of the newest run id.
var lastRun atomic.Int64

// newRunID returns the id of a new run: its start time, made later than
// every earlier run id of this process. Event files are named after the
// run, so two runs with the same id would overwrite each other's events.
// That happens when they start within one tick of the clock, which on
// Windows is about half a millisecond.
func newRunID() string {
	for {
		last := lastRun.Load()
		now := max(time.Now().UnixNano(), last+1)
		if lastRun.CompareAndSwap(last, now) {
			return time.Unix(0, now).UTC().Format("20060102T150405.000000000Z")
		}
	}
}

// emit records an event, after the one hold kept back, if any.
func (events *eventLog) emit(event Event) {
	if held := events.take(); held != nil {
		events.record(*held)
	}
	events.record(event)
}

// hold keeps an event back: the next emit writes it first, and drop
// discards it. It is how a run that may turn out to write nothing at all
// keeps its opening event in place when it does write something. A run
// resolves its held event before it flushes, so the hold never reorders
// what a file holds.
func (events *eventLog) hold(event Event) {
	event.Pipeline = events.pipeline
	if event.Time.IsZero() {
		event.Time = time.Now().UTC()
	}
	events.mu.Lock()
	defer events.mu.Unlock()
	events.held = &event
}

// drop discards the held event, if there is one.
func (events *eventLog) drop() { events.take() }

// take removes the held event and returns it, nil if there is none.
func (events *eventLog) take() *Event {
	events.mu.Lock()
	defer events.mu.Unlock()
	held := events.held
	events.held = nil
	return held
}

// record is emit without the held event.
func (events *eventLog) record(event Event) {
	event.Pipeline = events.pipeline
	if event.Time.IsZero() {
		event.Time = time.Now().UTC()
	}
	event = masking.Strings(event, events.mask)
	events.slog(event)
	if events.on != nil {
		events.onMu.Lock()
		events.on(event)
		events.onMu.Unlock()
	}
	events.mu.Lock()
	events.buf = append(events.buf, event)
	events.mu.Unlock()
}

// slog writes one event to the logger.
func (l *eventLog) slog(ev Event) {
	level := slog.LevelInfo
	switch ev.Type {
	case EventEpochFailed, EventRunFailed:
		level = slog.LevelError
	case EventEpochRetry, EventBudgetWarned, EventBudgetThrottled, EventBudgetPaused:
		level = slog.LevelWarn
	case EventBudgetFailed:
		level = slog.LevelError
	case EventEpochSkipped, EventEpochStarted, EventEpochPlanned, EventBudgetUsage:
		level = slog.LevelDebug
	}
	if ev.Type == EventTableMaintenance && ev.Error != "" {
		level = slog.LevelWarn
	}
	ctx := context.Background()
	if !l.log.Enabled(ctx, level) {
		return
	}
	attrs := []slog.Attr{slog.String("pipeline", ev.Pipeline)}
	if ev.Epoch != 0 {
		attrs = append(attrs, slog.Uint64("epoch", ev.Epoch))
	}
	if ev.Attempt != 0 {
		attrs = append(attrs, slog.Int("attempt", ev.Attempt))
	}
	if ev.DurationMS != 0 {
		attrs = append(attrs, slog.Int64("duration_ms", ev.DurationMS))
	}
	for _, t := range ev.Tables {
		ta := []any{slog.Int("rows", t.Rows), slog.Bool("committed", t.Committed)}
		for _, x := range t.Expectations {
			ta = append(ta, slog.Group("expect_"+x.Name, "passed", x.Passed, "failed", x.Failed))
		}
		attrs = append(attrs, slog.Group("table_"+t.Name, ta...))
	}
	if len(ev.Nodes) > 0 && l.log.Enabled(ctx, slog.LevelDebug) {
		na := make([]any, 0, len(ev.Nodes))
		for _, n := range ev.Nodes {
			na = append(na, slog.Int(fmt.Sprintf("%d %s", n.ID, n.Label), n.Rows))
		}
		attrs = append(attrs, slog.Group("nodes", na...))
	}
	if ev.Table != "" {
		attrs = append(attrs, slog.String("table", ev.Table))
	}
	if ev.Source != "" {
		attrs = append(attrs, slog.String("source", ev.Source))
	}
	if ev.Decision != "" {
		attrs = append(attrs, slog.String("decision", string(ev.Decision)))
	}
	if len(ev.Changes) > 0 {
		attrs = append(attrs, slog.Any("changes", ev.Changes))
	}
	if ev.Cause != "" {
		attrs = append(attrs, slog.String("cause", ev.Cause))
	}
	if ev.Message != "" {
		attrs = append(attrs, slog.String("message", ev.Message))
	}
	if ev.Error != "" {
		attrs = append(attrs, slog.String("error", ev.Error))
	}
	if ev.ErrorKind != "" {
		attrs = append(attrs, slog.String("error_kind", ev.ErrorKind))
	}
	l.log.LogAttrs(ctx, level, "engine: "+string(ev.Type), attrs...)
}

// maxPendingEvents caps what flush keeps when a write fails. Events are
// kept so that one unlucky write does not erase the record of a run, but
// a backend that stays broken must not grow the buffer without end: past
// the cap the oldest go, and the log says how many.
const maxPendingEvents = 10000

// flush writes the buffered events to a new file. The event log must never
// stop a pipeline, so trouble is logged rather than returned: an event
// that cannot be encoded is skipped on its own, and a write that fails
// leaves its events buffered for the next flush to write again, under a
// new key. A failed write that nonetheless left something behind can so
// be read twice; a duplicated event is plain to see, a lost one is not.
func (l *eventLog) flush(ctx context.Context) {
	l.mu.Lock()
	run, pending := l.run, len(l.buf) > 0
	l.mu.Unlock()
	if l.history != nil && pending {
		run = l.history.open(ctx, run)
	}
	l.mu.Lock()
	b, evs := l.bucket, l.buf
	if b == nil || len(evs) == 0 {
		l.mu.Unlock()
		return
	}
	l.buf = nil
	l.run = run
	l.seq++
	key := fmt.Sprintf("%s%s-%08d.jsonl", eventsDir, l.run, l.seq)
	l.mu.Unlock()

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	encoded := 0
	written := eventObject{key: key, first: key, last: key, endsKnown: true}
	for _, ev := range evs {
		// Encode writes nothing when it fails, so an event that cannot be
		// encoded costs only itself: the rest of the batch is still a
		// true record of the run. No Event field can fail to encode
		// today; this is here so that a field added later cannot quietly
		// empty the log.
		if err := enc.Encode(ev); err != nil {
			l.log.Warn("engine: encode event", "pipeline", l.pipeline, "type", ev.Type, "error", err)
			continue
		}
		encoded++
		if ev.Type.endsUpdate() {
			written.ends = append(written.ends, EventPosition{Key: key, Line: encoded})
		}
		if ev.Time.After(written.newest) {
			written.newest = ev.Time
		}
	}
	if encoded == 0 {
		return
	}
	written.size = int64(buf.Len())
	if err := b.Put(ctx, key, &buf); err != nil {
		l.log.Warn("engine: write event log", "pipeline", l.pipeline, "key", key, "error", err)
		l.keep(evs)
		return
	}
	if l.flushed != nil {
		l.flushed(l.pipeline)
	}
	if l.history != nil {
		l.history.added(ctx, written)
	}
}

// keep puts events back in front of the buffer, for the next flush to
// write, and drops the oldest past maxPendingEvents.
func (eventLog *eventLog) keep(evs []Event) {
	eventLog.mu.Lock()
	defer eventLog.mu.Unlock()
	eventLog.buf = append(evs, eventLog.buf...)
	if over := len(eventLog.buf) - maxPendingEvents; over > 0 {
		eventLog.buf = eventLog.buf[over:]
		eventLog.log.Warn("engine: event log is backed up", "pipeline", eventLog.pipeline, "dropped", over)
	}
}

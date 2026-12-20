package observe

import "time"

// This file holds the run model (plan §3): the types the recorder builds
// from engine events and the server returns as JSON. It is the API
// contract of the dashboard (server/API.md has an example of every
// endpoint). JSON names are snake_case; times are RFC 3339 in UTC;
// durations are milliseconds. Update ids are JSON strings of digits.

// UpdateState is the state of an update.
type UpdateState string

// The update states.
const (
	UpdateQueued    UpdateState = "queued"
	UpdateRunning   UpdateState = "running"
	UpdateCompleted UpdateState = "completed"
	UpdateFailed    UpdateState = "failed"
	UpdateCanceled  UpdateState = "canceled"
	// UpdateWaiting: the run ended because the input is not there yet
	// (Message says what it waits for). It is not a failure.
	UpdateWaiting UpdateState = "waiting"
)

// Done reports whether the update has ended.
func (s UpdateState) Done() bool {
	return s == UpdateCompleted || s == UpdateFailed || s == UpdateCanceled || s == UpdateWaiting
}

// The causes of an update.
const (
	CauseSchedule    = "schedule"     // the trigger's time came (every, cron)
	CauseNewData     = "new_data"     // a poll found new input (every, continuous)
	CauseManual      = "manual"       // run now from the API or dashboard
	CauseStartup     = "startup"      // the service started
	CauseUpstream    = "upstream"     // an upstream pipeline committed a table it reads
	CauseFullRefresh = "full_refresh" // a full refresh was asked for (manual or cascade)
	CauseOnce        = "once"         // the once trigger (CLI)
	CauseRun         = "run"          // an engine run seen without a scheduler
)

// Expectations sums the rows that passed and failed expectations.
type Expectations struct {
	Passed int64 `json:"passed"`
	Failed int64 `json:"failed"`
	// Dropped counts the rows that a drop rule kept out of their table,
	// once per row: a row that broke two rules is one row kept out, and
	// counts once here while counting against each rule it broke.
	Dropped int64 `json:"dropped"`
}

// SourceRead is what one update read from one source.
type SourceRead struct {
	Name string `json:"name"`
	// Rows is the changes read, Bytes their size (0 when the source
	// cannot say) and ReadNS the time spent reading. The time is in
	// nanoseconds because a read from a warm local source takes less than
	// a microsecond, and milliseconds would report it as nothing.
	Rows            int64 `json:"rows"`
	Bytes           int64 `json:"bytes"`
	ReadNS          int64 `json:"read_ns"`
	Retries         int64 `json:"retries,omitempty"`
	SkippedRecords  int64 `json:"skipped_records,omitempty"`
	SkippedSegments int64 `json:"skipped_segments,omitempty"`
	SkippedFiles    int64 `json:"skipped_files,omitempty"`
	// RowsPerSec is Rows over the time spent reading them.
	RowsPerSec float64 `json:"rows_per_sec"`
	// Offset describes the offset the update read up to, such as
	// "12 files" or "version 7".
	Offset string `json:"offset,omitempty"`
}

// ProcessStats is what the process did while an update ran. The numbers
// are process-wide, so when several pipelines run at once they overlap;
// they say what the machine was doing, not what this update alone did.
// The counters add up the update's epochs; HeapBytes, MappedBytes and
// Goroutines are the reading at the end of its last epoch.
type ProcessStats struct {
	HeapBytes     int64 `json:"heap_bytes"`
	PeakHeapBytes int64 `json:"peak_heap_bytes"` // the largest heap seen at the end of an epoch
	MappedBytes   int64 `json:"mapped_bytes"`    // memory the Go runtime mapped
	AllocBytes    int64 `json:"alloc_bytes"`     // heap bytes allocated during the update
	AllocObjects  int64 `json:"alloc_objects"`
	GCCycles      int64 `json:"gc_cycles"`
	// GCPauseNS is read from the runtime's pause histogram, so it is an
	// estimate of the order of magnitude, not an exact total.
	GCPauseNS  int64   `json:"gc_pause_ns"`
	CPUSeconds float64 `json:"cpu_seconds"`
	Goroutines int64   `json:"goroutines"`
	// InputRows, EpochNS and TriggerNS add up the epochs' own (see
	// engine.EpochMetrics). InputRowsPerSec is InputRows over TriggerNS,
	// counting only the epochs that had a trigger interval, and
	// ProcessedRowsPerSec is InputRows over EpochNS: Spark's
	// inputRowsPerSecond and processedRowsPerSecond over the update.
	InputRows           int64   `json:"input_rows"`
	EpochNS             int64   `json:"epoch_ns"`
	TriggerNS           int64   `json:"trigger_ns"`
	InputRowsPerSec     float64 `json:"input_rows_per_sec"`
	ProcessedRowsPerSec float64 `json:"processed_rows_per_sec"`
	// triggeredRows is InputRows of the epochs that had a trigger
	// interval: InputRowsPerSec's numerator.
	triggeredRows int64
}

// Update is one run of a pipeline (one Engine.RunPipeline: one or more epochs, a
// full refresh or a recompute by difference).
//
// The list endpoints return updates without Flows, Spans and Events.
type Update struct {
	Pipeline string `json:"pipeline"`
	ID       int64  `json:"id,string"` // per pipeline, counts up from 1, survives restarts
	Cause    string `json:"cause"`
	// Reason says why the update ran, such as "woken by ingest
	// (page_views)" or "full refresh of upstream ingest".
	Reason  string      `json:"reason,omitempty"`
	Trigger string      `json:"trigger"` // the pipeline's trigger as text, such as "every 30s"
	State   UpdateState `json:"state"`
	// FullRefresh is set when the update rebuilt the pipeline from the
	// beginning of its sources.
	FullRefresh bool `json:"full_refresh,omitempty"`
	// SettingsHash is the content hash of the effective settings the update
	// ran with, such as "a3f9…": `stream serve` keeps each such record
	// under its hash (GET /api/pipelines/{p}/settings/records/{hash}).
	// Empty when the update named none (an engine run without a service).
	SettingsHash string `json:"settings_hash,omitempty"`
	// Actor names who asked for the update, such as the name of the API
	// token a person used to run it. Empty when the service started it on
	// its own (a schedule, new data, an upstream).
	Actor string `json:"actor,omitempty"`
	// RunAs names the identity the update ran as (ADR-0039): what its
	// SQL could read, whoever the Actor was. Empty when the update named
	// none (an engine run without a service).
	RunAs string `json:"run_as,omitempty"`

	Queued     time.Time  `json:"queued"`
	Started    *time.Time `json:"started"`
	Ended      *time.Time `json:"ended"`
	DurationMS int64      `json:"duration_ms"` // so far, while running
	ElapsedMS  int64      `json:"elapsed_ms,omitempty"`

	// Epochs are the epochs the update committed: the first 50 and the
	// last 50 when there are more (EpochsElided counts the ones left
	// out). FirstEpoch and LastEpoch are the first and last committed.
	Epochs       []uint64 `json:"epochs,omitempty"`
	EpochsElided int      `json:"epochs_elided,omitempty"`
	FirstEpoch   uint64   `json:"first_epoch,omitempty"`
	LastEpoch    uint64   `json:"last_epoch,omitempty"`
	Rows         int64    `json:"rows"`         // changes written to all tables
	RowsAdded    int64    `json:"rows_added"`   // sum of positive weights
	RowsRemoved  int64    `json:"rows_removed"` // sum of negative weights, positive
	RowsRead     int64    `json:"rows_read"`    // changes read from sources
	BytesRead    int64    `json:"bytes_read"`   // their size, where the sources can say
	BytesWritten int64    `json:"bytes_written"`
	Retries      int      `json:"retries"`
	// Failures counts the epochs of the update that failed (a retried
	// attempt counts in Retries, not here); ErrorKind says where the last
	// failure came from (engine.ErrorKind*).
	Failures     int          `json:"failures"`
	ErrorKind    string       `json:"error_kind,omitempty"`
	Expectations Expectations `json:"expectations"`
	// Sources is what the update read from each of its sources.
	Sources []SourceRead `json:"sources"`
	// Process is what the process did while the update ran; null when the
	// engine reported no process metrics (an older event log).
	Process *ProcessStats `json:"process,omitempty"`
	// Recomputed and SchemaChanges name the tables that were recomputed
	// (by difference) and whose schema changed in the update.
	Recomputed    []string `json:"recomputed"`
	SchemaChanges []string `json:"schema_changes"`

	FlowsDone  int     `json:"flows_done"`
	FlowsTotal int     `json:"flows_total"`
	Progress   float64 `json:"progress"` // 0..1

	Message string `json:"message,omitempty"` // waiting reason, recompute reasons
	Error   string `json:"error,omitempty"`
	// Checks counts the update's gates by the level they reached, as its
	// last epoch measured them; absent when no table has a gate.
	Checks *CheckSummary `json:"checks,omitempty"`
	// Failure says where a failed update failed, with the failing table's
	// compiled SQL and plan beside the engine's error. Detail only.
	Failure *Failure `json:"failure,omitempty"`

	// Detail only.
	Flows  []Flow  `json:"flows,omitempty"`
	Spans  []Span  `json:"spans,omitempty"`
	Events []Event `json:"events,omitempty"`
	// EventsElided counts the events left out of Events (it keeps the
	// first 500 and the last 500).
	EventsElided int `json:"events_elided,omitempty"`
}

// Summary returns u without Flows, Spans, Events and Failure.
func (u Update) Summary() Update {
	u.Flows, u.Spans, u.Events, u.Failure = nil, nil, nil, nil
	return u
}

// FlowState is the state of a flow inside an update.
type FlowState string

// The flow states.
const (
	FlowQueued    FlowState = "queued"
	FlowRunning   FlowState = "running"
	FlowCompleted FlowState = "completed"
	FlowFailed    FlowState = "failed"
	FlowSkipped   FlowState = "skipped" // nothing to do, or the update ended before it ran
)

// Decision is the decision for a table in an update. Kind is new,
// unchanged, schema_grew, recompute, new_data_only or breaking
// (engine.Decision), or full_refresh. Every flow of an update that ran has
// one: the engine decides when it compiles the pipeline; in later updates
// a table is unchanged, or schema_grew when its schema grew in the update
// (the latest decision wins). In a full refresh every table that ran is
// full_refresh, with the update's reason.
type Decision struct {
	Kind   string `json:"kind"`
	Reason string `json:"reason,omitempty"`
	// UpdateID and Time are set in Table.Decisions.
	UpdateID int64      `json:"update_id,string,omitempty"`
	Time     *time.Time `json:"time,omitempty"`
}

// Flow is one table's work inside an update.
type Flow struct {
	Table string    `json:"table"`
	Kind  string    `json:"kind"`  // a table kind constant
	Layer string    `json:"layer"` // bronze, silver or gold: depth in the pipeline DAG
	State FlowState `json:"state"`

	Decision   *Decision `json:"decision,omitempty"`
	Recomputed bool      `json:"recomputed,omitempty"`

	// StartMS is when the flow started, in ms after the update started.
	StartMS    int64   `json:"start_ms"`
	DurationMS int64   `json:"duration_ms"`
	Progress   float64 `json:"progress"`
	// Stage is the running stage, while running.
	Stage  string  `json:"stage,omitempty"`
	Stages []Stage `json:"stages"`

	Rows         int64   `json:"rows"` // changes written
	RowsAdded    int64   `json:"rows_added"`
	RowsRemoved  int64   `json:"rows_removed"`
	RowsRead     int64   `json:"rows_read"`               // changes read by its scans
	RowsComputed int64   `json:"rows_computed,omitempty"` // recompute: size of the full new contents
	Bytes        int64   `json:"bytes"`                   // bytes written: data files plus log
	Versions     []int64 `json:"versions,omitempty"`      // table versions written
	// BytesData and BytesLog split Bytes into the data files and the log
	// entries. FilesAdded and FilesRemoved count the data files the
	// update's commits added and removed. RowsTotal is the table's live
	// rows after its last commit in the update (0 when it did not write).
	BytesData    int64 `json:"bytes_data"`
	BytesLog     int64 `json:"bytes_log"`
	FilesAdded   int   `json:"files_added"`
	FilesRemoved int   `json:"files_removed"`
	RowsTotal    int64 `json:"rows_total"`
	// Dropped is the rows the table's Drop expectations kept out of it,
	// counted once per row. The rules below each count every row they
	// rejected, so their counts can add up to more than this.
	Dropped int64 `json:"dropped"`

	Expectations []Expectation `json:"expectations"`
	// Gates are the table's gates as the update's last epoch measured
	// them: a gate is about the whole table, so the latest replaces the
	// one before.
	Gates         []Gate         `json:"gates,omitempty"`
	SchemaChanges []SchemaChange `json:"schema_changes"`
	Operators     []Operator     `json:"operators"`
	// Plan is the operator tree as indented text; SQL is the table's
	// normalized definition.
	Plan   string   `json:"plan,omitempty"`
	SQL    string   `json:"sql,omitempty"`
	Inputs []string `json:"inputs,omitempty"`
	Error  string   `json:"error,omitempty"`
}

// Stage is one step of a flow: plan, offset_log, read, compute, write, checkpoint (as
// far as the engine reports them; see the package documentation).
type Stage struct {
	Name       string `json:"name"`
	StartMS    int64  `json:"start_ms"` // after the update started
	DurationMS int64  `json:"duration_ms"`
	DurationUS int64  `json:"duration_us"`
}

// Table kinds, as Flow.Kind, GraphNode.Kind and Table.Kind.
const (
	KindStreamingTable   = "streaming_table"
	KindMaterializedView = "materialized_view"
	KindAutoCDC          = "auto_cdc"
	KindAutoCDCHistory   = "auto_cdc_history"
	KindSource           = "source"
	KindExternal         = "external" // a table of another pipeline
)

// Expectation counts the rows that passed and failed one expectation.
type Expectation struct {
	Name   string `json:"name"`
	Policy string `json:"policy"` // warn, drop, fail
	// Rule is the condition's text, such as "user_id IS NOT NULL"
	// (absent for typed pipelines, whose conditions are Go functions).
	Rule   string `json:"rule,omitempty"`
	Passed int64  `json:"passed"`
	Failed int64  `json:"failed"`
	// Dropped counts the failed rows that were kept out of the table: every
	// failed row when Policy is drop, none otherwise.
	Dropped int64 `json:"dropped"`
}

// SchemaChange is one schema_changed event of a table or a source.
type SchemaChange struct {
	Epoch   uint64   `json:"epoch"`
	Initial bool     `json:"initial,omitempty"` // the first schema, not a change
	Changes []string `json:"changes,omitempty"` // such as `compatible: add column "seq" int at 3`
	Schema  string   `json:"schema"`            // the schema after the change, as text
}

// Operator is one node of a table's compiled plan (plan.Explain), with its
// counters in an update. Operators form a DAG through Inputs.
type Operator struct {
	ID     int    `json:"id"` // unique in the flow, from 1
	Kind   string `json:"kind"`
	Label  string `json:"label"`
	Expr   string `json:"expr,omitempty"`   // expression text
	Schema string `json:"schema,omitempty"` // output columns
	Inputs []int  `json:"inputs"`
	// Node is the dataflow node that runs it; null when fused into its
	// parent.
	Node *int `json:"node"`
	// State is set for operators that keep state between epochs.
	State bool `json:"state,omitempty"`
	// RowsIn and RowsOut are the changes the node took in and gave out in
	// the update, TimeMS and TimeUS the time it took (most nodes take less
	// than 1 ms), and StateBytes the size of its saved state after the
	// last epoch (0 for a stateless node).
	RowsIn     int64 `json:"rows_in"`
	RowsOut    int64 `json:"rows_out"`
	TimeMS     int64 `json:"time_ms"`
	TimeUS     int64 `json:"time_us"`
	TimeNS     int64 `json:"time_ns"`
	StateBytes int64 `json:"state_bytes"`
	// StateRows is how many entries the operator's state holds after the
	// update's last epoch, StateRowsUpdated how many the update added or
	// changed and StateRowsRemoved how many it dropped. All 0 for an
	// operator that keeps no state.
	StateRows        int64 `json:"state_rows"`
	StateRowsUpdated int64 `json:"state_rows_updated"`
	StateRowsRemoved int64 `json:"state_rows_removed"`
	// StateRowsExpired is how many entries the update dropped because a
	// watermark passed them, and LateRows how many rows a watermark
	// dropped as late. Both 0 without a watermark.
	StateRowsExpired int64 `json:"state_rows_expired,omitempty"`
	LateRows         int64 `json:"late_rows,omitempty"`
	// StateCommitNS is the time the update spent writing the operator's
	// state at the ends of its epochs (engine.NodeEvent.StateCommitNS).
	StateCommitNS int64 `json:"state_commit_ns"`
	// Origin is where the node's output came from in the last epoch it
	// took part in: "stored_table_rows" (a kept table that a recomputed
	// table reads: its stored rows were fed in, read from the table, not
	// from files; the UI shows "read from stored table"), "skipped" (a
	// kept table's node that did not run), or absent when the node ran.
	Origin string `json:"origin,omitempty"`
}

// Span is one bar of an update's timeline. Kinds: update, epoch, stage,
// flow, operator. Spans form a tree through Parent (the ID of the parent;
// -1 for the root): update > epoch > stage (plan, offset_log, read,
// compute, write, checkpoint) and update > epoch > flow > operator.
type Span struct {
	ID         int               `json:"id"`
	Parent     int               `json:"parent"`
	Kind       string            `json:"kind"`
	Name       string            `json:"name"`
	Table      string            `json:"table,omitempty"`
	Node       *int              `json:"node,omitempty"` // operator spans: the dataflow node
	Epoch      uint64            `json:"epoch,omitempty"`
	StartMS    int64             `json:"start_ms"` // after the update started
	DurationMS int64             `json:"duration_ms"`
	DurationUS int64             `json:"duration_us,omitempty"`
	DurationNS int64             `json:"duration_ns,omitempty"` // operator spans
	State      string            `json:"state,omitempty"`
	Attrs      map[string]string `json:"attrs,omitempty"`
}

// Event is one engine event as the server sends it, with the update it
// belongs to. GET /api/log lists them; SSE sends them as "event" messages.
type Event struct {
	Seq        int64     `json:"seq"` // server-wide sequence
	Time       time.Time `json:"time"`
	Pipeline   string    `json:"pipeline"`
	UpdateID   int64     `json:"update_id,string,omitempty"`
	Type       string    `json:"type"`  // engine.EventType
	Level      string    `json:"level"` // debug, info, warn, error
	Epoch      uint64    `json:"epoch,omitempty"`
	Attempt    int       `json:"attempt,omitempty"`
	DurationMS int64     `json:"duration_ms,omitempty"`
	Table      string    `json:"table,omitempty"`
	Source     string    `json:"source,omitempty"`
	Decision   string    `json:"decision,omitempty"`
	Cause      string    `json:"cause,omitempty"`
	Rows       int64     `json:"rows,omitempty"` // changes written, for epoch_committed
	Changes    []string  `json:"changes,omitempty"`
	Message    string    `json:"message,omitempty"`
	Error      string    `json:"error,omitempty"`
	// ErrorKind says where a failure came from, so a reader need not match
	// on the text of Error: source, compute, table, sink, state,
	// checkpoint, expectation, schema, upstream, waiting, canceled, other.
	ErrorKind string `json:"error_kind,omitempty"`
	// Actor names who asked for what the event reports, such as the name
	// of the API token used to pause a pipeline or save its settings.
	// Empty when the service acted on its own.
	Actor string `json:"actor,omitempty"`
}

// PipelineState is the state of a pipeline in the service.
type PipelineState string

// The pipeline states.
const (
	PipelineIdle      PipelineState = "idle"      // waiting for its next check
	PipelineQueued    PipelineState = "queued"    // an update waits for a slot or an upstream
	PipelineRunning   PipelineState = "running"   // an update runs
	PipelineWaiting   PipelineState = "waiting"   // waits for its input (Waiting says why)
	PipelinePaused    PipelineState = "paused"    // paused from the API
	PipelineFailed    PipelineState = "failed"    // its last update failed
	PipelineCompleted PipelineState = "completed" // a once pipeline that finished
	PipelineStopped   PipelineState = "stopped"   // the service is shutting down
)

// Trigger describes when a pipeline runs. Kind is every, on_arrival,
// continuous, cron, manual or once; Every is set for every ("30s"), Every
// and Settle for on_arrival, Cron for cron.
type Trigger struct {
	Kind string `json:"kind"`
	// Every is how often the trigger looks at the sources: the interval
	// of every, or the check interval of on_arrival.
	Every string `json:"every,omitempty"`
	// Settle is how long on_arrival waits for the input to stop changing
	// before it starts an epoch.
	Settle string `json:"settle,omitempty"`
	Cron   string `json:"cron,omitempty"`
	// Timezone is the IANA zone of Cron; empty is the server's local zone.
	Timezone string `json:"timezone,omitempty"`
}

// String returns the trigger as text, such as "every 30s".
func (t Trigger) String() string {
	switch t.Kind {
	case "every":
		return "every " + t.Every
	case "on_arrival":
		return "on_arrival " + t.Every + " settle " + t.Settle
	case "cron":
		if t.Timezone != "" {
			return "cron " + t.Cron + " in " + t.Timezone
		}
		return "cron " + t.Cron
	}
	return t.Kind
}

// Queued says why an update waits to start.
type Queued struct {
	Reason string    `json:"reason"`
	Since  time.Time `json:"since"`
	// Pool is the compute pool whose slot the update waits for; empty
	// when it waits for something else.
	Pool string `json:"pool,omitempty"`
}

// Pipeline is one pipeline in the service, as GET /api/pipelines lists it.
type Pipeline struct {
	Name    string        `json:"name"`
	State   PipelineState `json:"state"`
	Paused  bool          `json:"paused"`
	Trigger Trigger       `json:"trigger"`
	// NextCheck is when the scheduler checks the sources next; null for
	// manual and finished once pipelines, and while running.
	NextCheck *time.Time `json:"next_check"`
	// Origin is "sql" (a folder of SQL files), "dataframe" (dynamic Go
	// API) or "typed" (Go structs). Path is the SQL folder, if any.
	Origin    string   `json:"origin"`
	Path      string   `json:"path,omitempty"`
	Upstreams []string `json:"upstreams"`
	// Downstreams are the pipelines that read its tables.
	Downstreams []string `json:"downstreams"`
	// Tables and Sources count its tables and sources (the detail endpoint
	// lists the sources).
	Tables  int `json:"tables"`
	Sources int `json:"sources"`
	// TableKinds counts its tables by kind ("streaming_table",
	// "materialized_view", "auto_cdc", "auto_cdc_history"), so the
	// dashboard can show what a pipeline holds without asking for each one.
	TableKinds map[string]int `json:"table_kinds"`
	// Backlog sums the backlog of its sources (files or versions waiting).
	Backlog int64 `json:"backlog"`
	// SourceErrors counts its sources whose last check or read failed, so
	// a list of pipelines shows them without asking for each pipeline.
	SourceErrors  int     `json:"source_errors"`
	LastUpdate    *Update `json:"last_update"`
	CurrentUpdate *Update `json:"current_update"`
	Queued        *Queued `json:"queued"`
	// Waiting is why the pipeline waits for its input, if it does.
	Waiting *string `json:"waiting"`
	Error   *string `json:"error"`
	// History holds the last updates, oldest first (at most 30), for
	// sparklines.
	History []UpdatePoint `json:"history"`
	// StateBytes is the size of the operator state at the last checkpoint.
	StateBytes int64 `json:"state_bytes"`
	// Budget is where the pipeline's cost budget stands, null for a
	// pipeline that declares none.
	Budget *Budget `json:"budget,omitempty"`
	// Freshness is the freshness of each table that declared a bound. It
	// is absent for a pipeline that declared none.
	Freshness []FreshnessStatus `json:"freshness,omitempty"`
	// Compute is the compute pool the pipeline runs in.
	Compute string `json:"compute"`
	// SettingsHash is the content hash of the pipeline's effective settings,
	// which its next update records; empty when the service has none.
	SettingsHash string `json:"settings_hash,omitempty"`
	// RunOverride is set while the definition in use is one given for a
	// single run (a run with its own parameters or compute). The next
	// update goes back to the pipeline's saved settings first.
	RunOverride *RunOverride `json:"run_override,omitempty"`
	// RunAs names the identity the pipeline's updates run as (ADR-0039).
	RunAs string `json:"run_as,omitempty"`
	// Priority orders the pipeline's updates among those that wait for a
	// slot of its compute pool: higher first.
	Priority int `json:"priority,omitempty"`
	// RetriesStopped says why the pipeline stopped trying a failed update
	// by itself (its retry policy). A run, a full refresh, Resume or a
	// settings change starts it again.
	RetriesStopped string `json:"retries_stopped,omitempty"`
	// Maintenance is the maintenance window that holds the pipeline now,
	// if one does: it starts no update by itself until the window closes.
	Maintenance *Maintenance `json:"maintenance,omitempty"`
}

// Maintenance is a maintenance window: it holds a compute pool or one
// pipeline on a schedule. A window opens each time Cron matches and stays
// open for DurationSeconds.
type Maintenance struct {
	// Pool or Pipeline names what the window holds.
	Pool            string  `json:"pool,omitempty"`
	Pipeline        string  `json:"pipeline,omitempty"`
	Cron            string  `json:"cron"`
	Timezone        string  `json:"timezone,omitempty"`
	DurationSeconds float64 `json:"duration_seconds"`
	Reason          string  `json:"reason,omitempty"`
	// Open is set while a window is open, from Since to Until.
	Open  bool       `json:"open"`
	Since *time.Time `json:"since,omitempty"`
	Until *time.Time `json:"until,omitempty"`
	// Next is when the next window opens.
	Next *time.Time `json:"next,omitempty"`
}

// RunOverride describes a definition given for one run.
type RunOverride struct {
	// UpdateID is the update the definition was given for.
	UpdateID string `json:"update_id"`
	// Reason says what the run changed, such as "run with parameters
	// region". It names the parameters, not their values.
	Reason string    `json:"reason"`
	Since  time.Time `json:"since"`
	// SettingsHash is the content hash of the run's effective settings.
	SettingsHash string `json:"settings_hash,omitempty"`
}

// ComputePool is a compute pool and the updates it runs, for the API.
type ComputePool struct {
	Name string `json:"name"`
	// MaxConcurrentUpdates is how many of its updates may run at once; 0
	// sets no limit beyond the service's own.
	MaxConcurrentUpdates int `json:"max_concurrent_updates"`
	// Running counts its updates that hold a slot now, and Queued the
	// updates that wait for one.
	Running int `json:"running"`
	Queued  int `json:"queued"`
	// Pipelines are the pipelines in the pool, in the service's order.
	Pipelines []string `json:"pipelines"`
	// Maintenance is the maintenance window that holds the pool now, if
	// one does.
	Maintenance *Maintenance `json:"maintenance,omitempty"`
}

// Budget is where a pipeline's cost budget stands, for the API and the
// dashboard.
type Budget struct {
	// State is the most severe state of its limits: ok, warned,
	// throttled, paused or failed.
	State  string        `json:"state"`
	Limits []BudgetLimit `json:"limits"`
	// Held is set when a limit stops the pipeline running, and HeldBy
	// names its dimension.
	Held   bool   `json:"held"`
	HeldBy string `json:"held_by,omitempty"`
	// Throttled is set when a limit whose action is throttle is over.
	Throttled bool `json:"throttled"`
	// AutoResume says the pipeline starts again by itself, and ResumesAt
	// when: the reset of the holding limit's window.
	AutoResume bool       `json:"auto_resume"`
	ResumesAt  *time.Time `json:"resumes_at,omitempty"`
}

// BudgetLimit is one declared limit and what has been used against it.
type BudgetLimit struct {
	Dimension string `json:"dimension"`
	Window    string `json:"window"`
	Action    string `json:"action"`
	// Unit says how Limit and Used are written: seconds, bytes or count.
	Unit  string  `json:"unit"`
	Limit float64 `json:"limit"`
	Used  float64 `json:"used"`
	Ratio float64 `json:"ratio"`
	State string  `json:"state"`
	// Estimated is true for cpu and memory, whose figures are
	// process-wide and so cannot be split between pipelines exactly.
	Estimated bool      `json:"estimated"`
	WindowEnd time.Time `json:"window_end,omitzero"`
}

// FreshnessStatus is one table's standing against its declared freshness
// bound, as the API reports it.
type FreshnessStatus struct {
	Table string `json:"table"`
	// Measure is the lag that is bounded: backlog_age or processing.
	Measure string `json:"measure"`
	// Level is ok, warn or breach.
	Level string `json:"level"`
	// AgeSeconds is the measured lag, and Since is when the table reached
	// its current level.
	AgeSeconds float64   `json:"age_seconds"`
	Since      time.Time `json:"since"`
	// WarnAfterSeconds and ErrorAfterSeconds are the declared bounds; the
	// warning is 0 when the declaration has none.
	WarnAfterSeconds  float64 `json:"warn_after_seconds"`
	ErrorAfterSeconds float64 `json:"error_after_seconds"`
	// Cause names the first upstream table or source whose input is late,
	// failing or not arriving. It is empty while nothing is late.
	Cause string `json:"cause,omitempty"`
	// Mode is the freshness mode the engine triggers the table with:
	// eager, deferred, or empty for the pipeline's own trigger.
	Mode string `json:"mode,omitempty"`
}

// UpdatePoint is one update in a sparkline.
type UpdatePoint struct {
	ID         int64       `json:"id,string"`
	State      UpdateState `json:"state"`
	Cause      string      `json:"cause"`
	Started    *time.Time  `json:"started"`
	DurationMS int64       `json:"duration_ms"`
	Rows       int64       `json:"rows"`
}

// PipelineList is GET /api/pipelines.
type PipelineList struct {
	Now       time.Time  `json:"now"`
	Pipelines []Pipeline `json:"pipelines"`
	// Links are the table reads between pipelines: the all-pipelines DAG.
	Links []Link `json:"links"`
}

// Link is one table of one pipeline read by another pipeline.
type Link struct {
	From TableRef `json:"from"` // the table read
	To   TableRef `json:"to"`   // the source or table that reads it
	Rows int64    `json:"rows"` // changes the table wrote in its last update
}

// TableRef names a table (or a source) of a pipeline.
type TableRef struct {
	Pipeline string `json:"pipeline"`
	Table    string `json:"table"`
}

// PipelineDetail is GET /api/pipelines/{p}: the pipeline, its table graph,
// its sources and its configuration.
type PipelineDetail struct {
	Pipeline
	Now     time.Time      `json:"now"`
	Sources []SourceStatus `json:"sources"` // replaces the count of Pipeline
	Graph   Graph          `json:"graph"`
	Config  map[string]any `json:"config"`
}

// Graph is a pipeline's DAG: its sources, its tables and the tables of
// other pipelines it reads.
type Graph struct {
	Nodes []GraphNode `json:"nodes"`
	Edges []GraphEdge `json:"edges"`
}

// GraphNode is one node of a Graph.
type GraphNode struct {
	// ID is unique in the graph: the table name, "source:<name>", or
	// "<pipeline>.<table>" for a table of another pipeline.
	ID       string `json:"id"`
	Name     string `json:"name"`
	Kind     string `json:"kind"` // a table kind, "source" or "external"
	Pipeline string `json:"pipeline"`
	Layer    string `json:"layer"` // source, bronze, silver, gold
	// Status is the node's state in the latest update: idle, queued,
	// running, completed, failed, recomputing, skipped.
	Status string `json:"status"`
	// Rows is the table's live rows at its latest version (null when
	// unknown, and for source nodes). RowsAdded and RowsRemoved are what
	// the latest update that ran the table added and removed; RowsLast is
	// their sum (the changes it wrote); DurationMS is its time.
	Rows        *int64    `json:"rows"`
	RowsAdded   int64     `json:"rows_added"`
	RowsRemoved int64     `json:"rows_removed"`
	RowsLast    int64     `json:"rows_last"`
	DurationMS  int64     `json:"duration_ms"`
	Decision    *Decision `json:"decision,omitempty"`
	// Source nodes (kind source, or external for another pipeline's
	// table): the source's backlog (null when unknown) and its last
	// check error, as in PipelineDetail.Sources.
	Backlog     *int64 `json:"backlog,omitempty"`
	BacklogUnit string `json:"backlog_unit,omitempty"`
	Error       string `json:"error,omitempty"`
}

// GraphEdge is one edge of a Graph, from the input to the reader.
type GraphEdge struct {
	From string `json:"from"`
	To   string `json:"to"`
	// Rows is the changes the From node wrote (or read, for a source) in
	// the latest update.
	Rows int64 `json:"rows"`
}

// SourceStatus is the state of one source of a pipeline.
type SourceStatus struct {
	Name string `json:"name"`
	Kind string `json:"kind"` // files, table, other
	// Path is the folder a files source lists, or "<pipeline>/<table>" for
	// a table source.
	Path         string     `json:"path,omitempty"`
	LastCheck    *time.Time `json:"last_check"`
	PollMS       int64      `json:"poll_ms"` // how long the last check took
	LastNewInput *time.Time `json:"last_new_input"`
	// Backlog is how many files (files sources) or versions (table
	// sources) are waiting; null when unknown.
	Backlog     *int64 `json:"backlog"`
	BacklogUnit string `json:"backlog_unit,omitempty"` // files, versions
	// Offset describes the last committed offset, such as "12 files" or
	// "version 7".
	Offset string `json:"offset,omitempty"`
	// BacklogBytes is the total size of the waiting files (or of the data
	// files of the waiting table versions); null when unknown.
	BacklogBytes *int64 `json:"backlog_bytes"`
	Error        string `json:"error,omitempty"`
}

// Table is GET /api/tables/{p}/{t}.
type Table struct {
	Pipeline string   `json:"pipeline"`
	Name     string   `json:"name"`
	Kind     string   `json:"kind"`
	Layer    string   `json:"layer"`
	Location string   `json:"location"`
	Schema   []Column `json:"schema"`
	// SchemaHistory lists every schema version, oldest first.
	SchemaHistory []SchemaVersion `json:"schema_history"`
	// Versions lists the latest table versions, newest first (at most 100).
	Versions []TableVersion `json:"versions"`
	Stats    TableStats     `json:"stats"`
	// SQL, Plan, Operators and Fingerprint come from the compiled plan
	// (dynamic tables only).
	SQL       string     `json:"sql,omitempty"`
	Plan      string     `json:"plan,omitempty"`
	Operators []Operator `json:"operators"`
	// OperatorsUpdate is the update whose rows and times the operators
	// carry: the last one that ran the table with the current plan.
	// Absent when none did: the operators' numbers are then 0.
	OperatorsUpdate string            `json:"operators_update,omitempty"`
	Fingerprint     string            `json:"fingerprint,omitempty"`
	Properties      map[string]string `json:"properties,omitempty"`
	// Upstream lists what it reads: tables of its pipeline by name, sources
	// as "source:<name>", tables of other pipelines as "<pipeline>.<table>".
	Upstream []string `json:"upstream"`
	// Decisions are the table's decisions in recent updates, newest first.
	Decisions []Decision `json:"decisions"`
	// History is the table's flow in recent updates, oldest first (at most
	// 50), for charts: rows, expectations, durations, recomputes.
	History []TableFlowPoint `json:"history"`
	// Tags name versions that clean-up keeps, oldest version first.
	Tags []TableTag `json:"tags"`
	// Key is the key a diff of two versions uses by default, and
	// KeySource where it comes from (see inspect.TableKey); empty when the
	// table declares none and a diff compares whole rows.
	Key       []string `json:"key"`
	KeySource string   `json:"key_source,omitempty"`
	// Maintenance is the history the table keeps and its maintenance
	// tiers, from its properties, with the last run of each tier.
	Maintenance TableMaintenance `json:"maintenance"`
	// DeltaCopy is the table's Delta copy (delta.copy, ADR-0042) and what
	// its latest commit holds; nil when the table has none.
	DeltaCopy *TableDeltaCopy `json:"delta_copy,omitempty"`
	// Watermark is the table's own watermark, as the newest commit of its
	// writer records it; absent when that commit records none.
	Watermark *TableWatermark `json:"watermark,omitempty"`
	// Watermarks are the watermarks that reach the table: its own, those
	// of the tables of its pipeline it reads, and those of the tables of
	// other pipelines whose change feed it reads, each with the pipeline
	// that declares it (ADR-0041).
	Watermarks []WatermarkView `json:"watermarks"`
	// Checks are the table's gates in its recent check runs, newest first
	// (at most 20): those of updates and of checks-only runs.
	Checks []TableCheck `json:"checks"`
	Error  string       `json:"error,omitempty"` // when the table could not be read
}

// TableMaintenance is the history a table keeps and when each tier of
// its maintenance runs (see plan.Maintenance), with the last run of each.
type TableMaintenance struct {
	// KeepVersions and KeepFor are the pipelines.retention.* properties as
	// read: the latest versions kept by count (0: no count), and the
	// period kept by time ("": the default).
	KeepVersions int    `json:"keep_versions,omitempty"`
	KeepFor      string `json:"keep_for,omitempty"`
	// Keeps says in words what history the table keeps.
	Keeps string `json:"keeps"`
	// AfterWrites is true when the engine drops older history after the
	// table's writes: when a retention property is set.
	AfterWrites bool `json:"after_writes"`
	// Tiers holds every tier, in the order a run of several does them.
	Tiers []MaintenanceTier `json:"tiers"`
	// Error is a property value that cannot be read.
	Error string `json:"error,omitempty"`
}

// TableDeltaCopy is a table's Delta copy: where it is, and the table
// version its latest Delta commit holds.
type TableDeltaCopy struct {
	Location string `json:"location"`
	// Weights is "rows" (a row of weight n is n rows) or "column" (the
	// weight is in _weight).
	Weights string `json:"weights"`
	// Written is false while the copy has no commit yet: the table has
	// not committed since the copy was turned on.
	Written bool `json:"written"`
	// DeltaVersion is the Delta version of the latest commit of the copy,
	// and TableVersion and Epoch the table version and the epoch it holds.
	DeltaVersion int64      `json:"delta_version"`
	TableVersion int64      `json:"table_version"`
	Epoch        uint64     `json:"epoch"`
	Time         *time.Time `json:"time,omitempty"`
	// Files, Rows and Bytes are the live data files of the copy, the
	// Parquet rows in them and their size.
	Files int   `json:"files"`
	Rows  int64 `json:"rows"`
	Bytes int64 `json:"bytes"`
	// Error is a property value or a copy that cannot be read.
	Error string `json:"error,omitempty"`
}

// MaintenanceTier is one tier of a table's maintenance.
type MaintenanceTier struct {
	Tier string `json:"tier"`
	// Schedule is "off", "window" or an interval such as "6 hours".
	Schedule string `json:"schedule"`
	// Last is the tier's last run, by the service or after a write; nil
	// when it never ran.
	Last *MaintenanceRun `json:"last,omitempty"`
}

// MaintenanceRun is one run of a tier (see table.MaintenanceRun).
type MaintenanceRun struct {
	Started time.Time `json:"started"`
	Ended   time.Time `json:"ended"`
	Summary string    `json:"summary"`
	Error   string    `json:"error,omitempty"`
}

// TableWatermark is the watermark a table's commit records.
type TableWatermark struct {
	Column string    `json:"column"`
	Time   time.Time `json:"time"`
	// Version is the table version that records it, and Pipeline the
	// pipeline that wrote that version.
	Version  int64  `json:"version"`
	Pipeline string `json:"pipeline,omitempty"`
}

// WatermarkView is one watermark that reaches a table.
type WatermarkView struct {
	// Name is how the plan names it, as in a state's bound_by:
	// "clicks.event_time", or "ingest.clicks.event_time" for a table of
	// pipeline ingest.
	Name   string `json:"name"`
	Table  string `json:"table"`
	Column string `json:"column"`
	// Pipeline is the pipeline that declares it, also when it is the
	// table's own; Source the change feed it comes through from another
	// pipeline, empty for one of the table's own pipeline.
	Pipeline string `json:"pipeline"`
	Source   string `json:"source,omitempty"`
	// Time and Version are the watermark as the declaring table's latest
	// commit records it, absent when none does yet.
	Time    *time.Time `json:"time,omitempty"`
	Version int64      `json:"version,omitempty"`
}

// TableTag is a name for one version of a table (see table.Tag).
type TableTag struct {
	Name      string    `json:"name"`
	Version   int64     `json:"version"`
	Created   time.Time `json:"created"`
	CreatedBy string    `json:"created_by,omitempty"`
	Note      string    `json:"note,omitempty"`
}

// Column is one column of a schema.
type Column struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable bool   `json:"nullable"`
}

// SchemaVersion is one schema version of a table.
type SchemaVersion struct {
	Version      int64     `json:"version"` // schema version, from 1
	TableVersion int64     `json:"table_version"`
	Time         time.Time `json:"time"`
	UpdateID     int64     `json:"update_id,string,omitempty"`
	Changes      []string  `json:"changes"`
	Columns      []Column  `json:"columns"`
}

// TableVersion is one commit of a table.
type TableVersion struct {
	Version   int64     `json:"version"`
	Time      time.Time `json:"time"`
	Operation string    `json:"operation"` // WRITE, COMPACT, CHECKPOINT
	Writer    string    `json:"writer,omitempty"`
	Epoch     uint64    `json:"epoch,omitempty"`
	UpdateID  int64     `json:"update_id,string,omitempty"`
	// Rows is the number of live rows after this version (null when the
	// log does not say); RowsAdded and RowsRemoved are the rows the
	// version added and removed (an update of a row is one of each).
	Rows         *int64 `json:"rows"`
	RowsAdded    int64  `json:"rows_added"`
	RowsRemoved  int64  `json:"rows_removed"`
	Files        int    `json:"files"` // files added
	FilesRemoved int    `json:"files_removed"`
	Bytes        int64  `json:"bytes"` // bytes added
	DataChange   bool   `json:"data_change"`
	// Tags are the names of the tags that pin this version.
	Tags []string `json:"tags,omitempty"`
	// Watermark is the table's watermark this version records, absent
	// when it records none.
	Watermark *time.Time `json:"watermark,omitempty"`
}

// TableStats is the size of a table at its latest version.
type TableStats struct {
	Rows       *int64     `json:"rows"`  // live rows at the latest version; null when unknown
	Bytes      int64      `json:"bytes"` // live data files
	Files      int64      `json:"files"`
	Versions   int64      `json:"versions"`
	LastCommit *time.Time `json:"last_commit"`
}

// TableFlowPoint is one table's flow in one update, for charts.
type TableFlowPoint struct {
	UpdateID     int64         `json:"update_id,string"`
	Time         time.Time     `json:"time"`
	State        FlowState     `json:"state"`
	Rows         int64         `json:"rows"`
	RowsAdded    int64         `json:"rows_added"`
	RowsRemoved  int64         `json:"rows_removed"`
	DurationMS   int64         `json:"duration_ms"`
	Decision     string        `json:"decision,omitempty"`
	Recomputed   bool          `json:"recomputed,omitempty"`
	Expectations []Expectation `json:"expectations,omitempty"`
}

// Preview is GET /api/tables/{p}/{t}/preview: current rows from a snapshot.
type Preview struct {
	Pipeline string   `json:"pipeline"`
	Table    string   `json:"table"`
	Version  int64    `json:"version"`
	Columns  []Column `json:"columns"`
	// Rows are JSON values per column: numbers, strings, booleans, null;
	// timestamps and dates as strings, bytes as base64.
	Rows      [][]any `json:"rows"`
	Limit     int     `json:"limit"`
	Total     int64   `json:"total"` // rows in the snapshot
	Truncated bool    `json:"truncated"`
}

// Workloads is GET /api/workloads: what runs now and what comes next.
type Workloads struct {
	Now     time.Time         `json:"now"`
	Running []Workload        `json:"running"`
	Queued  []QueuedPipeline  `json:"queued"`
	Waiting []WaitingPipeline `json:"waiting"`
	// Scheduled lists the next scheduled checks, soonest first.
	Scheduled []ScheduledCheck `json:"scheduled"`
	// Recent lists the finished updates of all pipelines, newest first:
	// the last 20, or those in the window that the since, before and limit
	// query parameters ask for.
	Recent []Update `json:"recent"`
	// RecentMore is true when more finished updates match the window than
	// Recent holds. Ask again with before set to the last one's ended time.
	RecentMore bool `json:"recent_more"`
}

// FinishedWindow picks finished updates by the time they ended.
type FinishedWindow struct {
	// Since keeps the updates that ended at or after it; zero: no bound.
	Since time.Time
	// Before keeps the updates that ended strictly before it; zero: no
	// bound.
	Before time.Time
	// Limit is the most updates to return.
	Limit int
}

// Workload is one running update with its flows.
type Workload struct {
	Pipeline string `json:"pipeline"`
	Update   Update `json:"update"`
	Flows    []Flow `json:"flows"` // without operators
}

// QueuedPipeline is a pipeline whose update waits to start.
type QueuedPipeline struct {
	Pipeline string    `json:"pipeline"`
	Reason   string    `json:"reason"`
	Since    time.Time `json:"since"`
	// Pool is the compute pool whose slot it waits for, and Priority its
	// priority there: higher goes first.
	Pool     string `json:"pool,omitempty"`
	Priority int    `json:"priority,omitempty"`
}

// WaitingPipeline is a pipeline that waits for its input.
type WaitingPipeline struct {
	Pipeline string `json:"pipeline"`
	Reason   string `json:"reason"`
}

// ScheduledCheck is a pipeline's next scheduled check.
type ScheduledCheck struct {
	Pipeline  string    `json:"pipeline"`
	Trigger   Trigger   `json:"trigger"`
	NextCheck time.Time `json:"next_check"`
}

// MetricSeries is GET /api/metrics: samples over time for the dashboard's
// charts, taken every IntervalMS.
type MetricSeries struct {
	Now        time.Time      `json:"now"`
	IntervalMS int64          `json:"interval_ms"`
	Runtime    []RuntimePoint `json:"runtime"`
	Tables     []TableSeries  `json:"tables"`
	State      []StateSeries  `json:"state"`
	Sources    []SourceSeries `json:"sources"`
}

// RuntimePoint is one sample of the process.
type RuntimePoint struct {
	T              time.Time `json:"t"`
	CPUPct         float64   `json:"cpu_pct"` // of one core, over the last interval
	HeapBytes      int64     `json:"heap_bytes"`
	RSSBytes       int64     `json:"rss_bytes"` // memory the Go runtime mapped
	Goroutines     int64     `json:"goroutines"`
	GCCount        int64     `json:"gc_count"`
	GCPauseNS      int64     `json:"gc_pause_ns"` // total GC pause in the interval
	UpdatesRunning int64     `json:"updates_running"`
	RowsPerSec     float64   `json:"rows_per_sec"` // rows written in the interval
}

// TableSeries is one table's size over time.
type TableSeries struct {
	Pipeline string       `json:"pipeline"`
	Table    string       `json:"table"`
	Points   []TablePoint `json:"points"`
}

// TablePoint is one sample of a table's size.
type TablePoint struct {
	Version int64     `json:"version"`
	T       time.Time `json:"t"`
	Rows    *int64    `json:"rows"` // live rows; null when unknown
	Bytes   int64     `json:"bytes"`
	Files   int64     `json:"files"`
}

// StateSeries is the operator state size of a pipeline (Node "") or of one
// node over time.
type StateSeries struct {
	Pipeline string `json:"pipeline"`
	// Node is "" for the whole pipeline, else "<id> <label>" of one
	// dataflow node, such as "4 aggregate"; Table is the table whose
	// computation the node is part of.
	Node   string       `json:"node"`
	Table  string       `json:"table,omitempty"`
	Points []StatePoint `json:"points"`
}

// NodeState is the saved state of one dataflow node at the last
// checkpoint.
type NodeState struct {
	Node  string // "<id> <label>"
	Table string
	Bytes int64
}

// StatePoint is one sample of a state size.
type StatePoint struct {
	T     time.Time `json:"t"`
	Bytes int64     `json:"bytes"`
}

// SourceSeries is one source's backlog over time.
type SourceSeries struct {
	Pipeline string        `json:"pipeline"`
	Source   string        `json:"source"`
	Unit     string        `json:"unit"`
	Points   []SourcePoint `json:"points"`
}

// SourcePoint is one sample of a source.
type SourcePoint struct {
	T          time.Time `json:"t"`
	Backlog    *int64    `json:"backlog"` // null when unknown
	PollMS     int64     `json:"poll_ms"`
	SinceNewMS *int64    `json:"since_new_ms"` // since new input was last seen; null if never
}

// Log is GET /api/log: the event log, newest last.
type Log struct {
	Events []Event `json:"events"`
}

// UpdateList is GET /api/pipelines/{p}/updates: newest first.
type UpdateList struct {
	Updates []Update `json:"updates"`
	// Before is the value for ?before= that returns the next page; empty
	// when there is none.
	Before string `json:"before,omitempty"`
}

// ServerInfo is GET /api/info.
type ServerInfo struct {
	Name      string    `json:"name"`
	Version   string    `json:"version"`
	Now       time.Time `json:"now"`
	StartedAt time.Time `json:"started_at"`
	Address   string    `json:"address"`
	// ReadOnly is set when control actions are refused: the server listens
	// on a non-loopback address without a token.
	ReadOnly    bool   `json:"read_only"`
	Auth        bool   `json:"auth"` // a bearer token is required
	Checkpoints string `json:"checkpoints"`
	GoVersion   string `json:"go_version"`
	Pipelines   int    `json:"pipelines"`
	// Ready is GET /readyz as a boolean; NotReady says why not (it may
	// name paths and SQL, so /readyz itself does not show it).
	Ready    bool   `json:"ready"`
	NotReady string `json:"not_ready,omitempty"`
	// Target is the target of stream.yaml the server runs; empty for
	// none. SavedSettings is "refuse" when only stream.yaml counts, and
	// "allow" otherwise.
	Target        string `json:"target,omitempty"`
	SavedSettings string `json:"saved_settings,omitempty"`
	// Caller is who asked, and what they may do.
	Caller Caller `json:"caller"`
}

// Caller is who sent a request: the name of their token (the actor, or
// "anonymous" on a server without tokens), its role (viewer, operator,
// editor or admin) and, when the role applies to some pipelines only,
// those pipelines (on the others the caller is a viewer).
type Caller struct {
	Name      string   `json:"name"`
	Role      string   `json:"role"`
	Pipelines []string `json:"pipelines,omitempty"`
}

// ControlResult is the answer of a control POST.
type ControlResult struct {
	OK       bool   `json:"ok"`
	Pipeline string `json:"pipeline"`
	Action   string `json:"action"`
	// UpdateID is the update the action queued or canceled, if any.
	UpdateID int64  `json:"update_id,string,omitempty"`
	Message  string `json:"message,omitempty"`
}

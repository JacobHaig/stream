// Package engine runs many pipelines at the same time, with exactly-once
// output.
//
// # Use
//
//	e := engine.New(engine.Checkpoints("s3://lake/_checkpoints"))
//	e.Add(sales, engine.Triggered())
//	e.Add(report, engine.Triggered(), engine.DependsOn("sales"))
//	e.Add(inventory, engine.Continuous(10*time.Second))
//	err := e.Run(ctx)
//
// Every table of every pipeline must have a storage location: the
// pipeline's stream.Storage(url) or the table's stream.Location(url). The
// engine writes each table's changes to that location in the table format
// of package table.
//
// # Epochs and exactly-once
//
// One pipeline run is a loop of epochs (micro-batches). Epoch E is:
//
//  1. Plan. For each source, to = Latest(from), where from is the end of
//     epoch E-1. If no source has new data, the epoch is skipped. Otherwise
//     the plan {from, to per source} is written to offsets/E.json with
//     PutIfAbsent. From now on, epoch E means exactly these offsets.
//  2. Execute. Read (from, to] from each source and run the graph.
//  3. Commit outputs. Each table's delta is committed to its table
//     location, then to its extra sinks (stream.ExportTo). Table and sink
//     commits are idempotent by epoch.
//  4. Checkpoint. The operator state is written (see below), then the
//     commit record commits/E.json. The commit record is the single marker
//     that epoch E is done.
//
// Recovery: the engine finds the latest commit record E, restores the
// operator state of E, and continues from the end offsets of E. If
// offsets/E+1.json exists without commits/E+1.json, epoch E+1 was planned but
// not finished: the engine runs it again with exactly those offsets. Sources
// are deterministic and commits are idempotent, so the replay gives the same
// output, and output that was already committed is not written twice.
//
// When an epoch fails, the engine restores the operator state of the last
// committed epoch (the graph is half-applied after a failed run) and tries
// the same epoch again with backoff. Expectation failures (stream.Fail),
// append-only violations and snapshot mismatches are deterministic, so they
// are not retried: the pipeline is marked failed at once.
//
// # Checkpoint layout
//
// Under the Checkpoints URL, each pipeline has its own directory:
//
//	<checkpoints>/<pipeline>/offsets/<epoch>.json  the plan of each epoch
//	<checkpoints>/<pipeline>/commits/<epoch>.json  the "done" marker, with
//	                                               the epoch's state manifest
//	<checkpoints>/<pipeline>/state/nodes/<epoch>-<node>.bin  state of one node
//	<checkpoints>/<pipeline>/state/<epoch>.json    the manifest of a checkpoint
//	                                               written before it moved
//	                                               into the commit record
//	<checkpoints>/<pipeline>/events/<run>-<seq>.jsonl  the event log
//	<checkpoints>/<pipeline>/events/<from>_<to>_<time>_<n>.segment  event
//	                                               files merged into one
//	<checkpoints>/<pipeline>/epoch_base.json       see Full refresh
//	<checkpoints>/<pipeline>/refresh_in_progress.json  see Full refresh
//
// Epoch numbers in file names have 20 digits with leading zeros, so that a
// sorted listing is in epoch order. The engine keeps the files of the last
// KeepCheckpoints epochs and deletes older ones. The event log has a rule of
// its own, EventRetention (see Event log and status); nothing in it is
// needed to recover.
//
// Operator state is saved per node, and only for the nodes an epoch
// changed: a node whose inputs were empty keeps its files. A changed node
// is written as a delta (what changed since it was last written: the rows a
// join integrated, the groups an aggregate touched) until its deltas add up
// to its full snapshot, or 32 of them; then in full again. The manifest
// lists, per stateful node, its full snapshot and deltas, so a snapshot
// costs about the size of the epoch, not of the state. The manifest rides
// in the commit record, and a delta of a few kilobytes rides in the
// manifest instead of a file of its own, because on a local disk every
// object costs a sync of the file and one of its directory. Node files are
// written before the commit record; a crash in between replays the epoch
// from the previous manifest, and files that no kept manifest points to
// are deleted with old checkpoints. State over dynamic rows uses a
// length-prefixed binary encoding; typed state uses encoding/gob.
// Checkpoints with the manifest in state/E.json, and those written as one
// gob file per epoch (state/E.gob), are still read; the gob is converted
// to per-node files at the next start. StateSize reports the size of a
// pipeline's state.
//
// # Pipeline DAG
//
// Pipelines depend on each other through stored tables: pipeline B reads
// pipeline A's table with table.Source. The engine sees this and adds the
// dependency A -> B by itself. DependsOn adds dependencies by name. A cycle
// is an error, reported by Run before anything starts.
//
// Independent pipelines run at the same time, at most
// MaxConcurrentPipelines at once. Dependencies change only when a pipeline
// starts:
//
//   - A Triggered pipeline waits until each of its upstreams has caught up
//     once: a Triggered upstream has finished its run, a Continuous upstream
//     has finished its first pass over the data that was available. If an
//     upstream fails, the downstream pipeline fails with ErrUpstreamFailed
//     and does not run.
//   - A Continuous pipeline does not wait. It reads its upstream tables'
//     change feeds and picks up new versions on each pass, so it is correct
//     in any order; it is only not up to date until its upstreams have
//     written.
//
// # Memory
//
// MemoryLimit is one limit for what all pipelines hold: the state of their
// operators and the rows of their running epochs. A file that does not fit
// its share is read in pieces and is still one epoch, and an epoch there is
// no room for waits. StateOnDisk keeps the state of joins on disk within
// it, and Engine.MemoryUsage reports what is held. It is a target and not a
// cap on the process: docs/ARCHITECTURE.md lists what can exceed it. Set
// GOMEMLIMIT beside it.
//
// # Updates on demand
//
// Call Start to acquire the checkpoint lease before accessing shared
// update history. RunPipeline starts the engine on demand if needed.
// After a successful Start, call Stop even if no update ran.
//
// A server or a scheduler keeps one engine and runs updates with
// RunPipeline instead of Run: each call processes the data available for
// one pipeline and returns an UpdateResult. The engine keeps every
// pipeline's compiled graph, table writers and operator state in memory
// between updates; only the first update (and the first after a failure,
// a stop or a full refresh) compiles the pipeline and loads its state from
// the checkpoints. Updates of different pipelines run at the same time;
// updates of one pipeline run one after the other; an update waits for the
// running update of each upstream pipeline. RunOptions.FullRefresh
// refreshes the pipeline in its update and its downstream pipelines at
// their next updates; until the upstream's refresh has run, they fail with
// ErrUpstreamRefreshPending. Stop ends the updates and waits for the epochs
// being committed. ReadCheckpoint reads a pipeline's checkpoints without
// running it.
//
// Replace gives such an engine a new definition for one pipeline, without
// a restart and without stopping the other pipelines. It waits for the
// running update of the pipeline and of those before and after it, checks
// the definition, and puts it in place; if anything is wrong, the old one
// stays.
// It runs nothing and writes nothing: the next update starts from the
// checkpoints and decides per table, as a new process would. A crash after
// that is recovered by a process that has the new definition. To one
// that still has the old definition it is a change of definition back.
//
// A cancel (of Run's or RunPipeline's context) stops a pipeline between
// steps: reading and computing stop at once, and the epoch is replayed
// later; the commit of an epoch (tables, sinks, state, commit record),
// once started, finishes first, unless it takes more than 30 seconds
// more.
//
// # Event log and status
//
// The engine writes structured events (run started, epoch planned, started,
// committed, failed, retried and skipped, rows per node, expectation counts,
// durations) to its slog.Logger and to JSON Lines files under
// <checkpoints>/<pipeline>/events/. ReadEvents reads them back.
//
// Each flush writes one small file, at least one an epoch. The engine
// merges them into segments as it goes, so a pipeline has about a hundred
// objects there and not one for every epoch it ever ran. Merging leaves
// nothing out, and a reader's EventPosition stays good through it. Read the
// log with ReadEvents or an EventReader, not by opening its files.
//
// Updates older than EventRetention, 30 days by default, are deleted, each
// as a whole. The newest update that ended and an update that has not ended
// keep every event whatever their age, so a history built from the log has
// the totals it always had. What a budget is measured from stays too. An
// update that never ends keeps its whole log: the number of objects stays
// small, but their size grows for as long as the update runs.
//
// Engine.Status returns the state of every pipeline, with running totals
// per table (rows written, expectation pass and fail counts).
//
// A panic in user code never stops the process. A panic in a source, a sink
// or a row type's JSON encoding fails its pipeline at once, with the stack in
// the error and the event log. A panic in an operator is turned into an error
// by the graph and retried like other epoch errors. Other pipelines keep
// running either way.
//
// # Full refresh
//
// A full refresh is complete: afterwards every output of the pipeline is as
// it was right after the first run over the same data. FullRefresh asks for
// one on the next Run. It works in this order:
//
//  1. Plan. The refreshed set is the pipelines that asked for it, plus every
//     pipeline of this engine that depends on one of them, directly or not,
//     through DependsOn or by reading its tables (the cascade). Their state
//     and offsets describe the old tables, so they must start over too.
//  2. Validate. Every extra sink (stream.ExportTo) of every refreshed
//     pipeline must implement stream.ResettableSink. If one does not, Run
//     fails with an error that names the pipeline, the table and the sink,
//     and nothing is changed.
//  3. Mark. Each refreshed pipeline gets refresh_in_progress.json, which
//     holds its epoch base: the largest epoch number it used so far. All
//     markers are written before anything is deleted.
//  4. Refresh, upstream pipelines first. For each pipeline: write the epoch
//     base to epoch_base.json, reset the extra sinks, drop the tables,
//     delete the checkpoints (not the event log or the epoch base), then
//     delete the marker. A full_refresh event records the cause: "requested"
//     or "upstream <pipeline>". A pipeline does not start its refresh until
//     its refreshed upstreams have finished theirs.
//  5. Run from the beginning of every source.
//
// Each step can be repeated. A pipeline that finds its marker at start
// finishes the refresh before it processes anything, even without
// FullRefresh, so a crash during a refresh is completed by the next Run.
//
// Epoch numbers are never reused: the epochs after a refresh count on from
// the epoch base. Sinks and tables are idempotent by epoch number, so a
// reused number would be skipped.
//
// Limits:
//
//   - A refresh can only rebuild what the sources still hold. Files that
//     were deleted, and change-feed or log entries past their retention, are
//     lost, as in Databricks.
//   - The cascade covers only pipelines in this engine. A pipeline in
//     another engine or process that reads a refreshed table fails with the
//     table package's "table was dropped or recreated; run a full refresh of
//     the reading pipeline" error, until it is refreshed too.
//
// # Schema and definition changes
//
// A dynamic pipeline (one with Plan, see Pipeline) is compiled each time it
// starts. Every commit record keeps, per dynamic table, the fingerprint of
// its definition, the definition text and its schema. At start the engine
// compares them with the compiled pipeline and decides, per table, with a
// table_decision event that gives the reason (also in Status.Tables):
//
//   - new: the pipeline has not committed yet.
//   - unchanged: same definition and schema.
//   - schema_grew: columns were appended (a source gained a field that a
//     star selects). Stored rows stay valid, read with null in the new
//     columns; nothing is rewritten. When the field arrives only while the
//     epoch reads its files, the table is decided unchanged at start and
//     changes to schema_grew ("column seq added upstream") when the epoch
//     commits, with a table_decision event of that epoch.
//   - recompute: the definition changed, an input was recomputed, a new
//     table was added, or a column was widened (Int to Float). The table is
//     recomputed by difference, below. "an input changed (...)" names only
//     the inputs that changed.
//   - new_data_only: the definition changed and the table has the property
//     refresh_policy = 'new_data_only'. The new definition applies only
//     to incoming data, even if a column widens in the same epoch.
//     If a column widens in a later epoch, the engine recomputes the
//     table with the current definition. This can change older rows.
//     Rows of the earlier definition stay until something takes them
//     out, and a row the earlier definition kept out cannot be taken out;
//     see "Tables with rows of an earlier definition" below.
//   - full_refresh: a full refresh dropped the table and rebuilds it from
//     the beginning of its sources ("full refresh requested", or "full
//     refresh of upstream <pipeline>" for the cascade). Typed tables get
//     this decision too.
//   - breaking: a column was dropped, renamed or narrowed. The pipeline
//     fails with "full refresh needed: <reason>" and writes nothing, until
//     it runs with FullRefresh.
//
// A file larger than memory. One source file is one epoch whatever its
// size. A file that does not fit the node goes through the graph a piece at
// a time, each table's output is staged as data files that nothing names
// yet, and one commit per table names them after the audit has judged the
// whole epoch (split.go, ADR-0025).
//
// Recompute by difference. The recomputed tables are those decided
// recompute and every table downstream of one. They run in a fresh graph
// from the beginning of their sources up to the end offsets of the epoch;
// a kept table they read (unchanged definition, inputs not recomputed)
// gives its stored contents instead of being recomputed, so its sources
// are not read again. Kept tables keep their state and take in the epoch's
// new data as in a normal epoch. Each recomputed table commits only the
// difference with its stored contents, so tables downstream change only
// where the recomputed rows did. The epoch is a
// normal idempotent epoch with cause "recompute" in its commit record and
// events; the fresh graph's state becomes the pipeline's state.
//
// A recompute runs in rounds, as an epoch with a large file does
// (recompute.go): the history and the kept tables' contents go through the
// graph a piece at a time, the output is staged, and the new contents are
// compared with the stored ones. The tables share the node's memory bound
// for that: each holds its new contents up to its share, and what does not
// fit goes through temporary files. The bound is a target for what they
// hold and not a limit on the process. Operator state, and what an operator
// can only answer at the end of its input, are held as in any epoch. So are
// the keys of a contract.
//
// The difference is with the table as the epoch before left it. So when a
// recompute is tried again after some tables committed it, their sinks and
// rules are given the same difference as the first time. A kept table that
// is ahead, with rows of a planned epoch this one supersedes, commits what
// is left between those rows and the new ones. If its log no longer holds
// the version of the last committed epoch, the recompute fails.
//
// When one of the changed tables has new_data_only, or the state of the
// tables to keep does not fit, every table runs over the history. A table
// with new_data_only that did not change then still keeps its rows, and
// takes in only the epoch's new data.
//
// The offset log marks the epoch as a recompute, so a crash during it
// replays the same recompute. If the decisions change before any table
// committed it (for example refresh_policy was set because the recompute
// failed), it is planned again under a new epoch number. A source that can
// no longer replay its history (deleted files) fails the recompute with an
// error that suggests new_data_only or a full refresh.
//
// A definition that changes while an epoch is planned and not committed.
// The offset log records the definition that planned each epoch, and only
// that definition runs it again. For any other, the next epoch supersedes
// it: the new epoch covers the same input and takes back the rows that some
// tables had already committed, so a change can follow a failed change, or
// undo it, and every row is still written once (supersede.go).
//
// A recompute of a table with a lookup join joins every left row with the
// right side as it is now, as a full refresh would: rows output earlier,
// when the right side was older, may change. The decision's reason says
// so ("lookup join rows use the current right side; earlier output may
// change"). Set refresh_policy = 'new_data_only' on the table to keep the
// old rows as they are.
//
// Tables with rows of an earlier definition. A table that new_data_only
// kept over a change is marked in the commit record, until it is recomputed
// or refreshed, also if the policy is removed. An epoch takes out of a marked
// table, and of its sinks, only rows that the table held before the epoch.
// For that it reads the whole table, in an epoch that takes out more of a
// row than it adds; memory holds one block and the counts of those rows. In
// a table without the mark such a change leaves a negative weight, which a
// read reports as damage (olderrows.go).
//
// The gates of such a table measure what it holds. When it keeps its rows
// over a new definition they measure the stored rows again, which reads the
// table once, a block at a time. From there they follow what it commits.
//
// So the saved figures of its gates are not needed, and the number of gates
// can change. A table without other state then leaves its node out of what is
// restored. An AUTO CDC table restores its keys and drops the figures saved
// with them. All other nodes have to match the saved state by number, place
// and label, as without such a change. If the query changed in the same run,
// the place of the table's node is not certain, and the start fails before
// anything is written (state.go).
//
// Other operators keep no such record. So a start or a recompute fails, before
// anything is written, if a row that a definition kept out could now be
// taken back from an operator that keeps state: a count below such a table
// that has new_data_only too, or a count in its own changed query. A table that only gains rows is not affected, nor is a
// change that only keeps out more.
//
// The mark came with version 3 of the state manifest. Version 2 is read. It
// has no marks, so a table that was kept over a change before the upgrade is
// not protected until its definition changes again or it is refreshed. An
// older build refuses a version 3 checkpoint. To go back to one, run a full
// refresh with it.
//
// Each compile binds every source against its schema at the committed
// offset (plan.SourceSchema) and starts every table from its stored schema
// (plan.TableSchema), so a table whose columns grow while it runs (UNION
// ALL BY NAME) keeps its column order across restarts.
//
// Widening is detected both in the compiled schema and in the source
// schema changes of each planned epoch; values stored as Int are rewritten
// as Float by the recompute.
//
// Events: schema_changed per source and per table, with the changes (the
// first epoch reports "initial schema"); table_decision per table; and per
// committed table the rows written and, for a recompute, the rows computed.
// Typed pipelines (with Build) have none of this: their schema is the Go
// type.
//
// # Starting before the data
//
// A dynamic pipeline can start before its input exists, as a server does
// when it starts on an empty landing folder. A source that can grow (files,
// table feeds) and has no data is bound with no columns (SELECT * over it
// compiles and picks up the columns as they arrive); a table of another
// pipeline of the same engine that has no commits yet is bound against the
// schema that pipeline compiled for it, so a downstream pipeline compiles
// as soon as its upstream does. When the only problems of the compile are
// columns of inputs with no columns yet (plan.ErrNoColumnsYet), the
// pipeline does not fail: it waits, in StateWaiting, with the reason in
// Status.Waiting and an EventWaiting event, such as "waiting for column
// user_id from source raw (table silver)". A Continuous pipeline compiles
// again at each poll and starts once binding succeeds; its first epoch is a
// first run (decision new), not a recompute, and an EventWaiting event says
// the input is ready. A Triggered run ends in StateWaiting, and Run
// returns nil.
//
// A column that is missing from an input that has data is probably a typo.
// A Continuous pipeline keeps waiting, because the column may still arrive,
// with the suggestion in the reason ("waiting: unknown column usr_id in
// table views from page_view_files (did you mean user_id?)"); a Triggered
// run, a one-shot or CI run, fails with it.
//
// A source that cannot tell its schema at an offset may widen a column
// that only the dataflow sees (dataflow.ErrSchemaChanged). The engine then
// reads the epoch's batches for their schema, compiles again and applies
// the decisions above: a widening becomes a recompute that replaces the
// planned epoch.
package engine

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
//  4. Checkpoint. The operator state is written to state/E.gob, then the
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
//	<checkpoints>/<pipeline>/state/<epoch>.gob     operator state after it
//	<checkpoints>/<pipeline>/commits/<epoch>.json  the "done" marker
//	<checkpoints>/<pipeline>/events/<run>-<seq>.jsonl  the event log
//	<checkpoints>/<pipeline>/epoch_base.json       see Full refresh
//
// Epoch numbers in file names have 20 digits with leading zeros, so that a
// sorted listing is in epoch order. The engine keeps the files of the last
// KeepCheckpoints epochs and deletes older ones. Event files are not
// deleted.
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
// # Event log and status
//
// The engine writes structured events (run started, epoch planned, started,
// committed, failed, retried and skipped, rows per node, expectation counts,
// durations) to its slog.Logger and to JSON Lines files under
// <checkpoints>/<pipeline>/events/. ReadEvents reads them back.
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
// FullRefresh deletes the pipeline's checkpoints (not its event log) and
// drops each of its tables, then runs from the beginning of every source.
// Epoch numbers are never reused: before it deletes anything, the engine
// writes the largest epoch used so far to epoch_base.json, and the epochs
// after the refresh count on from there. Extra sinks (stream.ExportTo) are
// not dropped, and they are idempotent by epoch number; with new numbers they
// receive every epoch after the refresh, including the first one, which
// holds all the data again. Drop or reset such sinks yourself if they must
// not receive the data twice.
// Pipelines that read the refreshed tables keep their own offsets into the
// old change feed, so they usually need a full refresh as well.
package engine

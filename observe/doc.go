// Package observe holds the run model the dashboard shows: pipelines,
// their updates, the flows and epochs of each update, and the metrics
// that go with them.
//
// # Where the model comes from
//
// The model is a projection of the durable event log that the engine
// writes under <checkpoints>/<pipeline>/events/. A LogSource reads the
// log and gives each event to a Recorder, which builds the updates. The
// engine knows nothing about who reads its log, so the same model is
// built by the process that runs the pipelines and by one that only
// watches the lake, and a restart rebuilds what it had instead of
// starting empty.
//
// There is one builder, not two. Nothing but the Recorder turns events
// into updates, so a detached workspace and a combined process cannot
// drift apart in what a number means.
//
// Reading the whole log at every start would cost more as the lake aged:
// the engine flushes after each committed epoch, and an object store
// cannot append, so a run of N epochs leaves N files. The recorder
// therefore writes, next to the update history it stores, how far that
// history has read the log (updates/position.json), and a restart reads
// only the events the history does not already hold. A lake written
// before positions existed keeps its stored history and follows the log
// from where it stands at startup; the first update to finish writes a
// position, and from then on a restart resumes exactly.
//
// # What a restart keeps, and what it does not
//
// Durable, and the same after a restart or in a workspace that only
// reads the lake:
//
//   - every finished update with its flows, epochs, spans, expectations,
//     schema changes, rows, bytes, errors and per-epoch process metrics;
//   - why each update ran: its cause, its reason and whether a full
//     refresh was asked for travel on the run_started event;
//   - an update that a crash interrupted, which the next start closes
//     rather than showing as running for ever.
//
// Live only, by decision, with the reason:
//
//   - Whether a pipeline is paused. Pause is in-memory scheduler state
//     today; making it durable is the job of the control-plane plan's
//     step 3, which gives every control action a durable command record
//     rather than persisting one boolean on its own.
//   - The sampler's metric time series (observe.Sampler). The series are
//     a view of the process's own registry over the last hour. The
//     numbers behind them are in the event log, so a restart does not
//     lose the facts, only the plotted window.
//   - The Prometheus registry's counters. A counter that restarts with
//     its process is what every scraper expects, and rate() handles the
//     reset; rebuilding them from the log would make them disagree with
//     the scrape interval around a restart.
//   - The message ring that feeds server-sent events, and the per-process
//     id its message ids carry. It is a catch-up buffer for a browser
//     that was connected, not a record. Catching up across processes is
//     the control-plane plan's step 6.
//   - Trigger state: when a source is checked next, backoff, queue
//     position, and which pipeline waits for which upstream. It is what
//     the scheduler intends to do next, not what happened; a process that
//     is not scheduling has no use for it.
//   - The compiled description of a pipeline (PipelineInfo), which comes
//     from the pipeline definitions, not from the lake. A workspace with
//     no definitions nearby needs a catalog in the lake: the
//     control-plane plan's step 2.
//   - The engine's warm state between updates. It is a deliberate
//     performance property of a running engine and means nothing to a
//     reader of the lake.
//
// # The cost
//
// An event is in the model once the engine has flushed it, which it does
// when an update starts, after each committed epoch, on the first skipped
// epoch of a quiet stretch, and at the end of a run. So "what is it doing
// right now" has a freshness, where it used to be the scheduler's own
// memory. The engine's flush hook wakes the source, so the lag is a write
// and a read, not a poll interval.
package observe

// Package replay pushes many batches of page views and user changes
// through the engine, some of them late, out of order or twice, and checks
// every update against an oracle.
//
// # The scenario
//
// Event time is cut into 15-minute slots (Size.Slots). Each slot has three
// files: its page views (JSON, Size.Events records, version 1), corrections
// of some of them (JSON, version 2 of every view with id % 40 == 7 that has
// a user), and user changes (CSV: new users, updates, deletes, and stale
// changes whose sequence is below the user's latest). The slots are event
// time only: the runner never waits. It writes a batch, runs one update,
// and goes on to the next batch as soon as the update returns.
//
// Gen.Schedule says which files arrive before which update. Most slots
// arrive in their own batch, but a fixed pattern holds some views up (so
// their corrections arrive first), swaps two slots, sends some files twice
// under new names, holds user changes up, and adds empty batches. The
// disorder is data in the schedule; the runner treats every batch alike.
//
// # The data
//
// No file of the input is stored for longer than it is needed. Each one
// is generated from the seed just before the engine needs it and deleted
// once the update that read it has committed, so a gigabyte of input
// costs the few files in flight, not a gigabyte. By default the files do
// not touch the file system at all: Config.Landing takes a mem:// URL,
// and the command's -input flag chooses. Config.KeepInput keeps them,
// which a kept run needs so that the stream command can open it.
//
// Deleting a file that has been read is safe because the engine reads
// each file exactly once, and its offset names every file it has
// processed. The two things that would read an old file again, replaying
// an epoch that did not commit and recomputing a table from the start of
// history, cannot happen here: an update returns only after its epoch
// commits, and the checks below fail the run on any recompute or full
// refresh. A wrong deletion shows up as a failed run, not a wrong
// result.
//
// # Two ways to deliver
//
// The default delivers the schedule batch by batch, one update each.
// Config.Full delivers every file before the first update, so the engine
// loads the whole input at once, in as many epochs as the file source's
// per-epoch byte budget needs. The two must end in the same tables, with
// the same checksums and totals, and that is checked against the same
// golden file; what they cost in memory is what differs. Config.
// Continuous is a third way: one engine with a continuous trigger while
// the batches are written back to back (see RunContinuous). Continuous
// runs keep their input, because nothing tells the runner when a file has
// been read.
//
// # What a run measures
//
// Besides time and rows, every run reports what it allocated, in bytes
// and objects, per input row, and how the peak and live heap move over
// the run. Config.Measure adds the allocations of each step of an epoch
// (plan, offset_log, read, compute, write, checkpoint) and of each layer of the
// pipeline (see Layer), which is what makes a change to one layer
// visible. It runs the operators one at a time, because that is what
// makes an operator's share its own, so a run with it measures memory
// and not speed.
//
// The pipeline (see SQL) is a medallion: bronze events_raw keeps every
// record; events applies AUTO CDC on event_id ordered by version (so a
// resent file changes nothing and a correction wins in any order) and drops
// views without a user; users (SCD type 1) and users_history (SCD type 2)
// apply the user changes; three materialized views count views per hour,
// per page and device, and per country of the current user.
//
// Every RestartEvery batches the engine is closed and a new one continues
// from the checkpoints.
//
// # The oracle
//
// Oracle keeps the expected state in plain slices and maps, written from
// the meaning of the pipeline and sharing no code with the engine. After
// each batch it knows every table's rows, a checksum per table (the sum of
// row hashes, so order does not matter), and how many rows each table must
// gain and lose in the batch. It keeps the gold tables up to date batch by
// batch, and at each full check computes them again from scratch to check
// itself.
//
// # The checks
//
// Correctness. Every CheckEvery batches, and after the last, the gold
// tables are compared row by row and every other table by row count and
// checksum. A difference names the batch, the table and the first rows that
// differ. This proves that the result does not depend on the order or the
// number of times records arrive, and that a restart loses nothing.
//
// Exact efficiency, after every batch:
//
//   - each file source read exactly the rows of the files delivered in the
//     batch: every file is read once, a late file is still read, and no
//     file is read again;
//   - each table committed exactly the rows the oracle says changed: an
//     update writes the difference, not the table;
//   - a non-empty batch is one epoch, and an empty batch commits nothing;
//   - no epoch is a recompute, and no table is fully refreshed or
//     recomputed when the engine reopens.
//
// The efficiency bound. Every node's input rows (NodeEvent.RowsIn) in an
// update must not exceed the batch's work:
//
//	W = V + 2U + Σ (added + removed of each table) + F
//
// where V is the view records delivered, U the user records delivered (two
// sources read them), the table changes are the oracle's, and F is the join
// fan-out: for each user whose current row changed, its rows added and
// removed in users times its number of views in events. Each node's input
// is one of these: a source reads V or U; the CDC, filter and table nodes
// read at most V or U; an aggregate reads its table's changes; the join
// reads the changes of events and users; and the aggregate after the join
// reads the join's output, which is the changes of events plus F, because
// a user change legitimately touches that user's joined views. Every term
// counts changes of this batch, so W does not grow with the tables. A node
// that rescanned a table larger than W fails the check; at the larger sizes
// the tables hold many times W. Result.Worst reports the largest ratio
// RowsIn / W seen.
//
// The golden file testdata/<size>.golden.json holds the final row counts,
// checksums and totals of a run with seed 1; it is a fixed point that
// catches a change in the generator, the oracle or the engine.
//
// # The decimal measure
//
// The small-money size (Size.Money) gives every view but one in eleven an
// exact price of up to 99,999,999.99, and a correction a price of its own.
// The bronze table reads it as a DECIMAL(10, 2) through a schema hint,
// from the digits in the file, and the gold view revenue_per_page counts,
// sums and averages the prices per page as corrections and resent files
// update the events. The oracle writes the expected sums and means in
// whole cents and millionths, so a total that went through a float would
// differ. Its golden file is its own: the other sizes write and check the
// same bytes as before prices existed.
package replay

# Managed tables: optimize, vacuum and an automatic policy

Roadmap track I, steps I1–I4. A managed table keeps itself small and fast to
read without anyone running a command: it packs its small files, consolidates
the weights that cancel out, deletes what no retained version needs, writes a
log checkpoint so opening it stays bounded, and cleans the log behind that
checkpoint.

The decisions in this plan that are architecturally significant are drafted as
ADR **proposals** at the end. They are not in `plans/architecture/` yet: the
retention default and the policy thresholds are the two choices a reader will
want to argue with, and they should be argued with before they are ratified.

## What was there before

`table.Compact` rewrote the whole table into one file and marked the commit as
a checkpoint, by hand only. Nothing deleted a file except `Drop`. Nothing ran
on its own. A table written one small commit at a time therefore grew one data
file and one log entry per epoch for ever, and every reader paid for all of
them.

## The four operations

All four are commits or deletes that no writer waits for. A maintenance commit
claims its version with `PutIfAbsent`, exactly as a writer does: if a pipeline
wins the race, maintenance re-reads and tries again, and if maintenance wins,
the pipeline's own retry loop handles it. That is the whole of the concurrency
story — there is no new lock and no new ordering rule.

Each maintenance commit carries `DataChange: false` and an `Operation` field
naming what made it, so the UI and the CLI can say "OPTIMIZE" instead of
guessing.

### Optimize (`table.Optimize`)

Bin-packs the live files that are below `TargetFileSize` into groups that each
add up to about one target, and rewrites only those groups. A group of one is
skipped: rewriting a file to itself is pure cost. Files at or above the target
are never touched.

Merging a group consolidates the Z-set weights inside it, so a row inserted and
retracted within the group disappears. A group is a *subset* of the table, so
the merged output can legitimately hold negative weights — a retraction whose
insertion lives in another file. That is why the merge helper takes a
`keepNegative` flag: a full compaction drops non-positive weights, a partial
optimize must not.

The commit is not a checkpoint. It records `Removes` (the files it replaced)
and `Adds` (the files it wrote), so the live set is the old one minus the
removes plus the adds, and the change feed of every retained version still
reads the files that version's commit named.

### Checkpoint (`table.Checkpoint`)

Writes a commit that lists the live file set and changes no data. Opening the
table then reads backwards only as far as this commit.

It carries one new field, `Retractions`. `stateAt` uses a checkpoint to set
`noRemovals`, the fast path that lets `RowPreview` and `RowChunks` stream rows
without consolidating. Compaction's checkpoint earns that flag because it
consolidated everything; a checkpoint written over an optimized-but-not-
consolidated table has not. `Retractions: true` says so. The field is absent in
every log written before this change, and absent means what it meant then, so
old tables and old checkpoints still load.

### CleanLog (`table.CleanLog`)

Deletes the log entries below the newest checkpoint that is at or below the
retention cutoff. It deletes oldest first, so a crash part way through leaves a
*shorter* log, never one with a hole: what survives is always a stretch of
versions ending at the latest and starting at a checkpoint.

Readers were taught to expect that. `Log()` starts at the oldest surviving
version instead of version 1; a checkpoint whose row count is not in the log
computes it from its own files; the walk that resolves a writer's epoch stops
at a checkpoint and, if it runs off the start of the log, says the version it
wanted is past retention rather than reporting a missing file.

### Vacuum (`table.Vacuum`)

Deletes data files that no retained version needs, plus orphans — files written
by a commit that never landed.

The retained set is computed in full **before** the first delete:

```
needed = live(latest)
       ∪ ⋃ adds(v)     for v in [keepFrom .. latest]
       ∪ ⋃ removes(v)  for v in (keepFrom .. latest]
```

`keepFrom` is the oldest version whose commit timestamp is at or after the
cutoff. `adds(v)` keeps the change feed of every retained version readable.
`removes(v)` is taken for versions *above* `keepFrom`: a file removed at
version v was live at v-1, so it is needed only if v-1 is retained. Including
`removes(keepFrom)` instead was the first version of this code, and it kept
alive exactly the files that the optimize immediately before had replaced —
vacuum deleted nothing.

A file not in `needed` is deleted only if its modification time is at or before
the cutoff and non-zero. That is what collects orphans without racing a writer
that is part way through its own commit: a file being written right now is
younger than the cutoff.

Crash safety needs no journal. Every delete removes an object that is already
unreachable from every retained version, so an interrupted vacuum leaves a
table that is correct and merely larger than intended; the next vacuum finishes
the job.

## Measuring and deciding

`table.Measure` reads one `Stats`: live files, live bytes, how many live files
are below the small-file size, stored files and bytes, dead bytes (stored minus
live), log entries, entries since the last checkpoint, and the oldest surviving
version.

`table.Policy` holds the thresholds, and `Policy.Decide` turns a `Stats` into
an ordered list of actions. `table.Maintain` runs them. The order is fixed —
optimize, checkpoint, clean log, vacuum — because each one feeds the next:
optimize is what makes bytes dead, the checkpoint is what lets the log cleanup
delete anything, and vacuum is what turns the dead bytes back into free space.
Each action re-decides from a `Stats` updated by the ones before it, so one
pass does the whole chain instead of needing four epochs to get there.

## Running it from the engine

The engine starts one maintainer goroutine per run. After an epoch commits,
`execute` hands it the tables that were written and returns; the maintainer
does the work on its own goroutine, outside the epoch's sync group, and a run
waits for what it started before it reports itself finished.

It never blocks a commit and never reorders one. The only shared resource is
the table's commit log, and both sides claim versions the same optimistic way.
One goroutine does all the work and takes the pending tables in sorted order,
so what it does is independent of the number of cores.

What each pass did goes into the event log as a `table_maintenance` event,
carrying the measurement it decided from and one line per action. A failure is
logged and emitted at warn level and never fails the pipeline: maintenance that
cannot run is a table that is bigger than we would like, not a wrong answer.

**It is off unless asked for** — `ManagedTables(policy)` for a whole engine,
`ManageTable(name, policy)` for one table. Two reasons. Vacuum deletes data, and
a default that deletes data is a bad default. And optimize changes the order of
the live files, which is the order a snapshot returns rows in, so turning it on
by default would silently change what existing tests and existing readers see.

One knock-on change: events of a single pipeline are now handed to `OnEvent`
one at a time, because maintenance emits from its own goroutine and a watcher
of one pipeline should not have to expect two of its events at once.

## What was crash-tested

Two harnesses, both at every single write.

`table.TestMaintenanceCrashMatrix` records the writes of one maintenance
operation — optimize, vacuum, checkpoint, clean log — and replays the store
that a crash at each of them would leave, under a process kill, a power loss,
and a power loss with a torn final write. For every image it checks that the
table still opens, that its contents are the pre-state or the post-state and
nothing in between, that a following commit still works, and — for the
operations that keep history — that the change feed of the retained versions
still reads.

`engine.TestACIDCrashMatrix` gained a `medallion_managed` case: the same
medallion pipeline with every table managed and thresholds low enough that an
optimize, a checkpoint, a log cleanup and a vacuum all land inside the recorded
epoch. The recorded epoch grows from 17 objects to 58, and the suite's crash
count from 258 to 444. Each image gets the same treatment the other ACID cases
get: recover, re-run, compare the tables against the reference run.

## What it is worth

`bench/cmd/managedtable`, 5 runs, each a fresh local table written with 1000
commits of 5 rows, measured before maintenance and after. Median first, then
the range across the 5 runs. The shared benchmark lock was held for the series.

| | before | after | change |
|---|---|---|---|
| bytes on disk | 631537 B [631517..631546] | 284482 B [284481..284482] | 2.2x |
| data files | 1000 | 1 | 1000x |
| live files | 1000 | 1 | 1000x |
| log entries | 1000 | 1 | 1000x |
| snapshot read | 249555 us [108825..1263209] | 4693 us [3596..6805] | 53x |
| table open | 146540 us [59484..373132] | 1039 us [510..2599] | 141x |

"Table open" is a writer that has not committed yet, so its walk reads the log
backwards to the latest checkpoint. A writer whose own commit is the latest
version finds it in one read however long the log is, so it is not what this
measures and not what checkpoints fix.

Reading the numbers:

- **The counts are what the times are made of.** Before, a snapshot opens 1000
  log entries and 1000 data files; after, it opens 1 and 1. The measured
  speedups (53x and 141x) are below the 1000x drop in opens because both sides
  pay a fixed cost that does not scale — decoding 5000 rows in the snapshot
  case, and about half a millisecond of bucket and file setup in the open case.
  The counts have no run-to-run variance at all; they are the solid part of
  this table.
- **The before-side times are noisy, by a factor of twelve.** One run's
  snapshot took 1.26 s against a median of 0.25 s. The work is 2000 file opens
  on a Windows filesystem with a virus scanner in the path, and that per-open
  cost is what varies, not anything in our code. The after side, doing 2 opens,
  varies by a factor of two. Treat the medians as the honest figures and the
  ratios as lower bounds for a quiet machine.
- **2.2x on bytes is smaller than it looks, and it is the right number.** This
  workload inserts 5000 distinct rows and retracts nothing, so every row byte
  is live and irreducible: roughly 250 KB of the 284 KB left afterwards is the
  rows themselves. What the 347 KB saving removes is almost entirely per-commit
  log metadata — 1000 JSON commit records down to one checkpoint. A workload
  where rows cancel frees data bytes too, because optimize consolidates weights
  within a group; `TestOptimizeDropsCancelledRows` covers that case, and it is
  not what this benchmark is shaped to show.
- **Disk use is now bounded, which is the point.** Before this work the only
  bound was the number of epochs ever run. After it, a managed table's size is
  its live rows plus the retention window.

## ADR proposals

These two are drafted for review. Neither is in `plans/architecture/` yet.

---

### ADR-0016 (proposed) — Delete data files only after a retention period, defaulting to seven days

- **Status:** Proposed
- **Date:** 2026-12-11
- **Domain:** Storage and table format
- **Confidence:** Medium
- **Supersedes:** None
- **Superseded by:** None

#### Context

Until now nothing deleted a data file except `Drop`, so disk use grew without
bound and the question never arose. Optimize makes it urgent: it replaces live
files, and without a vacuum every byte it replaces stays for ever, so the
feature that was supposed to bound disk use would double it.

Deleting is not safe in general. A reader holding a version from before the
delete still wants that version's files, and the format gives a reader no way
to announce itself: `table.SnapshotAt`, `table.Changes` and the CDC sources
open files by the path a commit names, with nothing between them and the
bucket. A delete that is correct against the latest version can still break a
reader that started a second earlier.

#### Options considered

| Option | For | Against |
|--------|-----|---------|
| A. A wall-clock retention period, default seven days, with a one-hour floor that an explicit option can lower | No reader bookkeeping; the bound is easy to state and easy to reason about; matches what Delta Lake and Iceberg settled on, so the number is not novel | Wall-clock is a guess, not a guarantee: a reader paused longer than the period still breaks. Needs roughly synchronised clocks between writer and vacuum |
| B. Track open readers (leases, a reader registry) | An exact answer; no reader can ever be broken | Readers are processes, CLI invocations and other machines; a lease needs renewal, expiry and a story for a crashed reader, which is the same guess with more machinery. A missed renewal deletes data |
| C. Reference-count from the retained log | Exact against the log, no clocks | Says nothing about a reader holding a version the log no longer has, which is the case that matters. Still needs a time bound to cut the log |
| D. Never delete (do nothing) | Trivially safe | The feature does not exist; disk grows for ever |

#### Decision

Vacuum deletes a data file only when it is needed by no version inside a
retention window *and* its modification time is at or before the window's
cutoff. The default window is seven days (`table.DefaultRetention`). A caller
may shorten it with `table.Retention(d)`, but anything below one hour
(`table.MinRetention`) is refused with `table.ErrRetentionTooShort` unless the
caller also passes `table.AllowShortRetention()`, which exists for tests and
for an operator who knows no reader is running.

**Tradeoff accepted:** a reader that holds a snapshot open for longer than the
retention period can fail, and nothing stops it. We are buying a simple,
dependency-free, crash-safe deletion rule at the price of a guarantee that is
statistical rather than absolute, and we are copying the industry's number
rather than deriving our own.

#### Consequences

- **Positive:** disk use is bounded by the live set plus a week of history.
  Orphans from failed commits are collected by the same pass, for free, because
  a file no retained commit names and that is older than the cutoff is exactly
  an orphan. No new metadata, no new file, no new protocol.
- **Negative:** correctness now depends on clocks being roughly right across
  machines that share a bucket. A long-running reader is a hazard with no
  warning. The explicit short-retention escape hatch is a foot-gun by design.
- **Follow-on work:** if a reader-side guarantee is ever needed, the natural
  shape is a reader that pins a version by writing a small marker that vacuum
  reads — which is option B, bought later, when something actually needs it.

#### Related

`table/vacuum.go`, `table/crash_test.go`, this plan's retained-set derivation.

---

### ADR-0017 (proposed) — Decide maintenance from measured table statistics, off by default

- **Status:** Proposed
- **Date:** 2026-12-11
- **Domain:** Operations
- **Confidence:** Medium
- **Supersedes:** None
- **Superseded by:** None

#### Context

Optimize, checkpoint, clean log and vacuum exist, but something has to decide
when to run them. The engine is the only component that knows a commit just
happened, and the roadmap asks for Unity-Catalog-style predictive optimization:
the engine manages the table, the user does not.

The hard constraint is that exactly-once and crash safety come first.
Maintenance must not be able to delay a commit, reorder one, or change what a
pipeline writes.

#### Options considered

| Option | For | Against |
|--------|-----|---------|
| A. Measure after each commit; a threshold policy decides; run on a separate goroutine; off unless asked for | Thresholds are inspectable and testable, and a user can read the event log and see why something ran. Nothing happens on the commit path | Measuring costs a listing per decision. Thresholds are hand-picked numbers that will need tuning |
| B. Run maintenance inline, in the commit path | No extra goroutine, no concurrency question at all | Puts a multi-second rewrite in the middle of an epoch. Directly contradicts the constraint |
| C. A fixed schedule (every N epochs, or a timer) | Trivial to implement and predict | Does work that is not needed on a quiet table and not enough on a busy one. Cannot answer "why did this run?" |
| D. A learned or predictive model | What "predictive optimization" suggests | No training data, no way to test it, and a model is a dependency. Nothing to predict yet |
| E. Leave it manual (do nothing) | Zero risk | The table is not managed; the user has to know about four operations |

#### Decision

After each epoch commits, the engine hands the written tables to a single
maintainer goroutine. It calls `table.Measure` and `Policy.Decide`, which turns
file count, small-file ratio, log length, entries since the last checkpoint and
dead-byte ratio into an ordered list of actions, and runs them in the fixed
order optimize → checkpoint → clean log → vacuum, each re-deciding from the
statistics the ones before it changed.

It is **off by default**. `ManagedTables(policy)` turns it on for an engine and
`ManageTable(name, policy)` for one table, and either can turn it off again.
Every pass that does something emits a `table_maintenance` event carrying the
measurement and one line per action.

**Tradeoff accepted:** the default thresholds (16 small files, half the live
files small, 100 entries since a checkpoint, 1000 log entries, a third of the
bytes dead, one minute between passes) are reasoned, not measured. They will be
wrong for some tables, and the only evidence that they are wrong will be the
event log.

#### Consequences

- **Positive:** a managed table stays small and fast to open with no operator
  action. The decision is a pure function of a `Stats` value, so it is table-
  driven-testable without touching a disk. The event log makes every action
  explainable after the fact.
- **Negative:** on by default would change the order a snapshot returns rows
  in and would delete data, so it is off, which means most users will not get
  it. Measuring costs a bucket listing per decision — cheap locally, not free
  on object storage. One goroutine for all tables means a huge table's optimize
  delays a small table's checkpoint.
- **Follow-on work:** tune the thresholds against real tables and record what
  the event log showed. If the single goroutine becomes a bottleneck, bound the
  work per pass rather than adding goroutines, so the behaviour stays
  independent of core count.

#### Related

`table/policy.go`, `engine/maintain.go`, `engine/events.go`, ADR-0016 above.

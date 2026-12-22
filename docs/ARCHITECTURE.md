# ARCHITECTURE.md

Current-state architecture. Decisions and their trade-offs live in
**[plans/architecture/](../plans/architecture/)** (start at
[DECISIONS.md](../plans/architecture/DECISIONS.md)).

> **State (2026-12-20):** this describes the code as built. Update this
> file when the code and this description differ. For project status and
> the next steps, read
> [the MVP milestone](../plans/development/2026-12-20-mvp-milestone.md).

## Overview

A user describes a pipeline in one of three ways: the struct-free Go API
(package `stream`, primary), SQL files in the Databricks pipeline syntax, or
the optional typed struct API (package `typed`). A pipeline has sources,
streaming tables, materialized views, AUTO CDC tables, and the operators
between them. The Go API and SQL bind into one logical plan (`plan`), which
compiles to a graph of nodes; the typed API builds nodes directly. An engine runs many pipelines at the
same time. Each pipeline runs as a loop of **epochs** (micro-batches): read the
new input, push the changes through the graph, store each table's changes, then
save a checkpoint.

```mermaid
flowchart LR
    subgraph user["Front ends"]
        GO["Go API (stream)"] --> P["Logical plan (plan)"]
        SQL["SQL files (internal/sql/...)"] --> P
        TY["Typed API (typed)"]
    end
    subgraph runtime["Runtime (erased)"]
        G["dataflow graph of Nodes"]
    end
    SRC["Sources: files, Kafka, Delta, manual rows, table change feed"] --> G
    P -- "compile" --> G
    TY -- "Build()" --> G
    G --> T["Tables (our table format)"]
    G --> X["Extra sinks (ExportTo)"]
    E["Engine: epochs, scheduling, checkpoints"] -- "steps" --> G
    T -- "change feed" --> SRC
```

## The data model: everything is a stream of changes

Every dataset, at every point in the graph, is described per epoch by a
**delta**: a Z-set, which is a list of rows with integer weights.

- `+1` means a row was added; `-1` means a row was removed. An update is
  `-1 old` plus `+1 new`.
- A streaming table's delta has only positive weights (append-only).
- A materialized view's stored content is the sum of all its deltas.
- Consolidation merges equal rows and drops rows whose weights sum to zero.

Theory: DBSP (Budiu et al., VLDB 2023). Linear operators (filter, map,
flat-map, union) apply directly to deltas. Joins use
`Δ(A⋈B) = ΔA⋈B + A⋈ΔB + ΔA⋈ΔB`. Aggregates keep per-group state and emit
`-old +new` for each changed group. Because all table kinds use the same model,
there is one runtime, not one per table kind (ADR-0001).

## Package map

| Package | Role |
|---|---|
| `.` (package `stream`) | **Primary user API**: the struct-free DataFrame API (`NewPipeline`, `ReadFiles`, `Select`, `Where`, `Join`, `GroupBy().Agg()`, `Func`), `pipeline.SQL` and `pipeline.LoadSQLDir` |
| `row/` | Dynamic values, comparable positional rows, schemas and schema evolution |
| `plan/` | Logical plan shared by both front ends: binding, schema propagation, optimizer, compiler to the dataflow, fingerprints, `Explain`, and `Format`, the canonical text of a plan |
| `internal/sql/` (`token`, `lexer`, `ast`, `parser`, `funcs`, `bind`) | SQL front end: Databricks pipeline syntax parsed and bound into `plan`. Users reach it through `pipeline.SQL` and `pipeline.LoadSQLDir` |
| `zset/` | `Change`, `Batch`, consolidation and integration helpers |
| `typed/` | Optional typed API over Go structs: `Pipeline`, `Stream[T]`, operators, and the typed `Source[T]` / `Sink[T]` contracts |
| `typed/typedtest/` | Test harness for typed pipelines |
| `internal/dataflow/` | Erased graph: `Node` interface, typed operator nodes, topological order, plan validation |
| `storage/` | `Bucket` interface, URL opener, local disk and in-memory backends |
| `storage/s3/` | Our own S3 client: SigV4 signing, List/Get/Put, conditional Put, Delete |
| `storage/adls/` | A read-only bucket for Azure Data Lake Storage Gen2 (`abfss://`) |
| `storage/storagetest/`, `storage/s3/s3test/`, `storage/adls/adlstest/` | Test helpers: a storage contract test, and fake S3 and ADLS servers |
| `format/` | Typed row codecs: JSON Lines, CSV |
| `source/files/` | File source like Auto Loader: list a prefix, read each new file once |
| `source/kafka/` | Reads one Kafka topic. The engine owns the offsets. Uses the approved module `franz-go` |
| `source/delta/` | Reads a Delta Lake table as a source. It never writes to the table. Uses the approved module `parquet-go` |
| `source/manual/` | Rows written in the pipeline itself |
| `table/` | Our table format: commit log of Z-set delta files, snapshots, change feed, compaction |
| `engine/` | Runs many pipelines: epochs, DAG scheduling, offset log, commit log, checkpoints, triggers, event log, retries |
| `internal/decimal/` | Exact 128-bit decimal arithmetic for `DECIMAL(p, s)` (ADR-0026) |
| `internal/spine/` | Sorted files on disk, used for join state on disk |
| `internal/membudget/` | The memory limit of an engine: how it is divided among pipelines and epochs, and the ledger of what they hold |
| `inspect/` | The data inspector: one response shape for the rows at any node (`Rows`, with the Z-set weights and what looking cost), a bounded `Preview` that runs a draft over a prefix of its real sources and writes nothing, column profiles, and the input-versus-output comparison of one step. The live tap, the editor's preview and a table's committed rows all answer in it |
| `observe/` | The run model the dashboard shows (pipelines, updates, flows, epochs, spans), recorded from engine events, with persisted update history and metric samples |
| `lineage/` | Where every column comes from: the column graph derived from the bound plan (`Trace`, `Impact`), the snapshots under `<storage>/_catalog/_lineage/`, and `Versions`, the epochs and files behind a committed table version |
| `internal/metrics/` | Our own metrics library: counters, gauges, histograms, and the Prometheus text format |
| `internal/catalog/` | The three-level namespace over a lake (`catalog.schema.table`): its files under `<storage>/_catalog/`, the reader that joins them with the tables themselves, and the registration a running service does |
| `schedule/` | The long-lived service: triggers (every, on_arrival, continuous, cron, manual, once), cheap source checks, upstream wake-ups, live creation and replacement with a tracked update ID, control (pause, resume, run now, full refresh, cancel) |
| `server/` | `stream serve` as a library: HTTP API, SSE, `/metrics`, health checks, auth; `server.New` (Go pipelines) and `server.FromConfig` (`stream.yaml`) |
| `server/internal/ui/` | The embedded dashboard: plain HTML, CSS and JavaScript with no build step |
| `budget/` | What one pipeline may spend, and what to do when it spends more (ADR-0020) |
| `freshness/` | How far behind its sources a table may fall (ADR-0021) |
| `notify/` | Posts pipeline events to webhooks |
| `config/` | Reads `stream.yaml` with our own strict YAML-subset parser: defaults, validation with line numbers, `${VAR}` expansion |
| `internal/sqlproject/` | Builds the pipelines of a SQL project (folders of `.sql` files and their defaults), shared by the CLI and `server.FromConfig` |
| `sqlproject/` | One function, `LoadDir`: the pipelines of a project folder, wired to read each other's tables by name, for a program that runs them itself |
| `internal/cli/` | The `stream` commands; `stream --help` lists them |
| `cmd/stream/` | The `stream` binary: a thin `main` over `internal/cli` |
| `internal/scenario/` | Test scenarios (a medallion over four days, three shop pipelines) for the e2e and server tests |
| `examples/` | Standalone runnable examples, one way to use stream per folder |

**What is public.** Before 1.0 even public packages can change without
compatibility shims (ADR-0023). A package stays public only when a user needs it:
they import it, or a public signature names its types (for example
`plan.Source` in `FromSource`, `zset.Batch` in `typed`, `schedule.Trigger`
in `server.Pipeline`). Everything else lives under `internal/`.

Dependencies point inward: `zset` depends on nothing; `stream` and
`internal/dataflow` depend on `zset`; `format` uses only `row`, and
`storage` uses only `internal/drive`; `table` and `source/files` build on
`typed`, `row`, `internal/dataflow` and `storage`, and `source/files` also
uses `format`; `engine` uses all of them. The service is layered on top: `config` names the values of `plan`, `budget` and `freshness`;
`observe` records `engine` events; `schedule` drives `engine` and reports to
`observe`; `server` puts `schedule`, `observe` and `internal/sqlproject`
behind HTTP; `internal/cli` uses `server`; `cmd/stream` is `internal/cli`.
The engine does not import any of them. Only `source/kafka` (franz-go) and
`source/delta` (parquet-go) import a third-party module. Package `stream`
and the service reach them through these two sources. The core (`zset`,
`row`, `plan`, the dataflow, the engine) never imports one (ADR-0015).

## Dynamic rows and the logical plan

Most pipelines use dynamic rows (ADR-0007). A `row.Row` is a comparable,
position-encoded value, so it can be a Z-set element and a map key with no
reflection. Each batch carries its `row.Schema`. Columns are only ever
appended, so a row written under an old schema is the same row under a newer
one. Sources infer the schema from the data and evolve it by mode
(`AddNewColumns` by default, `Rescue` into `_rescued_data`,
`FailOnNewColumns`, `NoEvolution`); `int` widens to `float`.

Both front ends bind into package `plan`: scans, filters, projections (with
a live `*` that follows new columns), joins (inner, outer, semi, anti,
lookup), aggregates, distinct, the first row of each partition
(`row_number() = 1`), union (also by name), AUTO CDC, expectations and
sinks. Names and types are checked when the pipeline is built, so a typo
fails before any data is read, with a position and a suggestion. Expressions
compile to closures over column positions. Each compiled table has an `Explain` tree, which `stream validate` prints.

`SUM` and `AVG` keep the exact total of each group and round it once, when it
is read. So a result depends only on the rows in the group, not on their order,
on rows that have left, or on a restart. `0.1 + 0.2` still gives
`0.30000000000000004`, because the inputs are binary floats. A `SUM` of
integers that does not fit `BIGINT` at the end of an epoch fails that epoch.
The error names the group and the total. State that an older build saved for
these two aggregates is refused and needs a full refresh.

`DECIMAL(p, s)` is exact (ADR-0026). A value is a 128-bit integer of units
of 10^-s; the column's schema holds the precision and scale, so a row holds
only the number. Arithmetic follows the Spark type rules and cuts results to
38 digits. `SUM` and `AVG` of a decimal keep an exact total in a newer state
format that an older build refuses. Every overflow, of a decimal or of a
`BIGINT` expression, fails the run with an error that wraps
`dataflow.ErrOverflow`. The runner does not retry it.

`VAR` and `STDDEV` (population and sample) keep, per group, the count, the
exact sum of the values and the exact sum of their squares: a
`dataflow.SquareSum` for integers and decimals, a `FloatSum` for floats.
The result is a `DOUBLE` worked out as an exact fraction and rounded once,
so it, too, depends only on the rows in the group. A file source reads a
column with a `DECIMAL` schema hint from the text as written, and the Delta
source reads Delta `decimal(p,s)` columns into exact decimals.

Each table stores a definition fingerprint and its schema. At each start the
engine compares them with the code (ADR-0008) and gives each table a
decision: `new`, `unchanged`, `schema_grew` (no work), `recompute` (evaluate
the table again, compare with what is stored, and commit only the
difference), `new_data_only`, `breaking` (needs `--full-refresh`) or
`full_refresh`. A recompute reads the history and the stored tables a piece at
a time. It holds a table's new contents up to a limit and reads the stored
rows past them, so a table that fits is compared without writing anything but
the difference. Only the part of a larger table that does not fit goes through
temporary files.

## Typed at the edges, erased inside

Users work with `Stream[T]`. Go interfaces cannot have generic methods, so the
runtime cannot be a set of generic interfaces. Instead the runtime is a
non-generic graph (`internal/dataflow`). Each typed operator is a generic struct
that implements the erased `Node` interface:

- `Step(ctx, inputs []any) (any, error)`: each `any` is a whole
  `zset.Batch[X]`. The type assertion happens once per batch, not per row.
- `Snapshot(w)` / `Restore(r)` save and load operator state.

Insertion order of nodes is already a topological order, because a stream can
only use streams that already exist. `Pipeline.Build()` validates the plan:
unique table names, required options, the append-only rule for streaming
tables, and at least one table.

Operators that wrap the element type (joins, later windows) are package
functions, not methods, because Go 1.27 rejects such generic methods as an
instantiation cycle (ADR-0005).

## Epochs and exactly-once

Each pipeline runs a loop of epochs (ADR-0003). Paths are under the pipeline's
checkpoint location.

```mermaid
sequenceDiagram
    participant E as Engine
    participant S as Sources
    participant G as Graph
    participant T as Table sinks
    participant C as Checkpoint bucket
    E->>S: 1. Plan: to = Latest(from) per source
    E->>C: write offsets/<epoch>.json (PutIfAbsent)
    E->>S: 2. Read(from, to)
    E->>G: step the graph (independent nodes in parallel)
    E->>T: 3. Commit(epoch, delta), idempotent by epoch
    E->>C: 4. write changed node state, then state/<epoch>.json (manifest)
    E->>C: write commits/<epoch>.json — the epoch is now done
```

1. **Plan.** For each source, `to = Latest(from)`. If nothing is new, skip the
   epoch. Write `offsets/<epoch>.json` (the from/to range per source) with
   `PutIfAbsent`.
2. **Execute.** Read each source's range and step the graph. Nodes whose inputs
   are ready run in parallel, up to `Parallelism`. Inside a node, large
   batches of maps, filters and join probes are split into parts that run at
   the same time; each part writes its own slice of the output, in input
   order. The file source decodes the files of an epoch in parallel and
   takes the results in key order. When an epoch has fewer files than
   cores, a large JSON Lines file is decoded in parts that start at line
   starts, in the same way. The output does not depend on the number of
   cores.
3. **Commit outputs.** Every table sink commits its delta for this epoch.
   Commits are idempotent: committing the same epoch twice is a no-op. A
   dynamic table's data file is encoded in parts of 4096 changes at the
   same time and written in order, so its bytes do not depend on the
   number of cores.

   Before the commits the epoch is audited: gates, contracts and auditors
   may refuse all of it, or hold single rows back in a quarantine table.
4. **Checkpoint.** Write the state of the nodes that changed and the state
   manifest (see State store), then the commit-log entry
   `commits/<epoch>.json`. The commit-log entry is the single point that marks
   the epoch done.

**A file larger than memory is still one epoch** (ADR-0025). Steps 2 and 3
then run in rounds. Each round reads a piece of the file, steps the graph over
it and *stages* what each table gained: a data file that no log entry names.
After the last piece, a round without input lets out what could only be known
at the end, such as the totals of an aggregate. The audit then reads the staged
files back and judges the whole epoch, and one log entry per table names them.
Until then no reader sees any of the file. A failure deletes the staged files,
and the epoch starts again from the last commit. Memory holds one piece, the
operators' state, and the net change of the nodes that answer at the end.

**Recovery.** Load the latest committed epoch `E` and its state. If
`offsets/E+1` exists without `commits/E+1`, re-run epoch `E+1` with exactly
those offsets. This is safe because sources are replayable and deterministic
and sinks are idempotent. The result is exactly-once output.

## Engine

- `engine.New(...)` with checkpoint location, logger and a limit on concurrent
  pipelines. `pipelineEngine.Add(pipeline, trigger)` with `Triggered()` (process everything
  available, then stop) or `Continuous(interval)`.
- Each pipeline runs in its own goroutine. One failing pipeline does not stop
  the others. A failed epoch is retried with backoff, then the pipeline is
  marked failed.
- Pipelines depend on each other only through stored tables: pipeline B reads
  pipeline A's table as a change feed.
- An event log (epoch planned/started/committed/failed, row counts,
  expectation results) goes to `slog` and to JSON Lines files under the
  checkpoint location.

### One memory limit for the engine

`engine.MemoryLimit(bytes)` is the memory that all pipelines of an engine may
hold together. Two things grow with the data and share it: the keyed state of
the operators, held as long as a pipeline lives, and the rows of an epoch, held
while it runs. Without the option there is no limit, and every source reads as
if the machine were its own.

- **Fixed shares.** `internal/membudget` divides the limit by the number of
  pipelines and by how many may run at once. Each pipeline gets a share for its
  state and each epoch a share for its rows, at least 8 MiB. The shares do not
  depend on what else runs, because the share of an epoch decides in how many
  pieces a file is read, and so which data files it makes (ADR-0012).
- **Waiting.** An epoch asks for all it needs before it plans: its rows, and the
  room for its state to grow to its share. If that does not fit, it waits, first
  come, first served. It gives everything back at its end, and before it waits
  to try again after a failure. When no epoch runs, the next one always may, so
  the limit can slow pipelines down but never stop them.
- **State.** The engine measures the state after every piece of a file and after
  every commit. Joins can keep theirs on disk within the share
  (`engine.StateOnDisk`). State in Go maps has no bound. When a pipeline is over
  its share the log says so, and fewer epochs run at a time.

`Engine.MemoryUsage` reports what is held, the peak, and how long epochs waited.

The limit is a target for what the engine holds. **These can exceed it:**

- **The garbage collector.** The heap grows to about twice what is in use before
  it is collected. Set `GOMEMLIMIT` too, to the limit plus a quarter and some
  20 MiB. That also is a target and not a cap: only the operating system can
  enforce one.
- **State in maps**: aggregates, distinct, semi and lookup joins, AUTO CDC,
  uniqueness gates, and joins without `StateOnDisk`. With `StateOnDisk` the
  joins may fill the whole share, and what the other operators hold comes on
  top.
- **One large key** of a join on disk. All rows of a key are in memory while it
  is joined.
- **A source that cannot read in pieces**: a table feed, or any source of your
  own without `ChunkedSource`. It holds the whole range it reads. `files` reads
  in pieces, but one record has to fit in memory.
- **Operators that answer at the end of an epoch**, typed tables, and sinks that
  cannot stage. They hold the whole change of the epoch.
- **An epoch larger than the limit.** A pipeline asks for 8 MiB for every source.
  If that does not fit, it runs alone.
- **A pipeline that starts again** after a failure. It builds its state from the
  checkpoint beside the saved bytes it reads.
- **What is not counted**: table maintenance, taps, events, the HTTP service,
  and the program itself.

Two things depend on the limit, and so on the number of pipelines. They are the
same two that depend on `files.MemoryBound`. In `permissive` mode with
`skip_mode: segment` or `file`, the piece around a damaged record is skipped, so
another limit can keep other good rows. With the schema policy `growOnce`, the
first epoch may read fewer files. Keep the limit and the pipelines as they were
when you replay such input.

On 2026-12-17, `bench/cmd/memorylimit` ran four pipelines, each with a
24 MiB JSON file, on macOS ARM with `GOMAXPROCS=2 GOMEMLIMIT=768MiB`.
Five alternating trials per setting used `-join=false` and fresh outputs.
All ten runs matched on row counts and checksums for all eight tables.
The table gives medians and ranges. RSS is the process peak from
`/usr/bin/time -l`. Other work was running on the machine.

| Engine target | Counted peak | Peak RSS | Elapsed |
| --- | --- | --- | --- |
| Off | Untracked | 341 MiB (289–423) | 0.77 s (0.75–0.86) |
| 48 MiB | 44.1 MiB | 111 MiB (105–117) | 1.51 s (1.34–1.63) |

The engine reserves eight times the input piece size to allow for
decoded rows, another source and operator output. Smaller pieces and
waiting for memory cost time. Each limited run
recorded eight waits. The test covers row ingestion and aggregation.
Join state can exceed its share and disk-backed joins add I/O.

### Metrics, and why they live in the event log

`stream` will split into a control plane (workspace and dashboard) and
separate compute nodes. A metric that exists only as a Go value in the
process that computed it does not survive that split, and a counter in a
Prometheus registry does not survive a restart either. So the engine writes
every number it measures into its event log, the JSON Lines files under
`<checkpoints>/<pipeline>/events/`, and `engine.ReadEvents` reads them back
from storage, in any process, until the events expire. `observe` and the
HTTP API are then one reader of that log among several, not the only place
the numbers exist.

The engine merges the small files into `.segment` files as it goes, with
nothing left out. A run of 10,000 epochs so has about a hundred objects
there, not 10,000. It deletes an update once all of its events are older than
`history.retention` in `stream.yaml` (30 days by default, `0` keeps them for
ever), for `stream run` and `stream serve` alike. These stay longer:

- the newest update that ended, and an update that has not ended. Both keep
  every event, so totals worked out from the log do not change. An update that
  never ends, such as a continuous run, therefore keeps its whole log: few
  objects, but their size grows for as long as it runs;
- the usage and the pauses that a budget is worked out from.

A numbered index, `index-<number>.json` beside the segments, names the segments
that count. An index is created only if its number is free, so of two engines
that change the log at once only one succeeds, however late a write lands.

An engine that has lost its hold on the checkpoints merges and deletes nothing.
It still writes its last events, and a reader that starts after that finds them
in their place, before those of the engine that took over. A reader that is
past that place already, such as the budget of an engine that is running, sees
them only when it reads the log again.

Upgrade all readers and writers together. Older engines cannot read the
indexed segments. A storage backend must support atomic creation when
the index name is absent. If storage repeats an event file write after
expiry has summarized its usage, the budget can count that usage twice.

`history.max_updates` is a different limit: it is how many updates the
dashboard lists, and deletes nothing from the event log. The offset log, the
commit log and the operator state are separate files with their own rule
(`engine.KeepCheckpoints`). Recovery needs those and never the event log.

Each committed epoch records:

- **Phases.** `plan`, `offset_log`, `read`, `compute`, `write`,
  `checkpoint`, timed with a performance counter rather than `time.Since`, because on Windows the Go
  monotonic clock moves only at each timer interrupt and a short stage would
  read 0 (`internal/dataflow.Timer`). A failed or retried epoch reports the
  phases it reached, so a pipeline that dies in `write` is told apart from
  one that dies in `read`.
- **Sources.** Per source, the offset range, the changes read, the bytes
  they took and how long the read was. The source counts the bytes while it
  reads, where it can, and the engine asks for them afterwards through an
  optional `ReadBytes(from, to)` method (`internal/readsize`). Counting
  them from the outside instead would mean decoding both offsets a second
  time: about 330 µs for an offset of a thousand files against 0.8 µs for
  the ask, on one run of `bench/cmd/metricscost`. A source that does not
  count them reports 0.
  A file source reports retries and skipped records, segments and files
  separately. Read-ahead counts belong to the epoch that uses the result.
  `stream_source_retries_total` includes failed attempts.
  `stream_source_skipped_total` counts skips in committed epochs only.
  Both have `pipeline` and `source` labels. The skip counter also has a
  `unit` label of `record`, `segment` or `file`.
- **Operators.** Per node, rows in and out, time, the size of its state on
  disk, and the state in entries: how many it holds, how many the epoch
  added or changed, and how many it dropped, and how long writing its
  state took.
- **Rates.** The input rows, and Spark's two rates for them: over the time
  since the last committed epoch started planning (how fast the input
  arrived) and over the epoch's own time (how fast it was processed). Both
  denominators are in the event, so a reader can check each rate.
- **Tables.** Per table, the changes written, added and removed, the live
  rows after the commit, the data files added and removed, and the bytes
  split into data and log. Per expectation, the rows that passed, failed
  and were dropped.
- **The process.** Heap, mapped memory, bytes and objects allocated, GC
  cycles and pause, CPU seconds and goroutines, read from `runtime/metrics`
  at each end of the epoch. These are process-wide: when pipelines run at
  once their windows overlap, so they say what the machine was doing, not
  what one epoch alone did. That is still the evidence that a slow epoch
  was slow because the process was busy.
- **Failures.** Every failure event carries an `ErrorKind` (`source`,
  `compute`, `table`, `sink`, `state`, `checkpoint`, `expectation`,
  `gate`, `schema`, `contract`, `upstream`, `waiting`, `canceled`,
  `timeout`, `budget_exceeded`, `other`) decided where the
  failure happened, so failures can be counted by cause without matching on
  the text of an error message.

The format only grows: fields are added and never renamed or removed, so an
event log written by an older build still loads and its missing fields read
as zero. `plans/development/2026-12-10-metrics-parity.md` maps all of this
against what a Spark cluster reports, including what does not apply here
and why.

## Service and triggers

`schedule.Service` is the long-lived side (`stream serve`). Each pipeline has
a trigger that says when the service looks at its sources, and an update runs
when a source has input past the committed offsets.

| Trigger | When it runs |
|---|---|
| `Every(d)` | Looks every `d` (10s by default in `stream.yaml`) |
| `OnArrival(check, settle)` | Looks every `check` (250ms), runs once the new input has held still for `settle` (1s) |
| `Continuous()` | Runs back to back, waiting `ContinuousIdle` after a check that found nothing |
| `CronTrigger(c)` | Looks at the times of a cron expression |
| `Manual()` | Only on request, or when an upstream pipeline commits |
| `Once()` | One update at start, then stops (this is `stream run --once`) |

**Looking is cheap.** A check asks each source for its latest offset and its
backlog. For a file source that used to mean listing the folder, which costs
a stat per file: about 455 ms for a folder of 10,000 files, twice per check.
A bucket can now answer a cheap change check instead
(`storage.Revisioner`): for a local folder the token is the modification
time of each directory, which a file system updates when an entry is added
or removed, so one stat stands in for the whole listing. Once a listing has
found no file outside the offset, the source keeps the token and reports
"nothing new" without listing while it holds. The same check with 10,000
files costs about 68 µs, which is what makes looking four times a second
reasonable.

The token is withheld while a directory's stamp is newer than two seconds,
because a file system's clock may not separate that change from the next
one, and a source lists anyway every 30 seconds, so a file system whose
directory times lag can make a file late but not invisible. A backend with
no cheap check, S3 among them, lists as before.

**The settle window.** `OnArrival` does not start an epoch the moment it sees
new input: it waits for the sources' latest offsets to stop changing for
`settle`. A file's size is part of the offset entry that names it, so a file
that is still being written keeps the offsets moving and the epoch waits.
Without that, a check a few times a second reads the first part of such a
file, records it as done, and the rest is never read. The window also
gathers a burst of arrivals into few epochs. Input that never stops changing
is not starved: after ten windows the pipeline runs with what is there.

A writer that renames each finished file into place, which is what the file
source asks for (`source/files`), needs no window at all: a renamed file is
whole the moment it is visible. The window is for writers that cannot, and
it has to be longer than the gaps such a writer leaves.

## State store

Operator state lives in memory (ADR-0009, which supersedes ADR-0006). After
each epoch only the nodes whose state changed are written, most of them as a
delta (the rows a join integrated, the groups an aggregate touched). After
32 deltas, or when the deltas add up to the full size, a node is written in
full again. A manifest, `state/<epoch>.json`, lists each node's full file and
deltas; node files are `state/nodes/<epoch>-<node>.bin`. So a checkpoint
costs about the size of the change, not of the state. Joins, `DISTINCT`
and AUTO CDC over dynamic rows use our own length-prefixed binary format
(version 3; it reads versions 1 to 3). Aggregates and typed state use
`encoding/gob`. Compatible checkpoints are still read. Restore runs per node in
parallel. An unknown node encoding returns an error asking for a full
refresh. AUTO CDC uses an append-only key table because even a deleted
key retains its sequence. Operator state stays in RAM unless
`engine.StateOnDisk` places join state in sorted files (`internal/spine`).

A streaming table that declares a watermark (ADR-0029) gets a watermark
node before its table node. It drops late rows, moves the watermark only at
the end of an epoch (so the pieces of a large file are judged alike), and
saves the watermark as its state. The planner carries the watermark as a
floor on columns (`plan/watermark.go`): every change that can still reach
the column is at or above it. An aggregate, `DISTINCT` or join whose key or
`ON` condition reads a floored column gets a test (`ExpireWith`) and, at
the end of each epoch, drops the entries the floor has passed, with no
output (`internal/dataflow/expiry.go`). The drop is written in the node's
next delta like any other change of its state. An outer, semi or anti join
works out whether a row is matched from the rows the other side holds, so
it keeps a row that a kept row of the other side matches until that row
goes too. A join whose state is on disk looks for rows to drop every 16
epochs, as a look reads every run of its spines.

A table may give the state no watermark bounds a time to live, the table
property `pipelines.state.ttl` (`plan/ttl.go`, `internal/dataflow/ttl.go`):
a `DISTINCT` without a watermarked column and the tombstones of an AUTO CDC
table (SCD type 1). Its clock is event time, the least watermark of the
table and the tables it reads. Each entry keeps the clock of the last epoch
that touched it, saved in the state (binary state version 3). AUTO CDC marks
an expired tombstone's place as gone and compacts a shard once a quarter of
its places are gone, since its key table never takes a key out.

With `pipelines.watermark.late = 'quarantine'` the watermark node passes
late rows on, still counted, and the table node holds them back under the
rule `watermark` before its expectations run, judged against the
watermark the epoch began with (`Watermark.Late`).

An AUTO CDC table of SCD type 1 with merge rules may declare a watermark
on its `SEQUENCE BY` column (ADR-0051). Late events are dropped or held
back as above. The merge stage folds each key's events below the
watermark into one row, keeps the events above it, and takes out a key
deleted below it (`internal/dataflow/cdcbound.go`). Its state (binary
version 5) holds that row per key, and refuses an earlier version.
ADR-0056 extends the watermark to every AUTO CDC table. ADR-0061 gives it
to the typed API (`typed.SequenceWatermark`), whose gob state (layout 7,
`cdcGobVersion`) says whether a watermark bounded it, and lets a plain
SCD type 1 table have the watermark and a time to live: a tombstone goes
at the first of the two. A node whose step changed its state with no
rows in or out (a time to live that passed) is marked changed, so the
engine saves it (`Graph.movedState`).

SUM, AVG, VAR and STDDEV put a format mark before their saved groups: one
for exact sums, another when they keep a decimal sum (`plan/agg.go`). An
aggregate with no sum has no mark.

A compiled plan builds the keys of a batch in blocks of memory they share
(`row.Arena`), so looking a key up costs no allocation. State that keeps a
key takes a copy of it (`internal/dataflow/sharedkeys.go`). An operator that
puts keys into state that outlives the batch must do the same, or a few
bytes hold on to 16 KiB. The saved state does not depend on this.

The state manifest has its own version, separate from the node encoding.
The engine reads manifests 2 and 3 and writes 3. A table that keeps rows
from a previous definition can carry an `OlderRows` marker in its commit
record. The marker survives policy removal and restart. Older readers
cannot safely discard it, so a downgrade requires a full refresh.
A version 2 checkpoint cannot identify past changes that need this marker.

## Table format

Our own format, built on Z-sets (ADR-0004):

```
<table>/_log/00000000000000000001.json   one commit per version, written with PutIfAbsent
<table>/_log/_last                       hint: the latest version
<table>/data/<version>-<random>.srb      a delta file: blocks of rows and their weights
<table>/_staging/<writer>.<random>       an epoch is staging files that no commit names yet
<table>/_tags/<name>.json                a tag: a name for one version
```

Every data file is in one columnar block format, `table/internal/rowblock`: a
header, then blocks of changes, each a row and its weight. A typed table
stores each row as one value, the JSON of the user's row type. Tables with
JSON Lines data files, from before table protocol 4, are refused.

A dynamic table stores rows by position, and each commit records the schema
version its rows use; a commit that changes the schema records the schema
itself, so `SchemaHistory` lists the versions. Each commit also records the
number of live rows after it, which the dashboard shows.

- A commit records its version, time, writer (pipeline, table, epoch), added
  and removed data files, and whether it changes data (compaction does not).
- **Snapshot** = consolidate all live files. **Change feed** = the deltas of the
  commits after a version, skipping compactions.
- **Concurrency** is optimistic: a writer claims a version with `PutIfAbsent`
  and retries on conflict.
- **Idempotency**: a commit for an epoch this writer already committed is a
  no-op.
- **Staging**: a writer can write an epoch's data in several files and name
  them in one commit (`Writer.Stage`). If any of them took a row out, they
  are merged first, so a commit holds each row once. While it lasts, a marker
  in `_staging/` tells Vacuum to leave those files alone.

## Catalog

The tables of a lake are named in three levels, as in Unity Catalog:

```
catalog . schema . table        main.ingest.orders
```

The catalog is one lake (the `storage` of a project, `main` by default).
The schema is the pipeline that owns the table. Nothing moves on disk: a
SQL project already stores its tables flat under the lake and already
requires a table name to be unique across its pipelines, so the three-level
name is a view over what is there.

Two sources, joined on the table's location:

- **Derived, on every read.** Which tables exist (a folder of the lake that
  holds a `_log/`), their columns, schema history, versions, row counts and
  size. All of it is read through package `table`, so the catalog does not
  depend on the on-disk format of a table and cannot hold a stale copy of
  it. A lake written before the catalog existed lists in full, in the
  schema `default`.
- **Registered, by the service.** The owner pipeline, the table type, the
  format, the lineage and the comment. These are not in the table log at
  all: only the pipeline definition knows them. The service writes one file
  per table under `<storage>/_catalog/`, as indented JSON, and rewrites it
  only when a fact changed. It is not a commit-time write: the catalog
  stays out of the epoch's sync group (ADR-0011), and a table that has not
  committed yet still appears.

```
<storage>/_catalog/_catalog.json          the catalog: name and comment
<storage>/_catalog/<schema>/_schema.json  a schema: comment, owner pipeline
<storage>/_catalog/<schema>/<table>.json  a table descriptor
```

`comment` belongs to the user: registration never overwrites one. The files
are the whole catalog, so a workspace process that can read the lake can
read the catalog without the engine, the SQL or a running service.

The API is `GET /api/catalog...` (server/API.md), and the dashboard's
Catalog Explorer is its tree, with a page per table. SQL resolves a
qualified name through the same namespace: `main.ingest.orders` and
`ingest.orders` name the same table as `orders`.

## Storage

`storage.Bucket` is the one interface for object storage: list (sorted),
open, stat, put (atomic replace), put-if-absent, delete. Backends: local disk
(temp file + rename; `os.Link` or `O_EXCL` for put-if-absent), in-memory,
our own S3 client (SigV4; `If-None-Match: *` for put-if-absent), and a
read-only Azure Data Lake Storage Gen2 client. URLs pick the backend: a path
or `file://`, `mem://`, `s3://`, `abfss://`.

A local write is durable when it returns. On macOS that costs two
`F_FULLFSYNC` calls (file and directory), about 4 ms each, so the engine puts
the writes of an epoch in one `storage.SyncGroup`: each write gets a plain
`fsync`; the offset log, table log entries, commit record and event log are
*ordered* writes, which issue one shared `F_BARRIERFSYNC` before their rename;
data files and state files are *deferred*, as only a later ordered write
names them; one `F_FULLFSYNC` after the commit record makes the epoch
durable. On other systems `fsync` is the durability point and every write is
synced as before.

Some folders accept these calls and keep less than they promise. On a
network drive only the server knows whether a finished write is safe, and
some file systems refuse `F_FULLFSYNC` (macOS) or the sync of a folder
(Windows), so a weaker sync takes its place. `storage.DurabilityOf` reports
the kind of drive (local, network, memory or unknown) and whether the sync
was accepted. It is a report: it makes no write and no sync of its own, so
on macOS the answer about the sync comes with the first commit. A
file system that can be either kind, such as FUSE or a container's overlay,
is reported as unknown. A disk that only looks local, such as iSCSI or a
cloud volume, is reported as local, because the system does not tell them
apart. On a network drive a file source also does not trust folder times,
so each check for new files lists the whole folder.

On Windows the local backend needs three things the other systems give for
free. A plain rename onto a name that another process has open fails, so
`Put` renames with POSIX semantics (`FileRenameInfoEx`), and readers open
files with share-delete, so a reader never blocks a writer. Directories are
flushed like files: NTFS does not promise that a rename is durable on its
own. Keys that Windows cannot store as file names (`CON`, `a:b`, a trailing
dot, and so on) are refused with an error that names the problem
(`storage.ValidateLocalKey`).

The server's update history is not part of exactly-once. Each record is an
ordered write of a sync group that is never flushed: it is whole before its
name appears, and it becomes durable with the next `F_FULLFSYNC` of the
drive (the next epoch's commit). A power loss can lose the records written
since then.

## Key decisions

| ADR | Decision |
|---|---|
| ADR-0001 | One Z-set change model (DBSP) runs streaming tables, MVs and CDC |
| ADR-0002 | Zero external dependencies: standard library only (superseded by ADR-0014) |
| ADR-0003 | Micro-batch epochs with an offset log and a commit log for exactly-once |
| ADR-0004 | Our own table format: commit log of Z-set delta files (data files are now in the rowblock format, table protocol 4) |
| ADR-0005 | Generic methods where allowed; package functions for type-wrapping operators; typed API over an erased graph |
| ADR-0006 | State store v1: in-memory state with full snapshots per checkpoint (superseded by ADR-0009) |
| ADR-0007 | Dynamic rows are primary; Go and SQL bind into one logical plan; the struct API is optional |
| ADR-0008 | A changed definition or schema is recomputed, and only the difference is committed |
| ADR-0009 | Operator state saved per node as a full snapshot plus deltas, with a manifest per epoch |
| ADR-0010 | One long-lived process (`stream serve`) with a scheduler, dashboard, API and metrics |
| ADR-0011 | One full device flush per epoch, with ordering barriers for the writes before it |
| ADR-0012 | Parallel parts inside operators with output independent of core count; UDFs must be pure |
| ADR-0013 | Keep a package public only when users need it |
| ADR-0014 | A third-party module only with an explicit reason and a small tree (superseded by ADR-0015) |
| ADR-0015 | Each third-party module signed off with its full dependency list; never in the core; no C code |
| ADR-0023 | No compatibility promise before 1.0. Refuse unreadable formats with recovery guidance |
| ADR-0046 | Proposed: the 1.0 compatibility promise that replaces ADR-0023 when the owner accepts it |

Later ADRs (0017 to 0041) are listed in [DECISIONS.md](../plans/architecture/DECISIONS.md).

Full records: [plans/architecture/2026/2026-12.md](../plans/architecture/2026/2026-12.md).

## Later phases

Done ahead of plan: the SQL front end (was phase 6), schema evolution for
the table format (phase 2), and incremental state snapshots (phase 3).

Done since: watermarks that drop old state, state TTL, join state on disk,
file-source offset compaction, table vacuum and retention, reading older
versions (`AT (...)`, `table_changes` and tags), and the Kafka and Delta
sources.

Still to come: event-time windows and our own Parquet writer (phase 2);
state on disk for operators other than joins (phase 3); Postgres and MySQL
CDC connectors (phase 4); key-partitioned and distributed execution, which
are prototypes only (phase 5); Iceberg and Delta export (phase 6).

## Partitioned execution prototype

`internal/partitionexec` runs the compiled operators on one machine.
Stable key groups belong to slots. Reassigning the slots changes which
goroutines execute them without requiring a new checkpoint layout.
The prototype compares signed changes with one graph and tests restoring
state across partition counts. Gates, contracts, quarantine and sinks still
need whole-table coordination. The normal engine does not select this path.

## Local cluster simulation

[`internal/swarm`](../internal/swarm) assigns slots to workers and rejects
late results after a change of ownership. Its deterministic tests inject
lost messages, worker stalls and coordinator replacement. The production
engine still runs in one process. The [swarm plan](../plans/development/2026-12-17-swarm.md)
lists the proposed lease rules and the recovery steps required before
network execution.

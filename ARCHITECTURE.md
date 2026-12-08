# ARCHITECTURE.md

Current-state architecture. Decisions and their trade-offs live in
**[plans/architecture/](plans/architecture/)** (start at
[DECISIONS.md](plans/architecture/DECISIONS.md)).

> **State:** this describes the target architecture of the first milestone
> ([plan](plans/development/2026-12-07-stream-engine-foundation.md)). The
> packages are being written now. Update this file when the code and this
> description differ.

## Overview

A user describes a pipeline with a typed Go API: sources, streaming tables,
materialized views, AUTO CDC tables, and the operators between them. The
pipeline compiles to a graph of nodes. An engine runs many pipelines at the
same time. Each pipeline runs as a loop of **epochs** (micro-batches): read the
new input, push the changes through the graph, store each table's changes, then
save a checkpoint.

```mermaid
flowchart LR
    subgraph user["User API (typed)"]
        P["Pipeline + Stream[T]"]
    end
    subgraph runtime["Runtime (erased)"]
        G["dataflow graph of Nodes"]
    end
    SRC["Sources: files, table change feed, memory"] --> G
    P -- "Build()" --> G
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
| `.` (package `stream`) | **Primary user API**: the struct-free DataFrame API (`NewPipeline`, `ReadFiles`, `Select`, `Where`, `Join`, `GroupBy().Agg()`, `Func`), `p.SQL` and `LoadSQLDir` |
| `row/` | Dynamic values, comparable positional rows, schemas and schema evolution |
| `plan/` | Logical plan shared by both front ends: binding, schema propagation, optimizer, compiler to the dataflow, fingerprints, `Explain` |
| `sql/` (`token`, `lexer`, `ast`, `parser`, `funcs`, `bind`) | SQL front end: Databricks pipeline syntax parsed and bound into `plan` |
| `zset/` | `Change`, `Batch`, consolidation and integration helpers |
| `typed/` | Optional typed API over Go structs: `Pipeline`, `Stream[T]`, operators, and the typed `Source[T]` / `Sink[T]` contracts |
| `typed/typedtest/` | Test harness for typed pipelines, plus the reference (from-scratch) evaluator |
| `internal/dataflow/` | Erased graph: `Node` interface, typed operator nodes, topological order, plan validation |
| `storage/` | `Bucket` interface, URL opener, local disk and in-memory backends |
| `storage/s3/` | Our own S3 client: SigV4 signing, List/Get/Put, conditional Put, Delete |
| `format/` | Typed row codecs: JSON Lines, CSV |
| `source/files/` | File source like Auto Loader: list a prefix, read each new file once |
| `table/` | Our table format: commit log of Z-set delta files, snapshots, change feed, compaction |
| `engine/` | Runs many pipelines: epochs, DAG scheduling, offset log, commit log, checkpoints, triggers, event log, retries |
| `observe/` | The run model the dashboard shows (pipelines, updates, flows, epochs, spans), recorded from engine events, with persisted update history and metric samples |
| `observe/metrics/` | Our own metrics library: counters, gauges, histograms, and the Prometheus text format |
| `schedule/` | The long-lived service: triggers (every, continuous, cron, manual, once), cheap source checks, upstream wake-ups, control (pause, resume, run now, full refresh, cancel) |
| `server/` | `stream serve` as a library: HTTP API, SSE, `/metrics`, health checks, auth; `server.New` (Go pipelines) and `server.FromConfig` (`stream.yaml`) |
| `server/ui/` | The embedded dashboard: plain HTML, CSS and JavaScript with no build step |
| `config/` | Reads `stream.yaml` with our own strict YAML-subset parser: defaults, validation with line numbers, `${VAR}` expansion |
| `internal/sqlproject/` | Builds the pipelines of a SQL project (folders of `.sql` files and their defaults), shared by the CLI and `server.FromConfig` |
| `internal/cli/` | The `stream` commands: `run`, `validate`, `show`, `serve` |
| `cmd/stream/` | The `stream` binary: a thin `main` over `internal/cli` |
| `examples/` | Runnable programs (local and S3) |

Dependencies point inward: `zset` depends on nothing; `stream` and
`internal/dataflow` depend on `zset`; `storage` and `format` stand alone;
`table` and `source/files` build on `stream`, `storage` and `format`; `engine`
uses all of them. The service is layered on top: `config` stands alone;
`observe` records `engine` events; `schedule` drives `engine` and reports to
`observe`; `server` puts `schedule`, `observe` and `internal/sqlproject`
behind HTTP; `internal/cli` uses `server`; `cmd/stream` is `internal/cli`.
The engine does not import any of them. No package imports a third-party
module (ADR-0002).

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
    E->>C: 4. write state/<epoch>.gob (operator state)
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
4. **Checkpoint.** Write the operator state snapshot, then the commit-log entry
   `commits/<epoch>.json`. The commit-log entry is the single point that marks
   the epoch done.

**Recovery.** Load the latest committed epoch `E` and its state. If
`offsets/E+1` exists without `commits/E+1`, re-run epoch `E+1` with exactly
those offsets. This is safe because sources are replayable and deterministic
and sinks are idempotent. The result is exactly-once output.

## Engine

- `engine.New(...)` with checkpoint location, logger and a limit on concurrent
  pipelines. `e.Add(pipeline, trigger)` with `Triggered()` (process everything
  available, then stop) or `Continuous(interval)`.
- Each pipeline runs in its own goroutine. One failing pipeline does not stop
  the others. A failed epoch is retried with backoff, then the pipeline is
  marked failed.
- Pipelines depend on each other only through stored tables: pipeline B reads
  pipeline A's table as a change feed.
- An event log (epoch planned/started/committed/failed, row counts,
  expectation results) goes to `slog` and to JSON Lines files under the
  checkpoint location.

## State store

Version 1 keeps operator state in memory and writes a full snapshot at each
checkpoint (ADR-0006). It is correct and simple but limited by RAM. Incremental
snapshots and a disk-backed store are phase 3.

## Table format

Our own format, built on Z-sets (ADR-0004):

```
<table>/_log/00000000000000000001.json   one commit per version, written with PutIfAbsent
<table>/data/<version>-<random>.jsonl    rows as {"w": <weight>, "r": <row>}
```

- A commit records its version, time, writer (pipeline, table, epoch), added
  and removed data files, and whether it changes data (compaction does not).
- **Snapshot** = consolidate all live files. **Change feed** = the deltas of the
  commits after a version, skipping compactions.
- **Concurrency** is optimistic: a writer claims a version with `PutIfAbsent`
  and retries on conflict.
- **Idempotency**: a commit for an epoch this writer already committed is a
  no-op.

## Storage

`storage.Bucket` is the one interface for object storage: list (sorted),
open, stat, put (atomic replace), put-if-absent, delete. Backends: local disk
(temp file + rename; `os.Link` or `O_EXCL` for put-if-absent), in-memory, and
our own S3 client (SigV4; `If-None-Match: *` for put-if-absent). URLs pick the
backend: a path or `file://`, `mem://`, `s3://`.

A local write is durable when it returns. On macOS that costs two
`F_FULLFSYNC` calls (file and directory), about 4 ms each, so the engine puts
the writes of an epoch in one `storage.SyncGroup`: each write gets a plain
`fsync`; the offset log, table log entries, commit record and event log are
*ordered* writes, which issue one shared `F_BARRIERFSYNC` before their rename;
data files and state files are *deferred*, as only a later ordered write
names them; one `F_FULLFSYNC` after the commit record makes the epoch
durable. On other systems `fsync` is the durability point and every write is
synced as before.

The server's update history is not part of exactly-once. Each record is an
ordered write of a sync group that is never flushed: it is whole before its
name appears, and it becomes durable with the next `F_FULLFSYNC` of the
drive (the next epoch's commit). A power loss can lose the records written
since then.

## Key decisions

| ADR | Decision |
|---|---|
| ADR-0001 | One Z-set change model (DBSP) runs streaming tables, MVs and CDC |
| ADR-0002 | Zero external dependencies: standard library only |
| ADR-0003 | Micro-batch epochs with an offset log and a commit log for exactly-once |
| ADR-0004 | Our own table format: commit log of Z-set delta files, JSON Lines data |
| ADR-0005 | Generic methods where allowed; package functions for type-wrapping operators; typed API over an erased graph |
| ADR-0006 | State store v1: in-memory state with full snapshots per checkpoint |

Full records: [plans/architecture/2026/2026-12.md](plans/architecture/2026/2026-12.md).

## Later phases

Event-time windows and Parquet (phase 2); incremental state and a disk-backed
store (phase 3); Kafka, Postgres and MySQL CDC connectors (phase 4);
key-partitioned and distributed execution (phase 5); SQL front end and
Iceberg/Delta export (phase 6).

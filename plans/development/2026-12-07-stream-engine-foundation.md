# Stream engine foundation

- **Date:** 2026-12-07
- **Status:** Done (merged to `main` on 2026-12-08)
- **Branch:** `feat/engine-foundation`
- **Module:** `github.com/uhstray-io/stream` (Go 1.27, **standard library only**)

## 1. Goal

Build a Go framework for declarative data pipelines in the style of Databricks
Lakeflow / Spark Declarative Pipelines:

- **Streaming tables**: read each new input record once, append it to a table.
- **Materialized views**: a saved query whose stored result is kept up to date
  incrementally.
- **AUTO CDC**: apply a feed of insert/update/delete events to a keyed table, as
  SCD type 1 (latest version only) or SCD type 2 (full history).
- **Expectations**: row rules with a warn, drop or fail policy.
- **Joins and aggregates** inside pipelines.
- **An engine** that runs many pipelines at the same time. Inside one pipeline
  the tables form a DAG; independent tables run in parallel.
- **Many sources and many targets**: files (JSON Lines, CSV) on the local disk or
  in S3 (or any S3-compatible store), in-memory sources for tests, and our own
  table format as both a target and a source (change feed).

The first milestone (this plan) is a single-process engine that is correct,
exactly-once and well tested. Distribution, Parquet, Kafka and database CDC
connectors are later phases (section 9).

## 2. Ground rules for everyone working on this repo

1. **No third-party modules.** `go.mod` has no `require` block. We write the S3
   client, formats, state store and table format ourselves (ADR: zero external
   dependencies). Test helpers are also stdlib (`testing`, `net/http/httptest`,
   `testing/synctest`, `math/rand/v2`).
2. **Use Go 1.27 features where they help.** Generic methods for the fluent API,
   `iter.Seq`/`iter.Seq2` for row iteration, `encoding/json` (v2-backed),
   `hash/maphash`.
3. **The generic-method rule.** A method on `Stream[T]` may return `Stream[U]`
   for a *new* type parameter `U`, or `Stream[T]` itself. It must **not** return a
   stream whose element type wraps the receiver's `T` (for example
   `Stream[Pair[T, U]]` or `Stream[Windowed[T]]`): the compiler rejects that as
   an instantiation cycle. Those operators are **package functions**
   (`stream.Join(a, b, ...)`). Methods on `*Pipeline` (not generic itself) are
   free to return any `Stream[X]`.
4. **Generic at the edges, erased inside.** Users see typed `Stream[T]`. The
   runtime is a non-generic graph of nodes (`internal/dataflow`). Each typed
   operator is a generic struct that implements the erased `Node` interface;
   values cross the interface as whole batches (`zset.Batch[T]` boxed in `any`),
   so the type assertion cost is per batch, never per row.
5. **Correctness is tested against a reference.** Every incremental operator has
   a property test: feed random deltas over several epochs, integrate the
   outputs, and compare with a from-scratch evaluation of the same query over
   the integrated input. Run everything with `-race`.
6. **Package ownership.** During parallel work, an agent only edits the
   packages it owns (section 8). It runs `go test` only on its own packages,
   because other packages may be half-written. `go.mod` is owned by the
   orchestrator.
7. **No commits by agents.** The orchestrator commits.

## 3. The data model: everything is a stream of changes (Z-sets)

Every dataset in the system, at every point in the graph, is described per
epoch by a **delta**: a multiset of rows with integer weights.

```go
package zset

// Change is one row with a weight: +1 means "this row was added",
// -1 means "this row was removed". Weights can be larger than 1 (duplicates).
type Change[T any] struct {
    Row    T
    Weight int64
}

// Batch is the set of changes for one epoch.
type Batch[T any] []Change[T]
```

- A streaming table's delta has only positive weights (append-only).
- An update is `-1 old` plus `+1 new`.
- A materialized view's stored contents = the sum of all its deltas.
- Consolidation merges equal rows and drops rows whose weight sums to zero:
  `Consolidate[T comparable](Batch[T]) Batch[T]` and
  `ConsolidateBy[T any, K comparable](Batch[T], func(T) K) Batch[T]`.

Theory: DBSP (Budiu et al., VLDB 2023). Linear operators (filter, map,
flat-map, union) apply directly to deltas. Bilinear operators (join) use
`Δ(A⋈B) = ΔA⋈B + A⋈ΔB + ΔA⋈ΔB` with `A`, `B` the integrated inputs before this
epoch. Aggregates keep per-group state and emit `-old +new` per changed group.

## 4. Package layout

```
github.com/uhstray-io/stream
├── zset/                 Change, Batch, consolidation, integration helpers
├── stream/               user API: Pipeline, Stream[T], operators, options,
│                         Source[T] and Sink[T] contracts, expectations
├── stream/streamtest/    test harness: run a pipeline graph epoch by epoch in
│                         memory, plus the reference (from-scratch) evaluator
├── internal/dataflow/    erased graph: Node interface, typed operator nodes,
│                         topological order, plan validation
├── storage/              Bucket interface, URL opener, local and mem backends
├── storage/s3/           our own S3 client: SigV4 signing, List/Get/Put/
│                         conditional Put/Delete, path-style and endpoints
├── format/               typed row codecs: JSON Lines, CSV
├── source/files/         file source in the style of Auto Loader: list a
│                         prefix, read each new file exactly once
├── table/                our table format: commit log of Z-set delta files,
│                         snapshot reads, change feed, compaction; Sink and
│                         Source implementations
├── engine/               runs many pipelines: epochs, DAG scheduling,
│                         offset log, commit log, checkpoints, triggers,
│                         event log, retries
├── examples/             runnable programs (multi-pipeline, local and S3)
└── plans/                plans and decision records (documents only)
```

## 5. User API (the target shape)

All of this compiles today against a stub (checked with Go 1.27.4).

```go
type Order struct {
    ID         int64 `json:"id"`
    CustomerID int64 `json:"customer_id"`
    Amount     int64 `json:"amount"`
}

func amountIsPositive(o Order) bool { return o.Amount > 0 }
func orderCustomer(o Order) int64   { return o.CustomerID }
func orderAmount(o Order) int64     { return o.Amount }

p := stream.NewPipeline("sales", stream.Storage("s3://lake/sales"))

// 1. Read a source. Nothing is stored yet.
orderFiles := files.Source[Order]("s3://landing/orders/", format.JSONLines[Order]())
rawOrders := p.Read(orderFiles)

// 2. Streaming table with an expectation.
orders := p.StreamingTable("orders", rawOrders,
    stream.Expect("amount_is_positive", amountIsPositive, stream.Drop))

// 3. Materialized view: total spend per customer.
spendPerCustomer := orders.GroupBy(orderCustomer).Sum(orderAmount)
p.MaterializedView("spend_per_customer", spendPerCustomer)

// 4. AUTO CDC, SCD type 1: one current row per customer.
customers := p.AutoCDC("customers", p.Read(customerChanges),
    stream.Key(customerID),
    stream.SequenceBy(customerLSN),
    stream.DeleteWhen(isDelete))

// 5. Join (package function, see rule 3) then aggregate.
ordersWithCustomer := stream.Join(orders, customers, orderCustomer, customerID)
revenuePerRegion := ordersWithCustomer.GroupBy(regionOf).Sum(amountOf)
p.MaterializedView("revenue_per_region", revenuePerRegion)

// 6. Run many pipelines together.
e := engine.New(engine.Checkpoints("s3://lake/_checkpoints"))
e.Add(salesPipeline, engine.Triggered())
e.Add(inventoryPipeline, engine.Continuous(10*time.Second))
err := e.Run(ctx)
```

### 5.1 Pipeline methods (generic methods on `*Pipeline`)

| Method | Returns | Meaning |
|---|---|---|
| `NewPipeline(name, opts...)` | `*Pipeline` | Options: `Storage(url)` default table location, `Parallelism(n)` |
| `p.Read[T](src Source[T])` | `Stream[T]` | Attach a source. Not stored. |
| `p.StreamingTable[T](name, s, opts...)` | `Stream[T]` | Store `s`. Input must be append-only (checked when the plan is built, and again at run time on every delta). |
| `p.MaterializedView[T](name, s, opts...)` | `Stream[T]` | Store `s`, kept up to date incrementally. Any delta allowed. |
| `p.AutoCDC[T](name, s, opts...)` | `Stream[T]` | SCD1: apply change events, one current row per key. |
| `p.AutoCDCHistory[T](name, s, opts...)` | `Stream[stream.Versioned[T]]` | SCD2: every version, with `ValidFrom`, `ValidTo` (sequence values) and `Current`. |

SCD1 and SCD2 are two methods, not a mode flag, because their row types differ.

Table options: `Expect(name, pred, policy)` with `Warn`, `Drop`, `Fail`;
`Location(url)` to override the table location; `ExportTo(sink Sink[T])`
(repeatable) for extra targets.

AUTO CDC options: `Key(func(T) K)` (required), `SequenceBy(func(T) int64)`
(required), `DeleteWhen(func(T) bool)`. Required options are validated when the
plan is built.

AUTO CDC semantics (match Databricks):

- Events are ordered per key by the sequence value, not by arrival.
- SCD1: an event whose sequence is not greater than the stored one for its key
  is ignored. A delete removes the row but keeps a tombstone with its sequence,
  so a late, older update cannot bring the row back.
- SCD2: late events are inserted into the history at the right place; the
  neighbouring versions' `ValidTo` values are fixed with `-old +new` changes. A
  delete closes the current version.

### 5.2 Stream operators

Methods on `Stream[T]` (allowed by rule 3):

| Operator | Returns | State |
|---|---|---|
| `Filter(func(T) bool)` | `Stream[T]` | none |
| `Map[U](func(T) U)` | `Stream[U]` | none |
| `FlatMap[U](func(T) []U)` | `Stream[U]` | none |
| `Union(others ...Stream[T])` | `Stream[T]` | none |
| `DistinctBy[K comparable](func(T) K)` | `Stream[T]` | count per key |
| `GroupBy[K comparable](func(T) K)` | `Grouped[T, K]` | — |
| `SemiJoin[U, K](other Stream[U], lk func(T) K, rk func(U) K)` | `Stream[T]` | both sides indexed |
| `AntiJoin[U, K](...)` | `Stream[T]` | both sides indexed |

Methods on `Grouped[T, K]` (results are `KV[K, V]{Key K; Value V}`):
`Count()`, `Sum(func(T) int64)`, `SumFloat(func(T) float64)`,
`Min[V cmp.Ordered](func(T) V)`, `Max[V cmp.Ordered](func(T) V)`,
`Avg(func(T) float64)`, and `Aggregate[A, R any](Aggregator[T, A, R])` for user
aggregates with `Add`, `Remove` and `Result`. Min and Max keep a multiset of
values per group so that removals are correct.

Package functions (they wrap the element type, rule 3):

| Function | Returns |
|---|---|
| `Join(l, r, lk, rk)` | `Stream[Pair[L, R]]` |
| `LeftJoin(l, r, lk, rk)` | `Stream[Pair[L, Opt[R]]]` |
| `FullJoin(l, r, lk, rk)` | `Stream[Pair[Opt[L], Opt[R]]]` |
| `LookupJoin(l, r, lk, rk)` | `Stream[Pair[L, R]]`: stream-static join. Each new left row is joined with the right side's state at that time; later right-side changes never retract earlier output. The output stays append-only, so it can feed a streaming table. |

A right join is a left join with the arguments swapped. `Opt[T]{Value T; Valid bool}`.

Window functions with event time and watermarks are phase 2.

### 5.3 Contracts between packages

These live in package `stream`. Other packages implement them.

```go
// Offset is an opaque, source-defined position. It is stored in checkpoints.
type Offset []byte

// Source is a replayable source of changes.
type Source[T any] interface {
    // Name is stable across runs; it keys the source's offsets in checkpoints.
    Name() string
    // Latest returns an offset that covers the data available now after
    // `from` (nil = the beginning), within the source's own batch limits.
    // It returns `from` when there is nothing new.
    Latest(ctx context.Context, from Offset) (Offset, error)
    // Read returns exactly the changes in (from, to]. It must be
    // deterministic: the engine replays a range after a crash.
    Read(ctx context.Context, from, to Offset) (zset.Batch[T], error)
}

// Sink receives a table's delta once per epoch.
type Sink[T any] interface {
    Name() string
    // Commit stores the delta for `epoch` atomically. It must be idempotent:
    // committing an epoch that is already committed is a no-op.
    Commit(ctx context.Context, epoch uint64, delta zset.Batch[T]) error
}
```

`storage.Bucket` (package `storage`):

```go
type Bucket interface {
    List(ctx context.Context, prefix string) iter.Seq2[ObjectInfo, error] // sorted by key
    Open(ctx context.Context, key string) (io.ReadCloser, error)          // ErrNotExist
    Stat(ctx context.Context, key string) (ObjectInfo, error)
    Put(ctx context.Context, key string, r io.Reader) error               // atomic replace
    PutIfAbsent(ctx context.Context, key string, r io.Reader) error       // ErrExists
    Delete(ctx context.Context, key string) error
}

// Open resolves a URL: "file:///abs/path", a bare path, "mem://name",
// "s3://bucket/prefix?region=..&endpoint=..&path_style=true".
func Open(ctx context.Context, url string) (Bucket, error)
```

- Local `Put` writes a temp file then renames it.
- Local `PutIfAbsent` uses `os.Link` (or `O_EXCL`) so two writers cannot both
  win.
- S3 `PutIfAbsent` uses the `If-None-Match: *` conditional write.
- S3 credentials come from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
  `AWS_SESSION_TOKEN` and `AWS_REGION`, or explicit options.

Formats (package `format`):

```go
type Codec[T any] interface {
    Name() string                                   // "jsonl", "csv"
    Decode(r io.Reader) iter.Seq2[T, error]
    Encode(w io.Writer, rows iter.Seq[T]) error
}
func JSONLines[T any]() Codec[T]                    // uses `json` struct tags
func CSV[T any](opts ...CSVOption) Codec[T]         // uses `csv` struct tags, header row
```

## 6. Runtime design

### 6.1 The erased graph (`internal/dataflow`)

- `Graph` holds nodes in insertion order. Insertion order is already a
  topological order, because a stream can only use streams that exist already.
- A `Node` has an ID, a kind, its input IDs, and:
  - `Step(ctx, inputs []any) (any, error)`, where each `any` is a
    `zset.Batch[X]` for that input's element type;
  - `Snapshot(w io.Writer) error` and `Restore(r io.Reader) error` for stateful
    nodes (encoded with `encoding/gob`).
- Source nodes and table (sink) nodes are kinds of nodes. A table node applies
  expectations, checks the append-only rule for streaming tables, passes its
  delta downstream, and hands the delta to its sinks.
- `Pipeline.Build() (*dataflow.Graph, error)` validates the plan: unique table
  names, required options, the append-only rule, and at least one table.

### 6.2 Epochs and exactly-once (`engine`)

One pipeline run is a loop of **epochs** (micro-batches), in the same way as
Spark Structured Streaming:

1. **Plan:** for each source, `to = Latest(from)`. If nothing is new, the epoch
   is skipped. Write the offset-log entry
   `offsets/<epoch>.json = {from, to per source}` with `PutIfAbsent`.
2. **Execute:** `Read(from, to)` each source. Step the graph. Nodes whose inputs
   are all done run in parallel, limited by `Parallelism`.
3. **Commit outputs:** every table sink `Commit(epoch, delta)`, in parallel.
   Commits are idempotent by epoch.
4. **Checkpoint:** write the operator state snapshot
   `state/<epoch>.gob`, then the commit log entry `commits/<epoch>.json`. The
   commit-log entry is the single point that marks the epoch done.

Recovery: load the latest committed epoch `E` and its state. If `offsets/E+1`
exists without `commits/E+1`, re-run `E+1` with exactly those offsets.
Determinism and idempotent sinks make the replay safe. Keep the last N
checkpoints (option); delete older ones.

### 6.3 The engine

- `engine.New(opts...)` with `Checkpoints(url)`, `Logger(*slog.Logger)`,
  `MaxConcurrentPipelines(n)`.
- `e.Add(p *stream.Pipeline, trigger)`, where the trigger is `Triggered()`
  (process everything available, then stop) or `Continuous(interval)`.
- `e.Run(ctx)` runs all pipelines at the same time, each in its own goroutine.
  One pipeline failing does not stop the others. A failed epoch is retried
  with backoff, then the pipeline is marked failed.
- Pipelines depend on each other only through stored tables: pipeline B reads
  pipeline A's table with `table.Source[T](url)`, which is a change feed.
- **Event log:** structured events (epoch planned, started, committed, failed;
  rows in and out per node; expectation pass, drop and fail counts) go to
  `slog` and to `<checkpoints>/<pipeline>/events/` as JSON Lines.
  `e.Status()` returns a snapshot for each pipeline.
- **Full refresh:** `engine.FullRefresh()` on `Add` deletes the pipeline's
  checkpoints and table data, then processes from the beginning.

### 6.4 State store

Version 1 is in-memory operator state plus a full snapshot at each checkpoint,
written to the checkpoint bucket. This is correct and simple. It is limited by
RAM. Phase 3 adds incremental snapshots (only changed keys) and spilling large
state to local disk with our own log-structured store.

### 6.5 Table format (`table`)

This is our own format, built on the Z-set model:

```
<table>/_log/00000000000000000001.json   one commit per version, written with PutIfAbsent
<table>/data/<version>-<random>.jsonl    rows as {"w": <weight>, "r": <row>}
```

A commit holds:

- `version`, `timestamp`, the writer (`pipeline`, `table`) and its `epoch`;
- `adds` (data files with their row counts) and `removes` (file paths);
- `dataChange` (false for compaction).

Operations:

- **Snapshot:** consolidate all live files. This is the current table.
- **Change feed:** the deltas of the commits after version `v`, skipping
  commits whose `dataChange` is false. `table.Source[T]` exposes this as a
  `stream.Source[T]`; its offset is the version.
- **Idempotency:** `Commit(epoch)` is a no-op if this writer already committed
  an epoch equal to or later than `epoch`.
- **Compaction:** write a consolidated snapshot file, then remove the old files
  with `dataChange: false`.
- **Concurrency:** optimistic. A version is claimed with `PutIfAbsent`; on
  conflict, re-read and retry.

### 6.6 File source (`source/files`)

`files.Source[T](url, codec, opts...)` works like Auto Loader:

- It lists the prefix and reads each new file once.
- The offset is a read watermark over (modification time, key), a count and
  a digest of the files at or below it, and the files read above it. Done:
  it no longer grows with the number of files read.
- Options: `MaxFilesPerEpoch(n)`, `Glob(pattern)`.

## 7. Testing strategy

- **Operators:** property tests against the reference evaluator, over random
  deltas that include retractions and multiple epochs.
- **AUTO CDC:** shuffle event order; the result must match applying the events
  sorted by sequence. Include late updates after deletes, and SCD2 history
  repair.
- **Storage:** contract tests run against `mem`, the local backend and a fake S3
  server built with `httptest` that checks SigV4 signatures. Also test the
  signer against AWS's published SigV4 example values.
- **Engine:** an end-to-end test of several pipelines at once. A crash test
  injects failures between steps 3 and 4 and after step 1, restarts, and
  asserts that every output table equals a single clean run (exactly-once).
- **Every test runs with `go test -race ./...`.**
- **Optional:** integration tests against MinIO or LocalStack when
  `STREAM_S3_TEST_ENDPOINT` is set.

## 8. Work breakdown (who builds what)

| Wave | Workstream | Owns | Depends on |
|---|---|---|---|
| 1 | **A. Core** | `zset/`, `stream/` (and `stream/streamtest/`), `internal/dataflow/` | this plan |
| 1 | **B. Storage and formats** | `storage/`, `storage/s3/`, `format/` | this plan |
| 1 | **C. Repo setup** | README, AGENTS, CLAUDE, KICKSTART, ARCHITECTURE, `plans/` trees and ADRs, Makefile, CI, `.gitignore`, `.coderabbit.yaml`, `.githooks/` | this plan |
| 2 | **D. Table format and file source** | `table/`, `source/files/` | A, B |
| 2 | **E. Engine** | `engine/` | A, B |
| 3 | **F. Examples and end-to-end tests** | `examples/`, `e2e/` | D, E |
| 3 | **G. Independent review** | read-only; reports findings | all |

## 9. Later phases

| Phase | Scope |
|---|---|
| 2 | Event-time windows (tumbling, sliding, session) with watermarks; Parquet reader and writer (our own); schema evolution for the table format |
| 3 | Incremental state snapshots and a disk-backed state store; compaction of file-source offsets; table vacuum and time travel |
| 4 | Connectors: Kafka (wire protocol), Postgres logical replication (pgoutput), MySQL binlog, all hand-written |
| 5 | Key-partitioned parallelism inside an operator; then distributed execution across processes |
| 6 | A SQL front end that compiles to the same graph; Iceberg/Delta export |

## 10. Done criteria for this plan

- [x] `go vet ./...` and `go test -race ./...` pass; `gofmt -l .` is empty.
- [x] Every operator in section 5.2 passes its property test.
- [x] AUTO CDC SCD1 and SCD2 pass the out-of-order tests.
- [x] Local, mem and fake-S3 buckets pass the shared contract tests.
- [x] The engine runs at least three pipelines at once, with a table DAG inside
      one pipeline and a dependency between two pipelines through a stored table.
- [x] The crash-recovery test shows exactly-once output.
- [x] `examples/` has a runnable local example and an S3-compatible example.

## 11. What changed during the build

These differ from the sections above. The code and its doc comments are the
source of truth.

- **Row types must be comparable** (`Stream[T comparable]`). Consolidation,
  join indexes and change detection need row equality without per-row
  reflection, so rows cannot contain slices or maps.
- **Options are one non-generic `stream.Option` type.** A wrong row type in
  `Expect`, `ExportTo` or `Key` is reported by `Build`, not by the compiler.
- **AUTO CDC input must be append-only**, and is checked like a streaming
  table's input.
- **AUTO CDC can store a projection:** `AutoCDCAs` and `AutoCDCHistoryAs`, the
  same idea as Databricks' `except_column_list`. Operator state still holds the
  whole event.
- **Sources need an explicit name:** `files.Source(name, url, codec)` and
  `table.Source(name, location)`. A name derived from a URL changed when a
  folder moved, which re-read all data.
- **Every table has an id.** `table.Source` offsets carry it, so reading a
  dropped and recreated table fails with "run a full refresh" and never
  silently skips data.
- **File-source offsets record each file's size and ETag**, so replay fails
  loudly if a file changed. Files must be immutable once visible.
- **Full refresh is complete** (user decision, 2026-12-07). Every output ends
  up as it was right after the initial load. Export sinks must implement
  `stream.ResettableSink`; otherwise the refresh fails before anything is
  deleted. Pipelines downstream in the same engine are refreshed too. A
  `refresh_in_progress.json` marker makes an interrupted refresh finish on
  restart. Epoch numbers are never reused (`epoch_base.json` survives). A
  refresh can only rebuild what the sources still hold.
- **`stream.TableLocation` and `table.NormalizeLocation`** define one canonical
  form for table locations. The engine uses it to infer dependencies between
  pipelines.
- **`engine.Status().Tables`** reports per-table rows and expectation totals.
- **S3 `PutIfAbsent` stores a random token** as object metadata, so exactly
  one writer wins even when two writers send identical bytes.
- **Local storage reports case-insensitive and Unicode-normalizing file
  systems** (`CaseInsensitive()`, `NormalizesUnicode()`), and `List` returns
  only spellings that were written.
- **An independent review** found 7 proven bugs (full refresh, recreated
  tables, a stale writer, local storage races and name folding). All are fixed
  with regression tests.

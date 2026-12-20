# Project state and handoff

- **Date:** 2026-12-08
- **Status:** The status (§2) and open work (§8) are replaced by the
  [MVP milestone](2026-12-20-mvp-milestone.md) (the
  [2026-12-15 handoff](2026-12-15-handoff.md) replaced them first and is
  now superseded too). The other sections still hold.
- **For:** the next agent or person who works on this repo with the owner.

Read this file first, then [AGENTS.md](../../AGENTS.md) (the rules),
[ARCHITECTURE.md](../../docs/ARCHITECTURE.md) (how the code works) and
[DECISIONS.md](../architecture/DECISIONS.md) (why).

## 1. What this repository is

`stream` is a Go framework for declarative streaming data pipelines, in the
style of Databricks Lakeflow (Spark Declarative Pipelines). The user writes
streaming tables, materialized views, AUTO CDC tables (SCD type 1 and 2),
expectations, joins and aggregates. An engine keeps every table up to date
incrementally, runs many pipelines at once, and gives exactly-once output.
Tables are stored on the local disk or in S3 in our own format.

Three things make it unusual:

1. **Standard library only.** No third-party Go module, ever (ADR-0002).
   The S3 client, the SQL parser, the YAML subset, the metrics library, the
   table format and the dashboard are all written here.
2. **No structs needed.** The schema comes from the data and grows on its
   own (ADR-0007). Pipelines are written with a DataFrame-style Go API or as
   SQL files; both build the same plan.
3. **One change model.** Every dataset is a Z-set: rows with +1/-1 weights
   (DBSP, ADR-0001). Streaming tables, materialized views and CDC all run on
   the same incremental operators.

Module path: `github.com/uhstray-io/stream`. Go 1.27. About 81k lines of Go
in 532 tracked files, with 488 test functions.

## 2. Status at a glance

All four plans in `plans/development/` are complete and merged to `main`.

| Plan | What it built | State |
|---|---|---|
| [Foundation](2026-12-07-stream-engine-foundation.md) | Z-sets, typed API, dataflow graph, storage (local, memory, own S3 client), table format, file source, engine with epochs and exactly-once, full refresh | Done; all done criteria ticked |
| [Dynamic rows and SQL](2026-12-07-dynamic-rows-and-sql.md) | `row`, `plan`, `sql/...`, struct-free Go API, schema evolution, recompute by difference, `stream` CLI, medallion examples | Done; all done criteria ticked with test evidence |
| [Server and dashboard](2026-12-07-server-observability-dashboard.md) | `stream serve`: scheduler, run model, HTTP API, SSE, Prometheus metrics, auth, embedded dashboard, `stream.yaml` | Done; two live browser reviews |
| [Performance](2026-12-08-performance.md) | One flush per epoch, parallel decode and operator parts, faster state restore, chunked recompute, parallel data-file encoding | Done; 2.3–11× faster; some targets missed (§6) |

`make check` (gofmt, `go vet`, `go test -race ./...`) passes on `main`.

Since then, branch `fix/windows-support` makes the whole suite pass on
Windows too (it had never run there: 70 tests failed in 10 packages), and
fixes a data race in `Pipeline.Plan` that affected every system. CI runs on
Linux and Windows. Speed figures in §6 were measured on the owner's Mac;
numbers from a Windows machine are not comparable with them.

## 3. Repository map

The package table with each package's role is in
[ARCHITECTURE.md](../../docs/ARCHITECTURE.md#package-map). In short:

| Area | Packages |
|---|---|
| User API | `.` (package `stream`: struct-free API, `p.SQL`, `LoadSQLDir`, `Func`), `typed/` (optional struct API) |
| Data model | `row/` (dynamic rows, schemas, evolution), `zset/` (changes, batches, consolidation) |
| Planning | `plan/` (logical plan, binder, compiler, fingerprints), `sql/` (`token`, `lexer`, `ast`, `parser`, `funcs`, `bind`) |
| Runtime | `internal/dataflow/` (erased operator graph and state formats), `engine/` (epochs, DAG, checkpoints, recompute, full refresh) |
| I/O | `storage/` (+ `storage/s3/`), `format/` (JSON Lines, CSV), `source/files/` (Auto Loader style), `table/` (table format) |
| Service | `schedule/`, `observe/` (+ `observe/metrics/`), `server/` (+ `server/ui/`), `config/`, `internal/sqlproject/`, `internal/cli/`, `cmd/stream/` |
| Proof | `e2e/`, `bench/`, `examples/`, `*_test.go` next to the code, `equivalence_test.go` (Go and SQL agree) |

## 4. Artifacts

Everything this work produced, and where it lives.

| Artifact | Where | Notes |
|---|---|---|
| Source code | this repo, branch `main` | Built on `feat/engine-foundation` and merged |
| GitHub repository | `github.com/JacobHaig/stream` (private) | Created 2026-12-08 under the owner's personal account. The module path still says `uhstray-io`; see §8 |
| `stream` binary | `go install ./cmd/stream` | `validate`, `run`, `show`, `serve` |
| Dashboard | embedded in the binary (`server/ui/`) | `stream serve DIR`, then open `http://127.0.0.1:8081/` |
| Examples | `examples/` (see its README) | `medallion` (Go), `medallion-sql` (same in SQL, can create a serve-able demo folder), `local`, `s3`, `typed`, plus `sales` and `pageviews` data used by e2e |
| End-to-end tests | `e2e/` | medallion days, Go = SQL, restart, serve, mixed Go and SQL, stop mid-update, metrics |
| Benchmark suite | `bench/`, `go run ./bench/cmd/report` | 1M-row medallion: load, +1 row, +10k rows, recompute, CDC; checks results too |
| A/B tool | `bench/ab.py` | Alternating runs of two report binaries; median, range and verdict per step |
| Plans | `plans/development/` | One dated file per body of work, each with a "what changed during the build" section |
| Decision records | `plans/architecture/` | ADR-0001 to ADR-0012; start at `DECISIONS.md` |
| Code graph index | `.codebase-memory/graph.db.zst` | codebase-memory-mcp artifact, committed; `merge: ours` in `.gitattributes` |
| Experience store | Hindsight bank `stream-5080495f` | Deliberation, rejected options, outcomes. Recall with domain words, not identifiers |
| Commit journal | `.claude/memory/wip/` (local, not committed) | Written by `.githooks/post-commit`; consolidated into the bank, then deleted |
| CI and review | `.github/workflows/ci.yml`, `.coderabbit.yaml` | CI: gofmt, vet, race tests |

## 5. How to verify and run

```sh
git config core.hooksPath .githooks     # once per clone
make check                              # gofmt + vet + race tests, about 45 s
go run ./examples/medallion             # the four-day scenario in Go
go run ./examples/medallion-sql -dir ./demo && go run ./cmd/stream serve ./demo --addr 127.0.0.1:8081
go run ./bench/cmd/report -size small   # quick benchmark; omit -size for 1M rows
```

**Port 8080 belongs to the owner** (another program of theirs). Never bind
it. The default port is 8081; check that it is free first.

## 6. Performance: where it stands and how to measure

Measured 2026-12-08 at 1M rows, 5 alternating runs per side, medians:

| Step | Before | Now | Target |
|---|---:|---:|---:|
| +1 row, running engine | about 130 ms | 12 ms | ≤ 10 ms (missed: one 4 ms flush is the floor) |
| +10k rows, running engine | 164 ms | 28 ms | ≤ 25 ms (missed) |
| +10k rows, new engine per update | 356 ms | 75 ms | ≤ 100 ms (met) |
| Initial load, bronze only | 1.22 s | 0.28 s | ≤ 0.3 s (met) |
| Initial load, full medallion | 2.19 s | 0.64 s | ≤ 0.6 s (missed) |
| Recompute by difference | 1.49 s | 0.65 s | ≤ 0.5 s (missed) |
| AUTO CDC only | 1.79 s | 0.70 s | peak heap 507 MiB against 500 |

A served one-row update in the dashboard went from 96–144 ms to 13–21 ms.
Full tables, ranges and the limiter of each step:
[performance plan §5.3](2026-12-08-performance.md).

### Performance pass 1 (2026-12-09, Windows, go1.27.5)

These figures are from Windows on 24 cores, 5 alternating runs a side, with
medians and [ranges]. Two other agents' tests ran at the same time (about 8
cores), so treat a gap under 10% as noise. "Before" is the go1.27.5 baseline
at ebd1574. "Now" is the head side of the last A/B (394ba6d). The fsync floor
on +1 row is kept on purpose.

| Step | Before | Now | Target | Now / target | What limits it now |
|---|---:|---:|---:|---:|---|
| Recompute by difference | 569 ms | 617 [601–649] ms | ≤ 0.5 s | 1.2× | compute (join, aggregates, reading 1.1M stored rows), GC about 22% of CPU, checkpoint about 90 ms |
| +10k rows, running engine | 54 ms | 53 [52–58] ms | ≤ 25 ms | 2.1× | file flushes: 17–19 objects and 35–38 full syncs per epoch |
| Full load (Go API) | 569 ms | 563 [553–675] ms | ≤ 0.6 s | 0.94× | parse and decode, then state checkpoint |
| AUTO CDC peak heap | 698 MiB | 827 [781–890] MiB | ≤ 500 MiB | 1.65× | Go maps of SCD1 state (about 105 B a key) plus the parallel step's per-event arrays |
| AUTO CDC time | 1.2 s | 766 [746–773] ms | — | — | checkpoint of 53 MB of state, then the shard maps |
| +1 row, running engine | 37 ms | 34 [33–36] ms | (floor kept) | — | file flushes |

On the 1g replay, sharding SCD1 cut update time from 51.8 to 37.5 s. Time per
normal batch stays flat as the tables grow. The growth comes from two things:
restoring state after a reopen (16% of update time at the start, 47% at the
end) and occasional full join snapshots of up to 446 MiB. A store that does
not read all state back on reopen would fix the first. Compacting in the
background would smooth the second.

Changes in this pass, each with its own A/B in the commit message:
- 208b984: run ids now always increase. This fixed a flaky test.
- e3464ed: the table's `_last` hint is no longer synced.
- c8f4735: full state snapshots stream to disk, and nodes are saved at the
  same time.
- 394ba6d: SCD1 state is split into shards, and large batches are applied
  in parallel.

### Performance pass 2: memory (2026-12-10, Windows, go1.27.5)

This pass asked what a gigabyte costs in memory, per stage, and whether a
full load and the same rows as incremental batches behave alike. The
measurement is permanent, not a script: `engine.MeasureAllocations()` makes
every stage and every operator report the heap it allocated, and
`go run ./bench/cmd/replay -size 1g -measure` prints the split. The counters
come from `internal/memstat`, which reads `runtime/metrics` without
allocating. Three caveats are in its doc: the counters are process-wide (so
one pipeline at a time), measuring operators forces parallelism 1, and the
runtime moves them a span at a time, so a small piece of work can report 0.

**A full load is not the same as incremental batches.** On the same 1 GiB
and the same golden output, one full load took 10.4 s against 29.5 s, and
allocated 13.0 GiB against 24.1 GiB (1516 against 2808 bytes a row). The
full load's cost is concentrated: compute is 73.8% of its allocations and
the collector takes 20.1% of CPU. The incremental run spends 34.8% of its
allocations outside the epochs, restoring state at each reopen, and its
peak heap is 4.26 GiB against 3.02 GiB. The incremental run also holds only
15.9 MiB of input at once, where the full load holds the whole 1.08 GiB.
The claim that they behave alike is false, and the gap is the per-epoch
state work, not the rows.

**Allocations per row are not flat.** Over the quarters of the 1g
incremental run they go 1944, 2831, 2392, 3899 bytes a row, and peak heap
goes 961 MiB to 3037 MiB. The operators are flat per changed row; the run
is not flat per input row, because restore and checkpoint scale with the
tables.

**Where it goes, and what changed.** The largest engine cost is reopening:
`readNodeFile`, `scd1.reset` and `scd1.read` together allocate 7.4 GiB over
a 1g run, because a restore reads all state back into maps. That is the
spine's problem, not a pooling one. The costs worth fixing in place were
two escapes, both now fixed; see `bench/replay/README.md` for the full
tables, and for why a heap profile of a replay run is mostly harness.

**What changed, and what was tried and dropped.** One change landed
(ebb8bd0): a state snapshot hands each key to a codec's `put`, which takes
a pointer through a function value, so escape analysis could not see that
the callee only reads it and the key and entry of every loop iteration
went to the heap. One reused cell per loop took the SCD1 snapshot from
2.008 allocations a key to 0.009, and halved the objects a 1 GiB run
allocates per input row, 14.7 to 7.5, with the goldens matching 5 runs out
of 5 on both sides. The time did not move: these are small objects and the
collector was keeping up.

Pooling the delta buffer in `saveNode` was tried and reverted. The profile
charges 2.32 GiB of a 1g run to that buffer doubling as it grows, but
reusing the buffers saved 2.6% of the bytes, saved no time, and moved the
peak heap median up 10% because the pool holds the buffers live. Most
deltas are small and the large states stream already. The numbers are in
`bench/replay/README.md`; the lesson is that pooling pays here only when
the allocation is large, short-lived and uniform in size.

**The shape of the input matters more than any of this.** `make shapes`
ingests the same 100k rows arranged seven ways. A hundred files beat one
big file by 1.9x, because the source decodes files in parallel and one
file cannot be split. An epoch has a fixed cost of 1589 us, which is 269
files or 5975 rows. Both slow shapes end at the same place: a `Rows`
source rewrites a JSON offset holding every file it has seen, every epoch,
so one row per epoch spends 92.5% of the source's time there, writes 4.75
GiB of offset to ingest 100k rows, and gets slower with every epoch. Until
an offset is a watermark plus a small set, many small epochs over a
long-lived folder will slow down over the pipeline's life. See
`bench/shapes/README.md`.

**What is worth doing next, with the evidence.** `scd1.stepShard` allocates
3.10 GiB over a 1g run, 13% of what the engine allocates: the `keys`,
`olds`, `n`, `moved`, `at` and `dirty` slices are made fresh for every
shard of every batch. They are scratch — `dirtyKeys.add` copies each key
out, so nothing keeps their backing arrays — so the node can hold one set
per shard and reset them to `[:0]`. That is the next pooling change, and it
needs its own A/B. `row.newEncoder` allocates more than anything else
(6.64 GiB), one object per row built, but that one should not be pooled: a
`row.Row` is an immutable string that operators hand on and state keeps, so
its lifetime is not bounded by the epoch that made it.

**Peak disk, measured both ways.** Keeping the input, which is what the 1g
run did before this pass, peaks at 2.96 GiB in the run folder and leaves
all of it. Deleting each file once the epoch that read it has committed
peaks at 2.03 GiB and holds 15.9 MiB of input at once, of 1.08 GiB
delivered. The run folder is removed at the end either way, including on
an error and on Ctrl-C.

**Input no longer touches disk by default.** `-input mem` (the default)
delivers the batches through a `mem://` bucket, and `-input disk` writes
them to the run folder; either way a file is deleted once the epoch that
read it has committed, so the landing never holds more than 15.9 MiB of
the 1.08 GiB. The two modes allocate the same and run the same (30.9 s
against 29.5 s, one run each): reading files is 0.1% of a 1g run, so where
the input lives does not matter at this shape.

Results do not depend on core count: the small and medium replays match
their golden files at GOMAXPROCS=1 and at 24.

**How to claim a speedup here.** Build the report binary at the base commit
and at your commit, run `python3 -I bench/ab.py BASE HEAD 5`, and report the
medians with their ranges. A difference counts only when the ranges do not
overlap and the medians differ by at least 10%: an A/A run of the same binary
with 2 runs once showed "faster" at 1.0×. Name what limits the step. Check
that every run's result checks passed.

**Keeping results over time.** `go run ./bench/cmd/report -repeat 5 -save
bench/results` stores the run as JSON: the commit, the machine, and every
sample of every step. `go run ./bench/cmd/compare OLD.json NEW.json` compares
two records with the rule above, and `go run ./bench/cmd/compare
bench/results` prints the history of every step. A record says which machine
it ran on; compare warns when two records come from different machines, and
gives no verdict with fewer than 5 runs a side. A stored record tracks the
trend. A speed claim for a change still needs the alternating runs of
`ab.py`. See `bench/results/README.md`.

## 7. Invariants a change must keep

1. **Exactly-once.** Offset log, then execute, then idempotent table commits,
   then state manifest, then commit record (ADR-0003). Crash tests in
   `engine/durability_test.go`, `engine/dynamic_test.go` and
   `e2e/serve_test.go` must pass.
2. **Durability.** Every new write picks a sync mode: ordered (something
   later depends on it, before its rename) or deferred (only a later ordered
   write names it). One full flush per epoch on macOS (ADR-0011).
   `TestEpochSyncs` counts flushes.
3. **Determinism.** Output bytes must not depend on the number of cores.
   Parallel parts take results in input order (ADR-0012);
   `bench/determinism_test.go` checks it.
4. **UDFs are pure** and may be called from several goroutines (`udf.go`).
5. **Old checkpoints still load.** State formats are versioned; a new
   binary must read what an old one wrote (tested on the live demo on
   2026-12-08).
6. **Go and SQL agree.** A feature in one front end needs the same plan in
   the other (`equivalence_test.go`, `e2e/medallion_test.go`).
7. **Incremental = from scratch.** Every operator has a property test against
   a reference evaluator (`plan/ref_test.go`, `typed/typedtest/ref`).
8. **Standard library only.** `go.mod` has no `require` block.

## 8. Open work, in suggested order

1. **Module path.** The code says `github.com/uhstray-io/stream`, but the
   repo now lives at `github.com/JacobHaig/stream`. Local builds work.
   `go get` from GitHub works only once they match. Either move the repo to
   the `uhstray-io` organization (the original plan, and the Hindsight bank
   id is derived from it), or rename the module. Ask the owner which.
2. **Performance targets still missed:** recompute (0.65 s against 0.5 s,
   CPU-bound in execution and consolidation); +10k rows (28 ms against 25:
   join-index adds of about 7.6 ms); medallion load (0.64 s against 0.6:
   decode of epoch 1 plus one large flush); CDC peak heap (507 MiB; GC goal
   is about 2× live). The +1-row floor is the durability flush and should
   stay.
3. **Branch protection and remote CI** on GitHub: not configured yet. CI
   runs once the repo is pushed. On a private repo, Windows runner minutes
   cost twice as much as Linux ones and macOS ten times; macOS is not in
   the CI matrix yet. Ask the owner before adding it.
4. **Plane:** the owner tracks work in Plane, but this repo has no Plane
   project or module binding yet.
5. **Later phases** (foundation plan §9): event-time windows with watermarks,
   our own Parquet, a disk-backed state store, file-source offset
   compaction, vacuum and time travel, Kafka and Postgres/MySQL CDC
   connectors, key-partitioned and distributed execution, Iceberg/Delta
   export.
6. **Dashboard gaps:** not reviewed at narrow window widths, and the token
   entry form was not tried in a real browser.

## 9. Known limits and gotchas

- **State lives in memory.** A pipeline whose join or aggregate state does
  not fit in RAM cannot run (ADR-0009).
- **Files must be immutable once visible.** The file source records each
  file's size and ETag and fails loudly if a file changes. Write elsewhere,
  then move it into the watched folder.
- **A source name is identity.** Renaming a source re-reads all its data.
- **Fingerprints are a compatibility surface.** Changing the SQL canonical
  printer or plan normalization makes every table look edited (ADR-0008).
- **Update history is weaker than tables.** On macOS a power loss can drop
  the last few history records; tables are unaffected (ADR-0011).
- **Load uses about 30% more total CPU** than before the performance work,
  for 3.4× less wall time (ADR-0012).
- **The YAML parser is a strict subset.** Valid YAML it does not support is
  an error with a line number.
- **The code graph misses Go 1.27 generic methods.** Its parser fails on
  parts of `typed/stream.go` and all of `typed/group.go`; read those files
  directly.
- **On Windows, `syscall.ENOTDIR` is "path not found".** Go maps
  `ENOTDIR` to `ERROR_PATH_NOT_FOUND`, so a folder removed by a concurrent
  `Delete` looks like a file standing in the path. `storage` checks which
  it is before giving up; keep that check if you touch `place`.
- **On Windows, Go's clock moves about every 0.5 ms.** Node step times use
  the performance counter there (`internal/dataflow/clock_windows.go`).
- **Paths shown to users use `/`** on every system when they are relative
  to the project; absolute paths stay in the system's own form.
- **`go test ./...` skips folders that start with `.` or `_`**, so agent
  worktrees under `.claude/worktrees/` never run in the main tree's tests.

## 10. How the owner works

These were stated or shown by the owner during the build:

- Autonomy is welcome: "just build it all". Commit each wave as it lands.
  Ask before anything that is hard to undo or that others can see.
- Speed matters ("make it wayyyy faster"), but never at the cost of
  exactly-once or crash safety.
- Port 8080 is theirs. Use 8081 or another free port.
- Docs and comments in plain, simple English.
- Commits follow Conventional Commits. AGENTS.md says no AI attribution in
  commits or PRs; that line is the owner's to keep or change.
- The owner uses the pstack `poteto-mode` skills (benchmark checklist,
  principles named in reports) and two memory stores: the code graph for
  structure and Hindsight for decisions.

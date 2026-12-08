# Make the engine much faster

Date: 2026-12-08
Status: Done (P1 to P4 merged to `main` on 2026-12-08); open items in §5.3
Follows: [2026-12-07-dynamic-rows-and-sql.md](2026-12-07-dynamic-rows-and-sql.md) §4.7, "Still open"

## 1. Goal

The user asked to make the engine "wayyyy faster". The demo dashboard shows
the problem plainly: an update of 7 rows takes 144 ms. This plan cuts
fixed per-update cost and uses all cores, and it does not weaken
exactly-once or crash safety.

## 2. Where the time goes (measured 2026-12-08)

- **A sync costs 4.2 ms.** On this Mac (APFS, internal SSD), Go's
  `File.Sync` issues `F_FULLFSYNC`, which takes about 4.2 ms. A plain
  `fsync(2)` takes about 0.1 ms. `storage.Local` does a full sync for every
  object that it writes. So the floor of one update is about 4 ms times the
  number of files that the update writes (offset log, data files, table
  logs, state deltas, state manifest, commit log). That is about 30 files
  for the medallion: 7 rows take 144 ms, and 10k rows take 158 ms.
- **One core.** The engine, dataflow, source and table packages start one
  goroutine between them. End-to-end runs use 1.0 to 1.3 of the 10 cores.
  Parsing JSON is the largest cost of the initial load, and every file is
  parsed one after another.
- **Starting a new engine.** Restoring the join and CDC indexes, and the
  garbage collection after it, costs about 285 ms of CPU of the 324 ms of
  an update made with `--once`.
- **Peak heap.** AUTO CDC peaks at 974 MiB. Recompute peaks at 905 MiB, and
  it reads the whole history in one batch.

## 3. Targets

These are measured with `go run ./bench/cmd/report` at full size (1M rows),
plus a new small-update step. A target that is missed is reported with the
reason; it is not hidden.

| Path | Now | Target |
|---|---:|---:|
| 1-row update, running engine (new bench step) | about 140 ms | ≤ 10 ms |
| +10k rows, running engine | 158 ms | ≤ 25 ms |
| Initial load, full medallion | 2.17 s (461k rows/s) | ≤ 0.6 s (≥ 1.6M rows/s) |
| Initial load, bronze only | 1.23 s | ≤ 0.3 s |
| +10k rows, a new engine per update | 353 ms | ≤ 100 ms |
| Silver edited: recompute by difference | 1.46 s | ≤ 0.5 s |
| AUTO CDC only, peak heap | 974 MiB | ≤ 500 MiB |

Invariants (every workstream):

- **Results do not change.** All checks in `bench/` still pass, `go test
  -race ./...` passes, and the crash-recovery tests (hook points) pass.
- **Durability stays on by default.** After a commit log entry is
  durable, every file that it names is durable. A crash at any point
  recovers to the last committed epoch, as before.
- **Same output, any core count.** Output does not depend on
  `GOMAXPROCS` or on scheduling: the same input gives byte-identical
  tables.
- **No third-party libraries.**

## 4. Workstreams

They run at the same time, in separate worktrees. The lead merges them one
at a time and runs the full suite after each merge.

| ID | Workstream | Owns |
|---|---|---|
| P1 | **Durability floor**: sync once per ordering point, not once per file (group commit). Plain `fsync` for each file, then one `F_FULLFSYNC` barrier on darwin. Fewer files per epoch. Write independent tables at the same time. No writes for an epoch that changed nothing. | `storage/`, `engine/checkpoint.go`, the write side of `engine/state.go`, `table/writer.go`, `table/log.go` |
| P2 | **Parallel execution**: read and parse files in parallel, in a fixed output order. Run independent DAG nodes of an epoch at the same time. | `source/files/`, `format/`, `internal/dataflow/graph.go` and the epoch execution path, `engine/stages.go` |
| P3 | **Cold start and memory**: restore operator state faster (in parallel, with a cheaper encoding of indexes), make recompute stream in bounded batches, and lower the peak heap of CDC | the encode and decode of operator state in `internal/dataflow`, the restore side of `engine/state.go`, `table/read.go`, `engine/refresh.go` |
| P4 | **Write path and server latency** (started after P1 and P2 merged, from the limits they measured): encode a data file in parallel parts, parse a single large file once and in parallel parts, and stop the server's update history from costing 2 full syncs per update | `table/rows.go`, `table/writer.go`, `source/files/`, `format/`, `observe/recorder.go` |

## 5. Results

### 5.1 After P1 and P2 (merged at `6cc25b7`)

- **Method:** `bench/cmd/report` built at the base (`c3e13f2`) and at the merge.
  - Runs alternate base, new, base, new: 5 runs per side.
  - Each figure is the median wall time, with the range in brackets.
  - A step counts as faster only when the ranges do not overlap and the gap is at least 10%. The 10% rule exists because an A/A run of one binary against itself showed ranges that did not overlap at 1.0×.
  - The script is `scratchpad/ab/ab.py`.
- **Load:** the machine was shared with other agents, with a load average of 3.4 to 7.3.
- **Checks:** every bench check passed in all 20 runs.

| Step (1M rows) | Before | After | Speedup |
|---|---:|---:|---:|
| +1 row, running engine (new step) | about 130 ms | 14 ms [13–20] | about 9× |
| +10k rows, running engine | 164 ms [162–223] | 37 ms [33–46] | 4.4× |
| +10k rows, a new engine per update | 388 ms [376–442] | 256 ms [208–266] | 1.5× |
| +10k rows with a new field | 434 ms [409–819] | 335 ms [292–401] | 1.3× |
| Initial load, bronze only | 1.44 s [1.38–1.48] | 0.68 s [0.61–0.79] | 2.1× |
| Initial load, full medallion (Go API) | 2.50 s [2.17–2.78] | 1.24 s [1.18–1.46] | 2.0× |
| Initial load, full medallion (SQL) | 2.94 s [2.60–3.04] | 1.23 s [1.04–1.36] | 2.4× |
| Recompute by difference | 1.90 s [1.70–2.91] | 1.32 s [1.11–1.43] | 1.4× |
| AUTO CDC only | 2.17 s [2.05–2.44] | 1.58 s [1.52–1.92] | 1.4× |

At small size (20k rows), every step is 3.7 to 6.4× faster.

What limits each figure now:

- **1-row update:** one F_FULLFSYNC (about 4 ms; it was measured on a directory fd with dirty data, so the flush is real), 3 to 4 barriers (about 0.45 ms each), and about 19 temp-file writes.
- **+10k rows:** CPU. Reading the new file's schema and parsing it on one goroutine.
- **Initial load:** the bronze table write. Rows are encoded on one goroutine, and one 98 MB data file is written and synced. CPU time rose about 40%, because parallel parsing costs more GC and slower cores take part.
- **New engine:** restoring operator state (P3).

### 5.2 After P1, P2 and P3 (merged at `3ff21f1`)

The method is as in 5.1: 5 alternating runs per side against the base `c3e13f2`. The load average was 3.4 to 7.9. Every bench check passed in all 10 runs.

| Step (1M rows) | Before | After | Speedup | Target |
|---|---:|---:|---:|---:|
| +1 row, running engine | about 130 ms | 13 ms [12–14] | about 10× | ≤ 10 ms, missed |
| +10k rows, running engine | 161 ms [161–166] | 35 ms [34–38] | 4.6× | ≤ 25 ms, missed |
| +10k rows, a new engine per update | 397 ms [364–406] | 86 ms [85–87] | 4.6× | ≤ 100 ms, **met** |
| +10k rows with a new field | 387 ms [383–450] | 102 ms [98–105] | 3.8× | |
| Initial load, bronze only | 1.24 s [1.22–6.79] | 0.49 s [0.47–0.53] | 2.6× | ≤ 0.3 s, missed |
| Initial load, full medallion (Go API) | 2.27 s [2.18–2.34] | 0.87 s [0.85–0.93] | 2.6× | ≤ 0.6 s, missed |
| Initial load, full medallion (SQL) | 2.23 s [2.19–2.26] | 0.87 s [0.85–1.26] | 2.6× | |
| Recompute by difference | 1.63 s [1.50–1.82] | 0.68 s [0.67–0.96] | 2.4× | ≤ 0.5 s, missed |
| The same edit, from scratch | 2.46 s [2.32–2.86] | 0.94 s [0.90–0.97] | 2.6× | |
| AUTO CDC only | 1.81 s [1.79–2.10] | 0.81 s [0.80–0.87] | 2.2× | |

P3's own measurements:

- **Recompute peak heap:** 977 → 458 MiB.
- **AUTO CDC peak heap, run alone:** 689 → 507 MiB. The target is ≤ 500 MiB, so it is just over. The limiter is the GC goal of about 2× the live heap.
- **Restart after the update:** restoring operator state no longer dominates. Restore decodes all nodes in parallel and copies nothing.

Format changes from P3:

- The operator state format is version 2. Version 1 checkpoints still load.
- AUTO CDC state is binary, with deltas for each key. Old gob state still loads.

Recompute runs in bounded chunks, unless a node downstream is not split-safe.
Lookup joins and SCD2 tables are not split-safe, and for them recompute uses
one batch. A node counts as split-safe unless it says otherwise. A new
operator whose output depends on how its input is split must opt out;
`TestRecomputeInChunks` reruns the recompute tests with 1-row chunks to
catch that.

### 5.3 After P1 to P4 (merged at `986c085`)

The method is the same as in 5.1: 5 alternating runs per side against the base `c3e13f2`. The load average was 2.7 to 6.0. Every bench check passed in all 10 runs.

| Step (1M rows) | Before | After | Speedup | Target |
|---|---:|---:|---:|---:|
| +1 row, running engine | about 130 ms | 12 ms [10–12] | about 11× | ≤ 10 ms, missed by about 2 ms |
| +10k rows, running engine | 164 ms [162–167] | 28 ms [24–29] | 5.9× | ≤ 25 ms, missed by about 3 ms |
| +10k rows, a new engine per update | 356 ms [356–361] | 75 ms [73–78] | 4.7× | ≤ 100 ms, **met** |
| +10k rows with a new field | 381 ms [373–383] | 88 ms [86–91] | 4.3× | |
| Initial load, bronze only | 1.22 s [1.21–1.24] | 0.28 s [0.26–0.30] | 4.4× | ≤ 0.3 s, **met** |
| Initial load, full medallion (Go API) | 2.19 s [2.18–2.20] | 0.64 s [0.61–0.66] | 3.4× | ≤ 0.6 s, missed by about 0.04 s |
| Initial load, full medallion (SQL) | 2.17 s [2.15–2.21] | 0.65 s [0.63–0.66] | 3.4× | |
| Recompute by difference | 1.49 s [1.46–1.50] | 0.65 s [0.64–0.70] | 2.3× | ≤ 0.5 s, missed |
| The same edit, from scratch | 2.32 s [2.27–2.35] | 0.67 s [0.66–0.72] | 3.5× | |
| AUTO CDC only | 1.79 s [1.74–1.88] | 0.70 s [0.70–0.71] | 2.5× | |

**On the real artifact.** The demo project, `stream serve` with the
medallion SQL, was restarted on the new binary. It used checkpoints
written by the old binary, and they loaded: the startup update
completed, and the table counts did not change.

| | Old binary | New binary |
|---|---:|---:|
| A served 1-row update, as the dashboard shows it | 96–144 ms (6 updates) | 13–21 ms (12 updates) |

P4 changed how the update history is saved. Each record is now
written in order, but without a full flush of the drive. A process
crash loses nothing. On macOS, a power loss can lose the records
written since the last full flush, which is normally the next epoch
commit. A record is then missing, never partly written. The history
is not part of exactly-once.

**What limits each step now:**

- **1-row update:** the one F_FULLFSYNC of an epoch, about 4 ms. That
  flush is what makes the epoch durable, so it stays.
- **+10k rows:** compute, mostly adds to the join index (7.6 ms), plus
  the checkpoint flush.
- **Medallion load:** the decode of epoch 1, plus a full flush that
  now drains 50 to 65 MB at once.
- **Recompute:** CPU-bound execution and consolidation.

**Still open:**

- Recompute ≤ 0.5 s.
- The CDC peak heap, 507 MiB against a target of 500 MiB. The garbage
  collector's goal of about 2× the live heap bounds it.
- The CPU time of the initial load is about 30% higher than before
  (2.9 s against 2.4 s, for a 3.4× lower wall time). That is the price
  of parallel parsing: more GC, and slower cores take part.

Decision: user-defined functions now run on several goroutines at once. They
already had to be pure, because an update takes back a row by calling the
function again. The `udf.go` contract now says so; no opt-out was added.

To repeat a measurement, use `bench/ab.py` (alternating runs, medians,
ranges and a verdict per step).

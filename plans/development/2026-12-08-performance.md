# Make the engine much faster

Date: 2026-12-08
Status: Done (P1 to P4 merged to `main` on 2026-12-08); open items in §5.3; AUTO CDC memory in §5.4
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

### 5.4 AUTO CDC memory: one design, not two modes (D1, D2)

Date: 2026-12-11. Windows, 24 cores, go1.27.5, with other agents loading
the machine (load average 8.9 to 15.3 across the runs below).

Sharding the SCD1 state made the CDC step faster and raised its peak heap
by about 100 MiB. Roadmap item D1 asked for two modes, a low-memory one
and the fast sharded one, chosen from a memory budget. Measuring first
showed that no budget is needed: the extra memory never came from the
shards, and one design now gives both.

**Where the extra memory came from.** The node's own batch was measured
away from the source, the table write and the checkpoint, with
`go test ./internal/dataflow -run x -bench SCD1 -benchtime 1x -count 5`.
One batch of 1.5M events over 1M users allocated 599.8 MiB with the
sharded step and 461.5 MiB with a single-goroutine step that stages
nothing. An allocation profile of the same batch splits the difference:

| What | Cost | Why it was there |
| --- | ---: | --- |
| One array entry per event: the event array at 32 B and the shard order at 4 B | 46 MB | the events have to be grouped by shard before the shards can run at the same time |
| One list of changed keys per shard | 69 MB | the merge walked it to record the dirty keys |

None of it is the shards. A benchmark that fills 1M entries into 1, 4, 16
and 64 maps reports 183.4, 182.2, 181.2 and 181.7 MiB: a Go map rounds
its capacity up to a power of two, and a power-of-two number of shards
splits the keys evenly, so the total is the same whatever the shard
count. Goroutine stacks are not it either — at most 16 run at a time, at
8 KiB each. Shard count is therefore not a memory knob, and a budget that
picked one would have had nothing to pick.

**Three candidates**, built together and measured in one process, run
next to run, so the collector's history is the same for all three:

1. **Whole-batch staging**, what was there: one array entry per event for
   the whole batch.
2. **Chunked staging**: the same algorithm, staging 32768 changes at a
   time. The arrays with one entry per event are a chunk long whatever
   the batch is; only the arrays with one entry per *touched key* grow
   with it. Where the chunk boundaries fall cannot change the result,
   because an event only reads and writes its own key's entry, and a
   key's place in the output is fixed by its first event, which a
   one-byte-per-key array records across the whole batch. The per-shard
   list of changed keys goes away: the merge reads the key out of the
   shard's own key list, which holds the same keys in the same order.
3. **One goroutine, no staging**: the memory floor, and what the
   low-memory mode would have been.

1.5M events over 1M users, 5 alternating runs each, medians [ranges].
Allocated bytes hardly move from run to run; peak heap depends on when
the collector last ran, so compare it only down a column.

| Candidate | Cores | Time ms | Allocated MiB | Peak heap MiB |
| --- | ---: | ---: | ---: | ---: |
| Whole-batch staging | 24 | 382 [370–413] | 599.8 | 545 [519–548] |
| Chunked staging | 24 | 407 [383–416] | 469.7 | **358** [353–359] |
| One goroutine | 24 | 886 [836–899] | 461.5 | 406 [367–407] |
| Whole-batch staging | 4 | 561 [539–567] | 599.4 | 571 [546–585] |
| Chunked staging | 4 | 528 [506–546] | 469.7 | **365** [359–375] |
| One goroutine | 4 | 909 [876–929] | 461.8 | 407 [406–407] |
| Whole-batch staging | 1 | 1351 [1113–1419] | 599.3 | 585 [576–591] |
| Chunked staging | 1 | 1206 [1159–1434] | 469.7 | 426 [421–441] |
| One goroutine | 1 | 1168 [1069–1345] | 462.0 | 410 [403–414] |

A second series of 15 runs each, all at 24 cores, gives the same answer:
462, 466 and 1150 ms; 599.5, 469.8 and 461.9 MiB allocated; 552, 370 and
404 MiB of peak heap.

100k events into a state of 1M users, 24 cores:

| Candidate | Time ms | Allocated MiB | Peak heap MiB |
| --- | ---: | ---: | ---: |
| Whole-batch staging | 26.5 [25.7–28.0] | 42.1 | 303.5 |
| Chunked staging | 28.1 [26.8–28.4] | 35.5 | 296.7 |
| One goroutine | 69.8 [64.5–82.4] | 45.3 | 306.7 |

**The decision: chunked staging, and no modes.** It takes 94% of the gap
between the sharded step and the floor — 130 MiB of 138 MiB allocated —
and it keeps the parallel apply: 2.2× the throughput of the single
goroutine on a large batch at 24 cores, 1.7× at 4. Against whole-batch
staging its time is the same: the sets of runs disagree on the sign and
every range overlaps, so by the 10% rule there is no difference. It never
costs more memory, at any core count. A second mode would buy at most the
last 8 MiB of 599, at the price of two algorithms, two test matrices and
a public option; it does not earn its place, so the memory budget option
is not added.

The chunk size is the one free parameter. Sweeping 8192 to 4194304 on the
same batch: allocated 469.2, 469.6, 473.0, 486.4 and 519.7 MiB, and time
449, 394, 393, 402 and 418 ms. Memory is flat to 131072 and rises after
it; time is flat from 32768 up. 32768 it is.

Roadmap item D2, pooling the per-shard buffers, is dropped for the same
reason. The buffers worth pooling are now 1.2 MiB of a batch that
allocates 470 MiB. The ones that still scale with the batch hold one
entry per touched key, and keeping those alive between batches is what
made the peak heap worse when `saveNode`'s delta buffer was pooled.

**End to end.** `bench/cmd/report` at 1M CDC users (the other steps shrunk
with `-rows 50000 -files 10 -users 5000 -updates 1` so that one run is
quick), two A/Bs of 5 alternating runs a side, `bench/ab.py`:

| | Base | Head |
| --- | ---: | ---: |
| AUTO CDC peak heap, A/B 1 | 725.7 [710.0–762.5] MiB | 641.9 [601.7–669.0] MiB |
| AUTO CDC peak heap, A/B 2 | 751.3 [713.8–780.7] MiB | 652.4 [650.6–656.3] MiB |
| AUTO CDC wall, A/B 1 | 598 [586–615] ms | 599 [583–623] ms |
| AUTO CDC wall, A/B 2 | 702 [666–1220] ms | 650 [618–713] ms |

The peak-heap ranges do not overlap in either A/B; the wall ranges overlap
in both. Every other step is unchanged, and every bench check passed on
both sides of both A/Bs, 5 runs out of 5.

**What did not change.** The state, the snapshot format and the delta
format are untouched. A small pipeline with only an AUTO CDC table was run
over three epochs with the old and the new binary in five orderings
(old-old-old, new-new-new, old-new-new, new-old-new, old-new-old): all
five give the same row count and the same digest at every epoch, so a
checkpoint written by either binary is read by the other. The output is
the same batch, change for change, at 1, 2, 3 and 24 cores and at every
chunk size from 1 up (`TestSCD1LargeBatches`, `TestSCD1ChunkBoundaries`).

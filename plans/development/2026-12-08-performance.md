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

## 6. Storage encoding (roadmap unit I5, branch `perf/storage-encoding`)

Goal: the tables, checkpoints and state snapshots a run writes should
take less disk and be faster to write and read, without weakening
exactly-once, crash safety, or the rule that output never depends on the
core count. Old tables and checkpoints must still load.

### 6.1 Where the bytes go (measured 2026-12-11)

The lever is `go run ./bench/cmd/storagebytes`. It runs a real pipeline
for three row shapes over an in-memory bucket, then weighs what the
pipeline stored, by kind. Nothing touches the file system, so the
figures are exact byte counts and need no quiet machine and no benchmark
lock. The last column is what `compress/flate` at level 6 would still
squeeze out of each part; nothing stores that, it only says where the
next win is.

The shapes: `narrow` is four integer columns, `wide` is a ten-column
page view of mostly short strings, and `cdc` is user change events
through AUTO CDC. Each run is 20,000 input rows in 5 epochs.

Before, bytes per input row:

| | narrow | wide | cdc |
|---|---:|---:|---:|
| table data files | 52.20 | 168.59 | 106.26 |
| table commit log | 0.22 | 0.24 | 0.23 |
| checkpoint epoch records | 0.77 | 1.30 | 1.03 |
| state snapshot files | 10.45 | 1.57 | 17.76 |
| engine event log | 1.01 | 1.43 | 1.21 |
| **total** | **64.64** | **173.13** | **126.50** |

So **data files are 81% to 97% of everything a run stores**, and the
commit log and the checkpoint records together are under 2%. Inside a
version 1 data file the bytes go to the JSON that wraps every value:
`{"w":1,"r":[` and `]}` is 14 bytes a change before any data, each
integer is stored as decimal digits rather than as bits, each string
carries its quotes, and a timestamp written as text costs 24 bytes.
For the narrow shape that leaves about 15 bytes of framing and 26 bytes
of digits for four integers whose values need 6 bytes.

### 6.2 The candidates

`go test ./table -run TestFormatSizes -v` (sizes, exact) and
`go test ./table -run XXX -bench BenchmarkFormat -benchmem` (times).
100,000 changes a shape, median of 5 runs with the range in brackets,
taken under the shared benchmark lock on 2026-12-11 between 12:21 and
13:32 local time.

Candidates: `rowwise` is a zigzag varint weight and the row's own
canonical encoding, length first. `blocks` is the columnar block format
(varint and delta integers, NULL bitmaps, per-column string
dictionaries), now `table/rowblock`. The `flate` rows wrap a whole file
in `compress/flate` at that level.

| narrow | bytes/change | encode ns/change | decode ns/change |
|---|---:|---:|---:|
| v1-jsonlines | 41.53 | 50.3 [49.4-53.0] | 86.4 [86.2-87.6] |
| rowwise | 24.24 | 3.5 [3.4-3.8] | 30.3 [30.2-30.3] |
| **blocks** | **5.59** | **43.7 [43.3-44.3]** | **67.9 [67.6-68.6]** |
| v1+flate1 | 9.87 | 160.8 [156.6-163.0] | 170.7 [168.8-171.5] |
| v1+flate6 | 9.88 | 240.0 [238.1-242.6] | 171.3 [169.1-171.7] |
| blocks+flate1 | 3.02 | 59.6 [58.4-61.3] | 88.3 [87.6-92.7] |
| blocks+flate6 | 3.02 | 59.7 [58.9-61.5] | 88.2 [88.0-89.4] |

| wide | bytes/change | encode ns/change | decode ns/change |
|---|---:|---:|---:|
| v1-jsonlines | 167.30 | 204.3 [203.4-206.6] | 251.1 [250.4-254.4] |
| rowwise | 141.20 | 19.8 [19.1-21.4] | 61.0 [59.2-61.4] |
| **blocks** | **93.29** | **217.3 [213.7-223.1]** | **177.5 [176.6-180.3]** |
| v1+flate1 | 43.70 | 643.8 [640.3-655.5] | 629.5 [621.7-637.1] |
| v1+flate6 | 37.50 | 1003.0 [989.2-1016.0] | 596.4 [586.8-602.7] |
| blocks+flate1 | 34.73 | 487.6 [485.1-492.8] | 463.5 [436.9-490.2] |
| blocks+flate6 | 31.73 | 678.2 [673.1-681.4] | 453.9 [434.6-467.1] |

| cdc | bytes/change | encode ns/change | decode ns/change |
|---|---:|---:|---:|
| v1-jsonlines | 63.99 | 71.4 [70.7-72.3] | 85.3 [84.4-94.9] |
| rowwise | 49.57 | 5.2 [4.9-5.4] | 25.1 [24.9-26.1] |
| **blocks** | **9.62** | **81.0 [79.6-83.5]** | **76.4 [74.9-83.0]** |
| v1+flate1 | 8.24 | 156.3 [153.1-158.1] | 163.4 [158.4-176.4] |
| v1+flate6 | 6.75 | 230.3 [226.3-234.1] | 147.1 [145.5-153.0] |
| blocks+flate1 | 1.88 | 98.6 [96.8-101.8] | 88.3 [86.6-90.7] |
| blocks+flate6 | 1.81 | 115.0 [114.3-116.1] | 87.7 [85.3-92.6] |

Every candidate decodes at 1.00 allocations a change, which is the
floor: the row itself.

### 6.3 Decision: `blocks`, as data-file format version 2

`blocks` is the only candidate that is better than version 1 on size
**and** on read speed with no cost worth naming on write speed. It is
7.4×, 1.8× and 6.7× smaller, and 1.3×, 1.4× and 1.1× faster to decode.
Encoding is 13% faster on narrow, 6% slower on wide and 13% slower on
cdc, and the whole commit still gets faster because the write moves a
fifth of the bytes.

`rowwise` was rejected: it encodes an order of magnitude faster, but it
is 4.3× larger than `blocks` on narrow and 5.2× on cdc, and the owner
asked for the space over time to be optimised.

Compression was rejected **for now**: it is where the remaining size is
(another 1.9× to 5.1×), but it costs 1.4× to 2.2× on encode and up to
2.6× on decode, and the wide shape — the one whose bytes actually hurt —
is the one it slows most. It needs no provision in the format: a
compressed file is a later version byte in the same header, and the
reader already dispatches on that byte.

### 6.4 What it does on the real artifact

The same `storagebytes` run after the change, bytes per input row:

| | narrow | wide | cdc |
|---|---:|---:|---:|
| table data files | 52.20 → **7.94** | 168.59 → **92.71** | 106.26 → **15.42** |
| everything else | 12.44 → 13.02 | 4.54 → 5.53 | 20.24 → 21.01 |
| **total** | 64.64 → **20.96** | 173.13 → **98.24** | 126.50 → **36.43** |

A pipeline run stores 3.1×, 1.8× and 3.5× less.

"Everything else" grew a little, and not from this work: the engine
event log went from 1.0–1.4 to 1.6–2.4 bytes an input row while this
branch was out, because an unrelated change writes more events. The
data file figures are the same in both measurements.

End-to-end in `table`, 200,000 rows of a ten-column page view, 5 runs,
median with the range, under the lock:

| | base `3e157f3` | this branch | |
|---|---:|---:|---:|
| `BenchmarkRowSnapshot` | 17.3 ms [15.9-18.5] | 14.8 ms [13.1-15.8] | 1.17× faster |
| `BenchmarkCommitRows` | 34.9 ms [30.8-59.5] | 21.8 ms [21.2-22.4] | 1.60× faster |

### 6.5 The write path

`TestWritePathWriteCalls` records it: a commit of 200,000 changes makes
**49 write calls in both versions**, one per part of 4096 changes
(`storage.Local` copies a data file into an `os.File` with `io.Copy`,
and `rowsBody` implements `io.WriterTo`, so one of those is one write
syscall). What changes is what each call carries: 329 KB → 63 KB, and
16.1 MB → 3.08 MB for the commit. Commit and sync ordering are
untouched; they belong to the ACID work.

Encoding allocation: pooling the per-part encoders (`partEncoders`)
took `BenchmarkCommitRows` from 75.5 MB and 4143 allocations an
operation to 4.9 MB and 577. Before pooling, every worker goroutine
allocated a buffer per column of every block on every commit.

What remains on the encode side is the string dictionary's map.
Abandoning the dictionary from a sample of the column was measured and
rejected: it cost the cdc shape 50% more bytes (9.62 → 14.44 a change),
because a key column's values repeat across a block without repeating
near its start.

### 6.6 Compatibility

- A data file's format is read from its first bytes, not from its name:
  version 2 starts with a NUL, and version 1 JSON Lines starts with `{`.
  A table may hold files of both, and nothing has to be rewritten.
- `TestOldFilesStillRead` writes three epochs in version 1 and three in
  version 2 into one table, checks the table really holds three files of
  each, and reads it back through every reader: the snapshot, the change
  feed commit by commit, and the preview.
- `TestDataFileBytesDoNotDependOnCores` writes the same epoch at
  GOMAXPROCS 1, 2, 4 and 8, checks the stored bytes are identical, and
  reads each back at all four values.
- `rowFileVersion` in `table/rowsfile.go` says which version new files
  are written in. It is version 2; setting it to 1 puts the write side
  back without a revert, and is what the tests use to make old files.
- `table.Compact` still writes version 1, because it belongs to the
  managed-tables work. It costs nothing: compacted files read as before.
- `FuzzDecode` in `table/rowblock` ran 30 million executions clean. It
  found two real holes, now closed: a block claiming a change of weight
  0, which a table never writes, and a file with a header and no blocks,
  which is a write that stopped.

### 6.7 Still open

- **State snapshots are now the biggest part for keyed shapes**, at
  10.45 and 17.76 bytes an input row against data files' 7.94 and 15.42.
  `flate` at level 6 would take them to 3.32 and 3.73, so about 3.2× is
  still there. They are a varint format already (`internal/dataflow`
  state version 2); what costs is one `row.Encoding()` per state row,
  stored whole. Giving them the same columnar treatment is the next
  unit, and it needs a state version 3.
- **The snapshot read decodes about 9× the rows it returns** on
  incrementally maintained tables. The `users` table of the cdc run
  stores 8,820 changes for 980 live rows, and `per_user` stores 8,823
  for 1,001: `RowSnapshot` decodes every change of every live file and
  then consolidates, so about 89% of the decoded rows cancel out. The
  fix is compaction, which belongs to unit I1.
- The engine event log is 1.6 to 2.4 bytes an input row and is still
  JSON Lines. It is small, but it has 4× of headroom, and it grew
  while this branch was out.
- `Compact` reads either format and writes version 1, so a compacted
  dynamic table loses the saving until it writes version 2 as well.
  That file belongs to the managed-tables work, so this branch leaves
  it alone.

## 7. Micro-tuning, December 11 (`perf/micro-tuning`, roadmap track J)

Base `c40e733`. The goal was continuous micro-tuning with performance
tests on real loads, so every change here is guarded by an allocation
ceiling that fails `go test` if it comes back. Allocation counts are
exact and need no quiet machine; the timings took the shared benchmark
lock.

Each ceiling is a slope: the work is measured at two batch sizes and the
figure is (large − small) / (large rows − small rows), so compiling the
pipeline and setting up the graph cancel out and what is left is the
cost of one more row.

### 7.1 Where the 1 GiB replay spends

CPU and allocation profiles of `replay -size 1g -input mem`, 339.6M
objects and 255 s of CPU samples:

| Share of objects | Site | |
|---:|---|---|
| 29.1% | `table.(*rowDecoder).fast` → `row.Builder.Row` | 98.7M |
| 26.6% | `bench/replay.appendSep` | 90.4M, the input generator |
| 7.8% | `bench/replay.TSText` → `time.Time.Format` | 26.4M, generator |
| 6.2% | `row.Key` → `row.Project`, join and group keys | 21.1M |
| 5.6% | `math/rand/v2.NewPCG` | 18.9M, generator |
| 5.4% | `bench/replay.Row.Str` → `strconv.AppendQuote` | 18.4M, generator |
| 2.7% | `format.(*jsonRows).parse` → `row.Builder.Row` | 9.0M |
| 2.4% | `plan.narrowOp` → `row.Project` | 8.1M |
| 2.3% | the join's pair row → `row.Concat` | 7.9M |
| 0.8% | `plan.cdcOp` → `row.Project` and `row.Concat` | 2.7M |
| 0.3% | `format.(*csvRows).build` → `row.Builder.Row` | 1.1M |

About 136M of the 339.6M is `-input mem` building the GiB of JSON, so
the product's own share is near 185M. On CPU, 46% is `runtime.cgocall`,
which on Windows is the syscall path, reached through
`table.(*Writer).commit` (17%), `table.writeRowsFile` (6.5%),
`table.decodeLines` (6.2%) and `table.RowSnapshot` (5.8%). The whole
`format` package is 1.4% of CPU.

A row is an immutable byte string, so every row an operator produces
costs one allocation and that is the floor. Most of the list above is
already there. The work below is the places that were not.

### 7.2 The changes

| Change | Allocations before | After |
|---|---:|---:|
| CSV type inference no longer allocates an error per cell | 8.007 per sampled record | 2.007 |
| A late AUTO CDC event no longer costs the whole history | 653/1254/2453/4854/9655 for histories 50/100/200/400/800 | 57 for every one |
| Each join key is built once, not twice | left 6.038, full 6.038, semi 4.519, anti 4.519 per input row | 3.040, 3.040, 3.020, 3.020 |
| A JSON field resolves through the last line's order first | 1.000 per row, 5,833,763 ns/op | 1.000 per row, 5,080,042 ns/op |
| An aggregate builds its output row once, not three times | 7.010 per input row, a group per row | 2.010 |
| A plain-column SELECT over a join folds into the join | 4.001 per input row | 3.001 |

The CSV many-small-files shape went 123,202 → 51,200 allocations and
5.78 → 3.77 MB per 200 files. `BenchmarkGroupByCountSum` went 70,646 →
20,646 allocations and 5,725,154 → 4,925,156 B/op per 10,000-row batch.
`BenchmarkEquiJoin` went 41,115 → 31,106 allocations and 4,095,015 →
3,369,783 B/op.

### 7.3 What was tried and left alone

- **Replacing `encoding/csv`.** `reader.go:441` converts each record to
  one string, so a CSV record costs one allocation on top of its row.
  Removing it means hand-written RFC 4180 parsing — quotes, embedded
  newlines, CRLF, field counts, error positions — for 0.75% of the
  1 GiB run's objects. Not worth the risk.
- **Keys that do not allocate.** A key is retained as a map key and
  written into checkpoints by `codecOf[row.Row]`, and a row's encoding
  is canonical with a header of its own, so a one-column key is never a
  substring of the row it came from. Keying on the column's payload
  bytes, or on an `int64`, would make keys free but would change what
  checkpoints store, with nothing in the file to tell a reader which
  encoding a node used. That is a format change and an ADR, not a
  micro-tune. *(Update, December 17: done without a change of format. See
  [key encoding](2026-12-17-key-encoding.md).)*
- **`narrowOp`'s row.** It costs exactly one allocation per input row,
  measured by deleting it: `BenchmarkEquiJoin` 41,115 → 31,102. It buys
  a permanently smaller join index, which is the trade it exists for.
- **Fusing `narrowOp` into a projection.** `narrowOp` is only inserted
  on a join's inputs. Over the whole suite, including the replay
  pipeline and the SQL front end, it lands on a scan 911 times and on a
  filter 15 times and on a projection never, and neither a scan nor a
  filter builds a row. There is nothing to fold.
- **Scratch buffers in `newEvents`/`mergeEvents`, and flattening
  `groupEvents`'s per-key slices.** About 0.5 and 0.75 allocations per
  SCD2 event, which is near 0.1% of the 1 GiB run.
- **Pooling the delta buffer** stays rejected: it made peak memory 10%
  worse (section 5).

### 7.4 Timings

Five alternating A/B pairs under the shared benchmark lock, base
`3e157f3` against head `ff867d9`. The same benchmark sources are
compiled into both binaries, so only the product code differs. Medians
with the full range of the five runs, in ns/op.

| Benchmark | Base | Head | Change |
|---|---:|---:|---:|
| `SCD2LateEvents` | 21,441,630 [20,823,754–22,382,066] | 1,567,006 [1,421,380–1,725,454] | −92.7% |
| `CSVManySmallFiles` | 4,585,696 [4,567,718–4,813,158] | 2,512,017 [2,364,842–2,885,746] | −45.2% |
| `SemiJoin` | 5,413,742 [5,261,498–5,799,736] | 3,621,308 [3,544,550–3,785,250] | −33.1% |
| `LeftJoin` | 8,286,502 [7,982,982–8,851,136] | 5,827,388 [5,388,958–6,334,478] | −29.7% |
| `GroupByCountSum` | 3,233,908 [3,148,222–3,362,653] | 2,636,268 [2,517,236–2,773,485] | −18.5% |
| `EquiJoin` | 3,024,321 [2,920,600–3,076,980] | 2,484,497 [2,423,978–2,523,982] | −17.8% |
| `JSONRows` | 5,871,964 [5,780,631–6,199,546] | 5,310,591 [5,257,310–5,371,180] | −9.6% |
| `FilterProject` | 775,502 [757,697–788,867] | 781,280 [764,410–813,576] | +0.7% |
| `CSVRows` | 3,997,997 [3,875,020–4,806,828] | 4,500,587 [3,805,844–4,947,599] | +12.6% |

`FilterProject` is the control: code none of this touches. It came back
flat, which is the evidence that the harness is not tilted.

`CSVRows` moved the wrong way by 12.6%, and that is stated rather than
buried. Both sides spread 24% and 30%, far wider than the gap, and the
ranges overlap almost completely, so the difference is smaller than
either side's own noise. There is a mechanism that could cost a little:
`isDecimalFloat` walks a numeric cell before `strconv.ParseFloat` walks
it again, so a cell that parses pays an extra pass to buy the
no-allocation path for one that does not. A second walk of a short
numeric cell cannot plausibly be 12.6% of a whole decode, so this is
recorded as open, not as a finding either way.

**On the 1 GiB replay**, over the same five pairs:

| | Base | Head | Change |
|---|---:|---:|---:|
| Seconds in updates | 25.111 [24.412–28.839] | 25.465 [23.747–30.751] | +1.4% |
| Objects per input row | 7.48 [7.47–7.50] | 7.43 [7.42–7.45] | −0.67% |
| Bytes per input row | 2,632 [2,627–2,637] | 2,623 [2,615–2,629] | −0.34% |

So the honest headline: these changes cut what the operators allocate by
18% to 93% where the operator is the load, and they move the 1 GiB
replay by two thirds of one percent in allocations and not at all in
time. The allocation ranges do not overlap, so that small gain is real;
the time difference is noise.

That is what section 6.1 predicted. The 1 GiB replay spends 29% of its
objects in `table.(*rowDecoder).fast` and about 40% in the harness that
generates the input, and only a few percent in the operators this track
owns. A micro-tune of a 3% slice cannot move the whole, and the place to
look next is the table decode.

On machine load: 417 processes were running when the series started.
The lock was held for the whole series, but it only governs timing runs,
so other agents' builds and tests could still have been running and I
cannot rule them out. That is the reason for five alternating pairs and
for quoting ranges next to every median: the `FilterProject` control and
the non-overlapping allocation ranges are what carry the conclusions,
not any single run. The lock was contended all afternoon and the wait
for it was 104 minutes.

To repeat any of this, `prof/ab.sh` and `prof/summarize_ab.py` in the
run's scratch directory hold the alternating-run driver and the median
and range reducer. One warning they now carry: run the replay from the
repository root. The first attempt ran the built binaries from outside
it, and the golden check silently reported "golden: none" and passed.

### 7.5 Checks

On the rebased tree at `ff867d9`, over `3e157f3`:

- `go vet ./...`, `gofmt -l .` and `CGO_ENABLED=0 go build ./...` clean.
- `go run ./internal/tools/shortnames -gate ./...` ok, 11355 names within
  the baseline. The baseline dropped under this branch when
  `chore/gate-green` landed, and the branch fits the lower one. The
  packages it touches each went down: `format` 307 → 296,
  `plan` 1252 → 1250.
- `go test -race ./...` green.
- Replay goldens: small and medium match under GOMAXPROCS 1, 2, 4, 8 and
  24; the 1 GiB golden matches, run from the worktree at 14:01.
- The reference evaluator in `plan/ref_test.go` compares every operator
  against a textbook evaluation over random data, 20 seeds by 12 steps
  at parallelism 1, 2 and 3. The join fold added five shapes to it.

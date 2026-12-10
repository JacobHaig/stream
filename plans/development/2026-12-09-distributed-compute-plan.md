# Distributed compute: the plan

Date: 2026-12-09
Status: Proposed. Nothing in this plan is built yet.
Reads: [the dependency survey](2026-12-09-distributed-dependency-survey.md),
[the handoff](2026-12-08-project-state-and-handoff.md),
[docs/ARCHITECTURE.md](../../docs/ARCHITECTURE.md),
[plans/architecture/DECISIONS.md](../architecture/DECISIONS.md).

## 0. Goal, in the owner's words

Run stream's computation on separate compute nodes, like Spark. A headless
orchestrator, and 1 to hundreds of compute nodes that scale automatically.
Read from cloud sources such as ADLS. Handle datasets larger than the
available RAM.

This document is the plan for that, plus an honest assessment of whether it
is a good idea.

**Labels.** Every claim carries one:

- **[measured]** — read out of this repository's code at commit `cb0f788`,
  or taken from a benchmark that was recorded in `plans/`. The file and
  symbol are named so it can be checked.
- **[inferred]** — follows from a [measured] fact by an argument given here.
- **[guess]** — my judgment. Line counts, timings I did not run, and
  anything about other projects are guesses.

Nothing here was run. A performance benchmark was using the machine, so
this plan was written from reading only.

---

## 1. The verdict, first

**Viable in Go. Worth doing in part. Not worth doing in whole yet.**

Three findings decide it.

**Finding 1: the engine is already shaped for this.** Every stateful
operator in `internal/dataflow` is a map keyed by one key: a join holds
`index[K, L]` and `index[K, R]`, an aggregate holds `map[K]*groupState`,
distinct holds `map[K]*distinctGroup`, SCD1 holds `map[K]scd1Entry` and
SCD2 holds `map[K][]scd2Event` **[measured: `join.go:32`,
`aggregate.go:26`, `distinct.go:16`, `cdc.go:75`, `cdc.go:319`]**. DBSP state
is keyed state. Partitioning keyed state by a hash of the key is the whole
trick that Flink and Spark use. We do not have to invent a shape; we have
to make the existing one addressable.

**Finding 2: rows are already bytes.** `row.Row` is a struct with one
field, a canonical encoded string: `type Row struct{ enc string }`
**[measured: `row/row.go:49`]**. Operator state over rows is already written
with a hand-written length-prefixed binary format, and restore shares the
buffer's memory instead of copying **[measured: `internal/dataflow/state.go`,
`newStateReader`]**. A shuffle frame is therefore a length prefix, those
bytes, and a varint weight. On the JVM this is the expensive part; here it
is nearly free **[inferred]**.

**Finding 3: the exactly-once protocol does not need to change.** The
offset log, the table log and the commit log are all claimed with
`PutIfAbsent`, and the stored record wins on conflict **[measured:
`engine/checkpoint.go:148` `writeOffsets`, `engine/checkpoint.go:186`
`writeCommit`, `table/log.go:263` `claim`]**. Table commits are idempotent
per `WriterID{Pipeline, Table}` and epoch **[measured: `table/log.go:29`,
`table/writer.go:141`]**. Object storage is already the arbiter. Adding
machines changes *who* writes each record, not *what* the protocol is.

Against that:

**The latency story gets worse, permanently.** A 1-row update on a running
engine takes 12 ms, measured on the owner's machine **[measured:
`plans/development/2026-12-08-performance.md` §5.3]**. Most of that is one
device flush. Put a network shuffle in the epoch and the floor becomes a
network round trip plus the slowest worker, on every epoch, for every
pipeline, forever. Distribution makes small updates slower. There is no
design that avoids this.

**The proof burden multiplies.** The repo's real asset is not speed. It is
that every operator has a property test against a from-scratch evaluator,
that crash tests cover every hook point of the epoch protocol, and that
output is byte-identical at any core count **[measured: AGENTS.md rules 5,
9, 10; `bench/determinism_test.go`]**. Each of those proofs now has to hold
for every partition count and every node count, including while nodes die
and the assignment changes mid-stream. That is a multiplicative cost on CI
and on every future change.

**So:**

- **Phase 0 (state larger than RAM, one machine) is unambiguously worth
  building.** It is the single most valuable item in this plan, it removes
  the project's biggest stated limit ("a pipeline whose join or aggregate
  state does not fit in RAM cannot run" **[measured: handoff §9]**), and it
  is entirely single-node. If only phase 0 ever ships, the project is
  strictly better off.
- **Phase 1 (partitioned execution, one machine) is worth building.** It
  uses many cores on *stateful* operators, which today run on one goroutine
  each, and it forces the key-routing design out into the open where it can
  be tested cheaply.
- **Phases 2 and 3 (multi-node, autoscaling) should be a decision taken
  after phase 1, with phase 1's numbers in hand.** They only pay off above a
  dataset that one machine cannot hold or cannot keep up with. A 512 GiB
  machine with the spine of phase 0 holds a very large working set, and the
  engine measures about 1.6M rows/s on a full medallion load
  **[measured: perf plan §5.3, 0.64 s for 1M rows through four tables]**.
  Most workloads that people call "big data" fit on one such machine
  **[guess]**.

**Cost in dependencies: at most one module for the whole thing**
(`github.com/klauspost/compress`, which has zero dependencies of its own)
**[measured: the survey, §3]**. That is the strongest argument for doing it
at all. The design that ADR-0015 forces — write it ourselves, standard
library, no C — is also the design that Flink and Differential Dataflow
converged on independently. We are not fighting the dependency rule here.

---

## 2. What exists today, and what it gives us

A short map of the parts this plan touches. Everything is **[measured]**.

| Part | Where | What it gives the plan |
|---|---|---|
| Keyed operator state | `internal/dataflow/{join,aggregate,distinct,cdc}.go` | A key per stateful row. The unit of partitioning. |
| Canonical row bytes | `row/row.go:49`, `Row.Encoding()` | A stable hash input and a wire format in one. |
| Binary state codec | `internal/dataflow/state.go` | Rows already encode and decode without copying. |
| Per-node incremental checkpoints | `engine/state.go`, manifest version 2 | A manifest listing per-node files. The spine replaces the file list, not the idea. |
| Epoch protocol | `engine/checkpoint.go`, `engine/runner.go:execute` | `PutIfAbsent` everywhere. Already fencing-safe. |
| Table log | `table/log.go`, `table/writer.go` | Optimistic versions, per-writer-per-epoch idempotency, opaque data-file paths. |
| `storage.Bucket` | `storage/storage.go` | List, Open, Stat, Put, **PutIfAbsent**, Delete. No compare-and-swap. |
| Sync groups | `storage/sync.go`, ADR-0011 | Ordered and deferred writes, one device flush per epoch. |
| Parallel parts inside operators | `internal/dataflow/chunks.go`, `forks[F]` | A built mechanism for making N independent copies of a node's row functions. Reusable per partition. |
| File source offsets | `source/files/files.go:565` | An offset is a sorted list of `{key, size, etag}`. A deterministic subset of it is a valid read assignment. |
| Source backlog | `source/files/files.go:187` `Backlog` | The autoscaler's input signal, already present. |

Two gaps that matter:

- **`storage.Bucket` has no compare-and-swap.** Only `PutIfAbsent`
  **[measured: `storage/storage.go`]**. The S3 backend uses
  `If-None-Match: *` **[measured: `storage/s3/bucket.go:109`]**. Leases are
  designed around this in §5.
- **`row.Row.Hash` takes a `maphash.Seed`** **[measured: `row/row.go:202`]**,
  and `maphash` seeds are random per process. It cannot route keys across
  machines. The survey flagged this as a trap; §6 fixes it by adding a
  separate, clearly named function rather than changing this one.

---

## 3. The four phases

Each phase ships on its own, is useful on its own, and ends in a check that
can be run. The order is chosen so that the data shapes decided in phase 0
are the ones phases 1 to 3 need. We do not build a throwaway shape and
migrate it later.

```mermaid
flowchart LR
    P0["Phase 0<br/>spine state store<br/>state > RAM, 1 machine"]
    P1["Phase 1<br/>partitions + key groups<br/>1 machine, N partitions"]
    P2["Phase 2<br/>orchestrator + workers<br/>N machines"]
    P3["Phase 3<br/>autoscale + ADLS/GCS"]
    P0 --> P1 --> P2 --> P3
    P0 -. "decide here:<br/>runs sorted by (key group, key)" .-> P2
```

---

## Phase 0 — State larger than RAM, on one machine

**What ships.** Operator state that lives on local disk, in sorted
immutable run files, with a bounded in-memory part. The run files *are* the
checkpoint: no separate snapshot is written or uploaded. A pipeline whose
join index is ten times the machine's RAM runs.

Call it the **spine**, after the DBSP term. Feldera and Differential
Dataflow both use this design for the same reason **[guess, from their
published designs; not re-read this session]**.

### Why this and not a key-value store

A DBSP trace is already an LSM tree whose merge function is Z-set addition
**[inferred]**: merging two sorted runs means adding the weights of equal
`(key, row)` pairs and dropping the pairs whose weight reaches zero. That
is `zset` consolidation, which we already have. A general KV store makes us
encode that onto its key model and then write the checkpoint upload
around it anyway. The survey reached the same conclusion and named `bbolt`
as the only acceptable fallback **[measured: survey §2.1]**.

### Data shapes

**Run file.** One immutable file. Entries sorted by `(keyGroup, key,
rowEncoding)`.

```
header   magic "STRN", format version (1), key codec id, row codec id,
         key-group range [lo, hi], entry count, block count
blocks   each ~64 KiB, optionally compressed (none | s2 | zstd):
           repeated: uvarint keyLen, key bytes,
                     uvarint rowLen, row bytes,
                     varint weight
index    one entry per block: first (keyGroup, key), file offset, length
footer   index offset, index length, crc32c of the index, magic
```

The key-group range in the header is the decision that makes phase 2
possible without a format change. A run covers a contiguous range of key
groups. Moving a key group between machines is a bounded range read of each
run that covers it, not a rewrite. **Decide this in phase 0 even though
phase 0 has one machine and one range.**

**Level manifest, per node.** Replaces the per-node file list in
`engine/state.go`.

```json
{"id": 7, "label": "join", "table": "silver", "seq": 0,
 "levels": [
   {"level": 0, "runs": [{"epoch": 41, "lo": 0, "hi": 4095, "bytes": 12043, "entries": 310}]},
   {"level": 1, "runs": [{"epoch": 38, "lo": 0, "hi": 4095, "bytes": 904112, "entries": 41022}]}
 ]}
```

**State manifest becomes version 3.** `nodeManifest` gains `Levels`;
`Files` stays for nodes that are not spine-backed and for every manifest
written before this change. A version-3 reader reads version 2
**[required by AGENTS.md rule 11]**.

**In-memory part.** Per node, a write buffer of the keys the current epoch
touched, bounded by a byte budget. The buffer is a sorted slice built once
per epoch, not a tree: an epoch's touched keys are already collected in
input order (`keyOrder[K]`, `dirtyKeys[K]` **[measured: `bag.go:157`,
`cdc.go:278`]**), so sorting them at checkpoint time is one sort of the
epoch's size, not of the state's.

**Read path.** A point lookup reads the write buffer, then each level
newest first, through a block cache with a byte budget. A range scan is a
merge of the per-level iterators.

### What changes in the existing packages

- **`internal/dataflow`** (new file, `spine.go`, plus edits to the four
  keyed operators). The operators stop holding a Go map directly and hold a
  small interface instead:
  `Get(key) (bag, bool)`, `Put(key, bag)`, `Scan(lo, hi) iter.Seq2`. Two
  implementations: the existing map (default, unchanged behaviour) and the
  spine. `bag[T]` keeps its current shape in memory **[measured:
  `bag.go:18`]**; only where it lives changes.
- **`engine/state.go`.** `saveState` learns a third case next to "keep" and
  "delta": "flush" — ask the node for its new level-0 run, write it,
  list it in the manifest. `loadState` learns to open a manifest's runs
  instead of concatenating blobs.
- **New `internal/spine`** package for the run writer, reader, merger,
  level policy and block cache. It is internal, so it is not a
  compatibility surface (ADR-0013).
- **`engine`** gains a configuration knob: a memory budget per pipeline, and
  a local scratch directory. Default: in-memory, exactly as today. The
  spine is opt-in in phase 0 and becomes the default only after it is as
  fast as the map on a state that fits in RAM, measured.
- **Untouched:** `zset`, `row`, `plan`, `internal/sql`, `typed`, `format`,
  `table`, `storage`, `config`, `server`, `observe`, `schedule`, the whole
  user-facing API.

### Exactly-once and crash safety

Unchanged, and for a good reason: a run file is immutable and is named by
the epoch that wrote it, exactly like today's node files
**[measured: `engine/state.go:74` `nodeKey`]**. The existing argument
carries over word for word:

1. Runs are written as **deferred** writes of the epoch's sync group.
2. The state manifest is a deferred write.
3. The commit record is the ordered write that makes the epoch done.

A crash before the manifest leaves runs that no manifest names; the replay
of the epoch writes them again, and the existing `pruneState` deletes files
no kept manifest points to **[measured: `engine/state.go:396`]**. A crash
after the manifest but before the commit replays from the previous
manifest, whose runs are untouched because runs are never modified in
place. Compaction writes a new run and the *next* manifest stops naming the
old ones; the old ones are deleted only by prune, after the manifest that
drops them is committed.

The one new rule: **compaction must not delete a run that any kept manifest
names.** That is the same liveness computation `pruneState` already does.

### Output independent of cores

Three things to hold.

1. **Compaction never changes content.** Merging is Z-set addition. A
   property test must assert it: random runs, merge them, compare the
   integrated result with a map built from the same input.
2. **Compaction must not be observable in the output.** Whether a key's rows
   come from one run or four cannot change what an operator emits. This is
   true if the operator reads a key's bag as a whole, which all four do
   today **[measured]**.
3. **Row order inside a bag changes once.** Today a bag keeps insertion
   order, and its documentation says so **[measured: `bag.go:16`]**. A
   spine-backed bag is in `(key, row encoding)` order. The Z-set *content*
   is identical; the order of rows inside one committed delta changes.

Point 3 is the honest cost of phase 0 and must not be buried. Table
contents are a sum of deltas and are order-independent, so a snapshot and
every query over it is unchanged. What changes is the byte layout of new
data files. Old data files are not rewritten. The check in §7 pins this
down: content equal, bytes allowed to differ only at the spine boundary,
and byte-identical at any `GOMAXPROCS` on either side.

### Old checkpoints still load

- Manifest version 2 (today's `Files` list) loads into the map-backed
  store, as now.
- The pre-manifest `state/<epoch>.gob` path already converts on first start
  **[measured: `engine/state.go:232`]**. Unchanged.
- Switching a running pipeline to the spine: load from the version-2
  manifest into memory, then write the whole state as one level-1 run at
  the next checkpoint. One expensive epoch, once. Switching back is the
  same in reverse.

### Dependencies

**None required.** Optionally `github.com/klauspost/compress` for s2 on hot
runs and zstd on cold ones: 1 line in `go.mod`, 1 module in `go list -m
all`, no cgo, BSD-3 with Apache-2.0 and MIT sections **[measured: survey
§2.3 and §5]**. It is used by `internal/spine` only, which is at the edge
by ADR-0015's rule 4 — though `internal/spine` is reached from the
dataflow, so the owner should be asked whether that counts as "the core".
If it does, phase 0 ships with `compress/flate` or no compression and loses
some ratio. My reading: it counts as the core, so **ship phase 0 with no
module and raise compression separately** **[guess]**.

### The check

Phase 0 is done when all of these pass:

| # | Check | Pass |
|---|---|---|
| 0.1 | A join pipeline whose state is 4× the configured memory budget runs to completion | completes; peak RSS ≤ budget + 25% |
| 0.2 | The same pipeline, map-backed and spine-backed | identical integrated table contents |
| 0.3 | `go test -race ./...`, including every crash hook point, with the spine on | pass |
| 0.4 | Operator property tests against the reference evaluator, spine on | pass |
| 0.5 | `bench/determinism_test.go` at `GOMAXPROCS` 1 and N, spine on | byte-identical |
| 0.6 | A checkpoint written by today's binary, opened by the new one | loads, pipeline continues |
| 0.7 | `go run ./bench/cmd/report`, spine on, state fits in RAM | no more than 20% slower than map-backed, or the limiting cost is named |

0.7 is the gate that decides whether the spine becomes the default.

---

## Phase 1 — Partitioned execution on one machine

**What ships.** One process, P partitions. Each keyed operator runs as P
independent instances. An exchange node routes rows to the partition that
owns their key group. Stateful operators use every core, which today they
do not: `Graph.Exec` runs independent *nodes* in parallel **[measured:
`graph.go:167`]**, and joins split a *probe* into parts **[measured:
`join.go:90`]**, but a join's index update runs on one goroutine.

### Data shapes

- **`KeyGroup uint16`.** The number of key groups `G` is fixed when a
  pipeline is created, default 4096, recorded in the checkpoint and never
  changed afterwards. Changing it needs a full refresh.
- **Assignment.** Partition `p` of `P` owns key groups
  `[p·G/P, (p+1)·G/P)`. Contiguous ranges, Flink's scheme. A key group
  belongs to exactly one partition.
- **Exchange output.** In one process this is `P` slices of
  `zset.Batch[T]`, nothing more. No encoding happens in phase 1. The wire
  format is phase 2's problem, and keeping it out of phase 1 is deliberate.
- **State manifest version 4.** Each node entry gains `Partition`. Node
  files and runs are keyed by `(epoch, node, partition)`. A version-2 or
  version-3 manifest is read as `P = 1`.

### What changes

- **`internal/dataflow`.** A `Keyed` interface on the four keyed node
  types: `KeyGroup(row any) uint16`. A new `ExchangeNode` that takes one
  input batch and produces `P` batches. `Graph` learns per-node partition
  counts; `Graph.Exec` schedules `P` sub-tasks per keyed node instead of
  one. The existing `forks[F]` mechanism **[measured: `chunks.go:69`]**
  already makes N independent copies of a node's row functions — it is
  exactly what P operator instances need, and it already carries the rule
  that copies must give the same answers.
- **`plan`.** The compiler must hand each keyed operator a key function
  that yields canonical bytes, not just a comparable Go value. For dynamic
  rows the key is a `row.Row` and `Encoding()` is already canonical
  **[measured]**. For typed pipelines the key is an arbitrary comparable Go
  type with no stable byte form, so **typed pipelines are not partitioned**.
  They keep `P = 1` and work exactly as today. This limit should be stated
  in the typed package's docs, not worked around.
- **`row`.** Add `func (r Row) PartitionKey() uint64`, FNV-1a 64 over
  `r.enc`, documented as stable across processes, builds and architectures.
  Leave `Hash(maphash.Seed)` alone and add a doc line saying it is for
  in-process maps only and must never be used for routing. This is the
  survey's recommendation **[measured: survey §2.6]**.
- **`engine`.** `engine.Partitions(n)` option, default 1. The runner builds
  P instances and merges their outputs.
- **Untouched:** `storage`, `table`, `format`, `config`, `server`,
  `observe`, `schedule`, `internal/sql`, the user-facing API except the one
  new option.

### Exactly-once and crash safety

Still one process, one offset log, one commit record, one sync group. The
only change is that the state manifest has P times as many entries. Every
crash hook point in `engine/runner.go` is unchanged **[measured:
`hookPoint` values at `runner.go:69`]**. The crash tests must be run at
`P = 4` as well as `P = 1`; that is a test-matrix change, not a protocol
change.

### Output independent of cores and partitions

This is where phase 1 is hard, and where the repo rule needs extending.

AGENTS.md rule 10 says output must not depend on the number of cores. With
partitions there is a second axis. A keyed operator's output is now the
concatenation of P partition outputs, so if P changes, the row order inside
a committed delta changes, even though its content does not.

The rule should become: **output must not depend on the number of cores,
partitions or nodes.** To honor it, each committed delta gets one canonical
order: sort by `(keyGroup, rowEncoding)`.

The cost of that sort is the reason to do phase 0 first. A spine-backed
operator emits its partition's changes already in `(keyGroup, key,
rowEncoding)` order, so the table writer does a P-way merge of P sorted
streams instead of a sort. A P-way merge of an epoch's delta is linear in
the delta with a `log P` factor **[inferred]**, and the data file is already
encoded in parts of 4096 changes taken in order **[measured:
ARCHITECTURE "Commit outputs"]**, so the merge slots into the existing
shape.

For a map-backed operator the merge becomes a real sort of the delta. That
cost must be measured before phase 1 is declared done. If it is too high,
the fallback is to declare the rule as "content independent of P, bytes
independent of cores at fixed P" — but that is a weakening of a repo rule
and needs the owner's decision, not mine.

### Old checkpoints still load

A version-2 or version-3 manifest loads as `P = 1`. Going from `P = 1` to
`P = 4` without a full refresh means splitting each node's state by key
group. With the spine this is a range read per new partition, with no
rewrite of the runs **[inferred, from the run header's key-group range]**.
Without the spine it means loading the whole node into memory and
redistributing, which is what Flink does and which is only acceptable while
state fits in RAM. So: **repartitioning a map-backed pipeline requires that
its state fits in memory; repartitioning a spine-backed pipeline does not.**

### Dependencies

None.

### The check

| # | Check | Pass |
|---|---|---|
| 1.1 | The bench suite at `P` = 1, 2, 4, 8 | byte-identical table data files at every P |
| 1.2 | The same, at `GOMAXPROCS` 1 and N for each P | byte-identical |
| 1.3 | Crash hook tests at `P = 4` | pass |
| 1.4 | A pipeline checkpointed at `P = 1`, restarted at `P = 4`, then at `P = 2` | same contents as an unbroken `P = 1` run over the same input |
| 1.5 | `go run ./bench/cmd/report` with a large join, `P = 8` vs `P = 1` | speedup stated with its limiting cost named, per AGENTS.md rule 12 |
| 1.6 | `PartitionKey` on 10k random rows, computed in two processes and on two `GOARCH` | identical |

1.5 is the gate for phases 2 and 3: if partitioning on one machine does not
scale with cores, it will not scale with machines.

---

## Phase 2 — Multi-node: one headless orchestrator, N workers

**What ships.** One orchestrator process with no operator state, and 1 to
hundreds of worker processes that each own a range of key groups. Workers
exchange rows over HTTP/2 without TLS (h2c) from the standard library.
Leadership is a lease on object storage.

```mermaid
flowchart TB
    OS[("Object storage<br/>offsets · commits · assignments<br/>lease terms · table logs · runs")]
    O["Orchestrator (headless)<br/>plans epochs, assigns key groups,<br/>writes the commit record"]
    W1["Worker 1<br/>key groups 0–1023"]
    W2["Worker 2<br/>key groups 1024–2047"]
    W3["Worker N<br/>…"]
    O <--> OS
    W1 <--> OS
    W2 <--> OS
    W3 <--> OS
    O -- "control: JSON over HTTP" --> W1 & W2 & W3
    W1 <-. "exchange: h2c streams" .-> W2
    W2 <-. .-> W3
```

### Roles

**Orchestrator.** Holds no operator state. Per epoch it: asks sources for
`Latest`, writes `offsets/<epoch>.json` with `PutIfAbsent` exactly as today
**[measured: `runner.go:plan`]**, writes `assignments/<epoch>.json`,
tells workers to run the epoch, waits for every worker to report its data
files, writes one table log entry per table naming all of them, then writes
`commits/<epoch>.json`. Standbys idle, watching the lease.

**Worker.** Owns a set of key groups for a set of pipelines. Holds their
spine runs on local disk, backed by object storage. Reads its assigned
share of each source, runs the graph for its key groups, sends and receives
exchange batches, writes its data files, writes its runs, reports.

### Data shapes

**Lease, without a compare-and-swap.** `storage.Bucket` has only
`PutIfAbsent` **[measured]**. Rather than widen a public interface
(ADR-0013), the lease is a sequence of claimed terms:

```
control/terms/00000000000000000019.json   {"holder":"orch-a3f","at":"…","ttl_ms":15000}
```

Acquire = `PutIfAbsent` on term `T+1`, where `T` is the highest term that
exists. Renew = claim `T+1` again before the TTL expires. The holder of the
highest term is the leader. Term numbers are the fencing token. This works
on every backend the repo has today — local disk, memory and S3 — with no
new storage method and no new tests of storage semantics **[inferred from
`storage/storage.go` PutIfAbsent contract]**.

**Fencing is already in the code.** Two orchestrators cannot both finish an
epoch: `writeOffsets` returns the *stored* plan when the key exists
**[measured: `engine/checkpoint.go:155`]**, and `writeCommit` treats
`ErrExists` as success **[measured: `engine/checkpoint.go:192`]**. The
loser adopts the winner's plan. This is the strongest single argument that
multi-node is cheap here.

**Assignment record,** written with `PutIfAbsent` before the epoch's
offsets, so the epoch's plan and its assignment are fixed together:

```json
{"epoch": 42, "term": 19, "groups": 4096,
 "workers": [{"id":"w-7","url":"http://10.0.3.4:7777","lo":0,"hi":2047},
             {"id":"w-9","url":"http://10.0.3.9:7777","lo":2048,"hi":4095}],
 "sources": {"orders": [{"worker":"w-7","files":[0,2,4]},{"worker":"w-9","files":[1,3]}]}}
```

Source splitting is by index into the sorted file list of the epoch's `to`
offset. The file source's offset is a list sorted by key **[measured:
`source/files/files.go:579`]**, so indices are a deterministic, replayable
way to name a worker's share. No change to the offset format.

**Exchange frame.** One h2c POST per `(producer, consumer, epoch, nodeID)`:

```
header   magic, version, epoch, nodeID, producerPartition, consumerPartition
blocks   repeated: uvarint seq, uvarint count, uvarint byteLen,
                   [compression byte], payload, crc32c
         payload = repeated (uvarint rowLen, row bytes, varint weight)
trailer  seq count, "end"
```

Identical in shape to the spine's block, on purpose: one encoder, one
decoder, two users.

**Table data file names** become `data/e<epoch>-p<partition>-<txn>.jsonl`.
Today they are `data/<expected version>-<txn>.jsonl`, chosen before the
version is claimed and kept across retries **[measured:
`table/writer.go:289`]**, so the number in the name is already not
authoritative. `AddFile.Path` is an opaque key **[measured:
`table/log.go:39`]**, so this is a non-breaking change: old commits name
old paths and readers open what the log says.

### What changes

- **New `engine/cluster`** (internal): lease and term management, worker
  membership by heartbeat, assignment records, and the control-plane HTTP
  handlers. JSON over `net/http`, in the style of `server/`.
- **New `internal/exchange`**: the h2c producer and consumer, framing,
  retry and dedupe. Standard library only: `http.Protocols` with
  `SetUnencryptedHTTP2(true)` gives h2c on both sides with zero modules
  **[measured: survey §2.5]**.
- **`engine/runner.go` must be split first.** It is 1201 lines and is the
  hardest file in the repo **[measured]**. The orchestrator needs its
  planning half and the worker needs its executing half. Splitting it into
  a planner and an executor is a prerequisite of phase 2, not a nicety.
- **`table`**: the writer gains a mode that writes data files and returns
  their `AddFile` records without claiming a version, plus a commit call
  that claims one version naming many files. The log format does not change.
- **`cmd/stream` / `internal/cli`**: `stream serve --role orchestrator|worker|single`.
  Default `single`, which is today's behaviour.
- **Untouched:** `zset`, `row`, `plan`, `internal/sql`, `typed`, `format`,
  `source/files`, `storage`, `config`, `server/ui`, `observe`.

### Exactly-once and crash safety

The protocol is the existing one, with one addition.

1. Orchestrator claims term `T`. Writes `assignments/E`, then `offsets/E`,
   both `PutIfAbsent`. A stale orchestrator loses both races or adopts the
   stored records.
2. Workers read `assignments/E` and `offsets/E`, read their share, run,
   exchange, and write their data files and runs (deferred writes).
3. Each worker reports `{epoch, table, files, rows}` to the orchestrator
   and makes its writes durable before reporting.
4. The orchestrator writes **one** table log entry per table, naming every
   worker's files, with `PutIfAbsent` on the version. One version per epoch
   per table, as today. A reader never sees a partial epoch.
5. The orchestrator writes `state/E.json`, the manifest naming every
   worker's runs, then `commits/E.json`.

**Worker crash.** Its in-memory work for epoch E is lost. Its runs for
epochs ≤ E-1 are in object storage. The orchestrator reassigns its key
groups in `assignments/E'` for a fresh epoch number `E'`, and replays from
the last commit. The new owner loads those key groups by range-reading the
runs the last committed manifest names. This is the reason the run header
carries a key-group range, decided in phase 0.

**Orchestrator crash.** A standby claims term `T+1`. It reads the latest
commit, finds `offsets/E+1` without `commits/E+1`, and replays epoch E+1
with exactly those offsets — the existing recovery path **[measured:
`engine/doc.go`, "Recovery"]**. Table commits already skip an epoch a
writer committed.

**Split brain.** Two orchestrators, both believing they lead. Both plan
epoch E+1; one wins `offsets/E+1` and the other adopts it. Both may tell
workers to run. Workers accept instructions only for the highest term they
have seen, and reject a lower term. Even if a worker obeyed both, table
commits are idempotent by `(writer, epoch)` and the version claim is
`PutIfAbsent`, so at most one commit lands **[measured]**.

**The genuinely new failure.** A worker that is slow rather than dead, and
whose writes land *after* the orchestrator reassigned its key groups.
Fencing must therefore reach the data files: a worker stamps every report
with the term it ran under, and the orchestrator refuses a report from a
term below the current one. Orphan data files are never named by any log
entry, so they are invisible; a vacuum deletes them. This has to be a crash
test, not a comment.

### Output independent of cores, partitions and nodes

The number of workers does not appear anywhere in the computation:

- Key groups are fixed at `G`, not at `P` or `N` **[by design]**.
- A row's key group is `fnv1a64(canonical key bytes) mod G`, independent of
  everything else.
- Each table's committed delta is in `(keyGroup, rowEncoding)` order, from
  phase 1.
- Which worker holds a key group affects where the work happens, never what
  it produces.

The check is the same shape as phase 1's: run the same input on 1, 2 and 7
workers and compare data file bytes.

### Old checkpoints still load

A single-node checkpoint is a cluster checkpoint with one worker owning all
key groups. The manifest from phase 1 already carries partitions; phase 2
adds no manifest version. A cluster checkpoint read by a single-node binary
works if `G` and the total partition count are unchanged — which is the
same constraint as phase 1's repartitioning.

### Dependencies

None. `net/http` h2c, `hash/fnv`, `encoding/json`, `crypto/tls` if TLS is
wanted, and our own framing **[measured: survey §2.5, §2.6, §2.7]**.

### The check

| # | Check | Pass |
|---|---|---|
| 2.1 | The bench medallion on 1, 2 and 7 workers (one machine, separate processes) | byte-identical data files |
| 2.2 | Kill a worker mid-epoch, repeatedly, under load | pipeline recovers; final contents equal an uninterrupted run |
| 2.3 | Kill the orchestrator mid-epoch at each hook point | same |
| 2.4 | Two orchestrators forced to race for 1000 epochs | no epoch has two commit records; no table has two versions for one epoch |
| 2.5 | A worker paused for longer than its lease, then resumed, reporting late | its late report is refused; contents unaffected |
| 2.6 | Scaling 2 → 7 → 3 workers mid-stream | contents equal an unbroken 2-worker run |
| 2.7 | Shuffle throughput and epoch latency on a real network | stated with the limiting cost named |

---

## Phase 3 — Autoscaling, and ADLS and GCS

**What ships.** The orchestrator decides how many workers it wants and asks
for them. Two new storage backends.

### Autoscaling

**Signal.** Sources already report backlog: `Backlog(ctx, from) (files,
bytes, error)` **[measured: `source/files/files.go:187`,
`table/source.go:135`]**. Combine with epoch wall time against the
trigger interval.

**Policy.** Desired workers = `clamp(ceil(backlogBytes / bytesPerWorkerTarget), min, max)`,
with a scale-up cooldown and a longer scale-down cooldown, both
configurable. Scale down must prefer removing the worker whose key groups
are cheapest to move, measured by run bytes.

**Action,** in this order of preference:

1. A webhook: `POST {"pipeline":"…","workers":N}` to a configured URL.
   About 100 lines **[guess, survey §2.8]**. Works with KEDA, with the
   cluster autoscaler, or with a shell script.
2. A hand-written Kubernetes call: read
   `/var/run/secrets/kubernetes.io/serviceaccount/{token,ca.crt}`, then
   `PATCH /apis/apps/v1/namespaces/{ns}/statefulsets/{name}/scale` with
   `encoding/json`. About 200 lines **[guess, survey §2.8]**.
3. Cloud VM APIs later, one signed call each.

**Never `k8s.io/client-go`**: 46 modules in `go.mod` and a 38 MB binary
**[measured: survey §2.8]**.

**Rescaling is an epoch boundary event.** The orchestrator writes the new
assignment for epoch `E+1` before its offsets. A worker that gains key
groups loads them from object storage. A worker that loses them flushes its
spine for those groups first and reports done. Until it does, the epoch
does not start. This makes rescaling slow and safe rather than fast and
racy, which is the right trade for a system whose first rule is
exactly-once.

### ADLS Gen2 and GCS

Written in-house behind `storage.Bucket`, as the survey recommends
**[measured: survey §2.4]**. The reason is not purity: the Azure SDK's
`azblob` links Apache Arrow through `container` → `internal/arrow`, and the
official GCS client links gRPC, nine OpenTelemetry modules and Envoy's
control plane **[measured: survey §2.4]**.

- **ADLS / Azure Blob.** Put Blob, Put Block plus Put Block List for large
  objects, Get with Range, List Blobs, Delete, and `If-None-Match: *` for
  `PutIfAbsent`. SharedKey signing is an HMAC-SHA256 over a canonical
  string, the same shape as `storage/s3/sign.go`, which is 189 lines
  **[measured: survey §2.4]**. Plus OAuth: client credentials, IMDS managed
  identity, and the workload-identity federated token file. About
  1,000–1,300 lines **[guess, survey]**.
- **GCS.** The JSON API with `ifGenerationMatch=0` for `PutIfAbsent`. Auth
  by service-account JWT (RS256 with `crypto/rsa`) or the GCE metadata
  server. About 800–1,000 lines **[guess, survey]**. Try the XML API with
  SigV4 HMAC keys first: the existing S3 client may cover GCS with almost
  no new code **[guess, survey §2.4, explicitly unverified — prototype it]**.

Both reuse the existing `storage/storagetest` suite, which is the real
reason this is affordable **[measured: the suite exists and the S3 backend
passes it]**.

### Dependencies

None.

### The check

| # | Check | Pass |
|---|---|---|
| 3.1 | `storagetest` against a real ADLS account and a real GCS bucket | pass, including the `PutIfAbsent` concurrency cases |
| 3.2 | An end-to-end pipeline reading ADLS and checkpointing to ADLS | contents equal the same pipeline on local disk |
| 3.3 | A synthetic load that triples, then collapses | worker count follows within the cooldown; contents equal a fixed-size run |
| 3.4 | Autoscaler with the k8s backend, scaling 1 → 20 → 1 | no epoch lost, no duplicate output |
| 3.5 | `CGO_ENABLED=0 go build ./...` on windows/amd64, linux/amd64, linux/arm64, darwin/arm64 | pass, per ADR-0015 |

---

## 4. Key routing

### The hash

`fnv1a64` from `hash/fnv`, over the key's canonical byte encoding. For
dynamic rows that is `row.Row.Encoding()`, which already exists and is
already the identity of the row **[measured: `row/row.go:205`]**.

Stable by specification, in the standard library, no module. Measured at
about 30 ns for a 64-byte key on the owner's machine **[measured: survey
§2.6]**, so a million-row epoch spends about 30 ms hashing. The same rows
then cross a network at perhaps 1 GB/s, about 64 ms for 64 MB. Hashing is
not the limit **[measured reasoning, survey §2.6]**. If a profile later says
otherwise, a hand-written XXH64 is about 150 lines against a published spec
with test vectors, and still no module.

**Never `hash/maphash`.** `row.Row.Hash` takes a `maphash.Seed`
**[measured]**, seeds are random per process, and there is no way to
construct one from bytes. Phase 1 adds `row.Row.PartitionKey() uint64` with
a name that says what it is for, and a doc line on `Hash` saying it is
in-process only.

### Key groups

```
keyGroup = fnv1a64(keyEncoding) % G          G fixed per pipeline, default 4096
partition = keyGroup * P / G                 contiguous ranges
```

`G` is recorded in the checkpoint and cannot change without a full refresh.
`P` can change between epochs.

Why a fixed `G` rather than hashing straight to `P`: hashing to `P` means
every key moves when `P` changes. With key groups, moving from `P` to `P'`
moves only the groups whose range boundary shifted, and every group moves as
a unit with its state **[inferred; this is Flink's reason too]**.

Why 4096: it bounds the per-group bookkeeping while allowing up to 4096
workers. The cost is that `P` should divide into `G` reasonably evenly;
with `G = 4096` and `P = 100`, groups per partition are 40 or 41, so the
worst-case imbalance from group counts alone is about 2.5% **[inferred]**.
Imbalance from skewed keys is a different and much larger problem, noted in
§6.

### Rescaling moves key groups

`P → P'` changes each partition's range. For each key group that changes
owner:

1. The losing worker stops at the epoch boundary and flushes that group's
   write buffer into a run.
2. The gaining worker reads, from each run the last committed manifest
   names whose range overlaps the group, the sub-range for that group. A
   run is sorted by `(keyGroup, key)` and carries a block index, so this is
   a bounded read, not a full scan **[inferred, by construction]**.
3. The gaining worker writes those entries as its own level-0 run and
   lists it in the next manifest.
4. The old runs stay until no kept manifest names them.

Nothing is rewritten in place and nothing is deleted before its manifest is
superseded, so a crash at any point in a rescale replays from the last
committed manifest. **The run must be ordered by key group before key.**
That single ordering decision, made in phase 0, is what makes rescaling a
read instead of a rebuild.

---

## 5. The prototypes to build next

Build these before any phase. Each answers one question that the plan
cannot answer by reading. Each has a check that passes or fails.

### P1. The disk-backed spine (required, biggest)

Build the run writer, reader, merger and level policy over
`(keyGroup, key, rowEncoding, weight)`, standalone, with no engine
integration.

| Check | Pass |
|---|---|
| Correctness | Feed 50M random changes with retractions. A full scan of the merged spine equals a `map[key]bag` built from the same input. |
| Memory | Same run with a 200 MiB budget. Peak RSS ≤ 400 MiB. |
| Write throughput | Flush and merge throughput in MB/s, stated with the limiting cost named (AGENTS.md rule 12). |
| Point lookup | p50 and p99 for a random key against a 20 GiB spine, cold and warm cache. |
| Range read | Reading one key group's sub-range out of a 20 GiB spine costs time proportional to that group's share, not to the spine. |
| Crash | Kill the process at 20 random points during writes and merges. Loading from the last manifest always succeeds, and gives the state of the last completed epoch. |
| GC | `GODEBUG=gctrace=1` over a 20 GiB spine. GC pause and CPU share stated. This is the Go-specific risk; see §6. |

**Fail condition that changes the plan:** if GC CPU share exceeds about 15%
on a 20 GiB spine despite a pointer-free run format, the "write it
ourselves" recommendation needs revisiting and `bbolt` (2 linked modules,
MIT, mmap, no cgo **[measured: survey §2.1]**) becomes the serious
alternative, at the price of a worse write path.

### P2. The key-group exchange (required)

Two processes on one machine. Producer sends 1M changes over h2c; consumer
receives, routed by key group.

| Check | Pass |
|---|---|
| Correctness | The consumer's integrated Z-set equals the producer's for the groups it owns. |
| Routing | Every row the consumer received belongs to a group it owns. No row is lost or duplicated across consumers. |
| Throughput | Rows/s and MB/s over loopback and, separately, over a real link, with the limiting cost named. |
| Backpressure | A consumer that stalls does not make the producer allocate without bound. HTTP/2 per-stream flow control is doing the work; prove it with a stalled reader and a flat RSS. |
| Replay | Kill the consumer mid-stream, replay the epoch, compare. Identical. |
| Retry | Deliver every frame twice. The consumer dedupes by `(epoch, node, producer, seq)`. Identical. |

### P3. Stable routing (cheap, do it first)

| Check | Pass |
|---|---|
| Cross-process | `PartitionKey` over 10k rows, in two processes, equal. |
| Cross-arch | The same on `linux/amd64` and `linux/arm64`. Equal. |
| Across P | `keyGroup * P / G` assigns every group to exactly one partition for `P` = 1…256, and the ranges are contiguous. |

### P4. Spine-backed join end to end (phase 0's exit)

Wire the spine into `JoinNode` only. Run the bench medallion with a join
state larger than the budget. This is check 0.1 to 0.7 of phase 0.

### P5. Lease and fencing (small, cheap, high value)

Two orchestrator processes racing against `mem://`, local disk and a real
S3 bucket, for 1000 epochs, with random pauses.

| Check | Pass |
|---|---|
| Single commit | No epoch has two commit records. |
| Single version | No table has two versions for one epoch. |
| Progress | The surviving orchestrator always continues within one TTL. |

### P6. GCS via the existing S3 client (tiny, do it before writing a GCS client)

Point `storage/s3` at `storage.googleapis.com` with HMAC credentials and
run `storagetest`. The survey calls this unverified **[measured: survey
§2.4]**. If it passes, phase 3's GCS work is nearly free. If it fails on
`PutIfAbsent`, we write the JSON client.

---

## 6. Risks, and where we would be worse

### Go's garbage collector with large heaps

**The risk is real and it is the main one.** Go's collector is
non-generational, non-compacting, and scans live pointers. A 100 GiB live
heap made of `map[K]*bag` with a Go object per row would spend a large and
growing share of CPU in GC, and there is no way to opt out: ADR-0015 forbids
C, so there is no off-heap arena.

**Why this plan survives it.** The fix and the feature are the same thing.
A spine run is one large `[]byte` with no Go pointers inside it, so the
collector scans a handful of slice headers however many rows the run holds.
The repo already does exactly this in the state codec: `newStateReader`
holds the whole state as one string and the rows it returns share that
memory, and `getIndex` carves bags out of large slabs rather than
allocating each **[measured: `internal/dataflow/state.go`]**. Whoever wrote
that already understood the problem. The spine takes it further by keeping
the bytes on disk and mapping only the blocks in use.

**What must be true:** no per-row Go object in the resident path, a block
cache with a byte budget rather than a count, and `GOMEMLIMIT` set per
worker. The perf plan already records that the GC goal of about 2× the live
heap is what kept AUTO CDC above its 500 MiB target **[measured: perf plan
§5.2, 507 MiB]**, so this is a known, present effect, not a theoretical one.

**[guess]** With a pointer-free run format, GC CPU share should stay in
single digits at tens of GiB. Prototype P1 measures it, and the plan has a
named fail condition.

### Serialization

**Lower risk than in any JVM engine.** Rows are already a canonical byte
string **[measured]**. A shuffle frame is a length prefix, a memcpy and a
varint. There is no object graph to walk and no reflection in the hot path.

**Where it still bites:** typed pipelines. Their state and rows use
`encoding/gob` **[measured: `internal/dataflow/state.go` comments,
`Node.Snapshot` docs]**, which is self-describing, slow and not stable
enough to hash. That is why phase 1 excludes typed pipelines from
partitioning. Accepting that limit is much cheaper than making arbitrary Go
structs stably byte-encodable.

### The shuffle network

**This is the cost that never goes away.** At 64-byte rows, one million
rows is about 64 MB on the wire. On 10 GbE that is roughly 50 ms at line
rate, and line rate is optimistic **[guess]**. The engine's current 1-row
update is 12 ms end to end **[measured]**. Any pipeline whose plan needs a
shuffle pays a network round trip plus the slowest worker, every epoch.

**Consequences for the design, which the phases already reflect:**

- Single-node, single-partition execution must keep costing exactly what it
  costs today. It is the default in every phase.
- The planner should avoid shuffles the way a SQL optimizer does:
  broadcast the small side of a join instead of shuffling both, and keep
  consecutive operators on the same key co-partitioned so one exchange
  serves a chain. Neither is in this plan's scope; both become necessary the
  moment phase 2 is real, and that is extra work not costed here.
- Micro-batch size becomes a tuning knob with a real latency/throughput
  trade, which single-node stream does not have today.

### Skew

Not in the brief, but it is the failure that distributed engines actually
hit. One hot key puts one key group, and so one worker, at 100% while the
rest idle. Key groups do not help: a key group is the unit of placement and
a single key cannot be split across workers.

Spark and Flink both ship mitigations (salting, adaptive skew join, local
pre-aggregation). We would have none. **[guess]** For aggregates, a
two-stage combine (per-partition partial aggregate, then a final one) is the
cheap 80% fix and should be scheduled with phase 2, not after it. For joins
there is no cheap fix.

### Where we would be worse than the alternatives

**Spark.** Worse: no whole-stage code generation, no cost-based optimizer,
no mature shuffle service, no dynamic partition pruning, a tiny fraction of
the connectors and file formats, no Python or SQL ecosystem. Better: true
incremental computation rather than recomputing a batch; a single static
binary with no JVM, no cluster manager and no tuning of twenty memory
fractions; exactly-once that is a short, readable protocol rather than a
set of sink-specific guarantees.

**Flink.** The closest comparison, because this plan copies its design on
purpose: key groups, keyed state backends, incremental checkpoints,
rescaling by moving key groups. Worse: no event time and no watermarks at
all yet — they are listed as later work **[measured: ARCHITECTURE "Later
phases"]** — no RocksDB-grade state backend, no savepoints or state
processor tooling, no unaligned checkpoints, far less operational
experience. Better: our checkpoint is the state, not a copy of it, so
checkpointing is nearly free; and the engine is small enough to read.

**Feldera.** The DBSP reference implementation, by the authors of the paper
this engine's model comes from. They have the same spine design, written in
Rust, with years of work on the incremental SQL compiler. **[guess]** We
would be worse at essentially everything in the engine itself. We would be
better only at being a Go library you embed in a Go program, which is a
real but narrow advantage.

**Differential Dataflow / Timely.** Arrangements and traces are what this
plan calls the spine; worker-per-core with exchange is what phase 1 and 2
are. Worse: no progress-tracking protocol, so we cannot do fine-grained
incremental iteration, and no iterative dataflow at all. Better: micro-batch
epochs are a far simpler thing to make exactly-once and to explain, and our
checkpoints survive a cluster restart without ceremony.

**Honest summary of competitive position [guess]:** this would not be a
better Spark or a better Flink, and it should not try to be. It would be a
small, embeddable, dependency-free Go engine that does incremental
maintenance correctly and scales to a cluster when it must. That is a real
niche. It is not the niche "replace Spark".

---

## 7. What this costs the current project

### What is untouched

`zset`, `plan`, `internal/sql`, `typed`, `format`, `config`,
`internal/sqlproject`, `internal/cli`, `server`, `server/ui`, `observe`,
`internal/metrics`, `schedule`, `examples`, and the whole user-facing API.
The Go API and the SQL front end do not change in any phase. A user who
writes `p.SQL(...)` and `stream run` sees nothing until they opt in.

`row` gains one method. `storage` gains two backends and no interface
change. `table` gains a multi-file commit path and no format change.

### What is disturbed

| Package | Phase | Change |
|---|---|---|
| `internal/dataflow` | 0, 1, 2 | Keyed operators get a state interface; a new exchange node; per-node partition counts. The most invasive change in the plan. |
| `engine` | 0, 1, 2, 3 | Manifest versions 3 and 4; `runner.go` split into a planner and an executor; a cluster package; a role flag. |
| `internal/spine` | 0 | New. |
| `internal/exchange` | 2 | New. |
| `storage/adls`, `storage/gcs` | 3 | New. |

**[guess]** 2.5–3.5k lines for the spine with tests (the survey's estimate,
which matches my own), 1.5–2k for partitioning, 2–3k for the cluster and
exchange, 2–2.5k for the two storage backends. Call it 8–11k lines across
all four phases, against 89k today **[measured: `wc -l` over `*.go`]**. The
`engine` and `internal/dataflow` packages roughly double.

### API churn

Close to zero. `engine.Partitions(n)`, a memory budget option, a scratch
directory option, and `stream serve --role`. Everything defaults to today's
behaviour.

### The real costs

1. **Test matrix.** Every crash test runs at `P = 1` and `P > 1`, and in
   phase 2 at `N > 1` as well. `make check` runs `-race` **[measured:
   AGENTS.md]**, which is already the slow part. CI time grows by a factor,
   and the owner has already noted that private-repo Windows minutes cost
   double and macOS ten times **[measured: handoff §8]**.
2. **`runner.go`.** 1201 lines, the hardest file in the repo, and phase 2
   requires splitting it. That refactor has to land clean before any
   cluster code, or the cluster code lands on top of a file nobody can
   review.
3. **Byte-identical output becomes harder to promise.** Today the promise is
   "any core count". It becomes "any core count, partition count and node
   count", and keeping it costs a canonical ordering on every committed
   delta. The spine makes that cheap; without the spine it is a sort per
   epoch.
4. **One irreversible format change, in phase 0.** Row order inside a
   committed delta changes when a pipeline moves to the spine. Content does
   not. This needs to be stated in the release notes, because it is exactly
   the kind of thing a user diffs.
5. **The operational surface triples.** Today, one process, one binary, one
   checkpoint directory. Phase 2 adds leases, terms, membership, assignment
   records, orphan data files, a vacuum, and a dashboard that must show all
   of it. The dashboard work is not costed in this plan.

### What would be devastating

Doing phases 2 and 3 before phase 1 has proved that partitioning scales on
one machine. If `P = 8` on one machine does not come close to 8× on
stateful work, nothing about adding machines will fix it, and the project
will have spent its complexity budget on a cluster that is slower than its
single node. **Check 1.5 is the gate. Treat it as one.**

---

## 8. Dependencies per phase, under ADR-0015

| Phase | Required | Optional | Modules added to `go.mod` |
|---|---|---|---|
| 0. Spine | none | `github.com/klauspost/compress` for s2/zstd on runs | 0, or 1 |
| 1. Partitions | none | none | 0 |
| 2. Multi-node | none | none | 0 |
| 3. Autoscale, ADLS, GCS | none | none | 0 |

**The whole distributed design costs at most one module** **[measured: the
survey's union, §3]**. `klauspost/compress` has zero dependencies of its
own, is cgo-free on all four targets, and is BSD-3 with Apache-2.0 and MIT
sections in its LICENSE, all of which must be cited in a notice
**[measured: survey §2.3 and §4.8]**.

**One open question for the owner.** ADR-0015 rule 4 says a module must be
used "at the edge ... not by the core (`zset`, `row`, `plan`, the dataflow
and the engine)". `internal/spine` is reached from the dataflow. I read
that as the core, so phase 0 should ship with no module and raise
compression as its own decision with its own sign-off **[guess, and the
owner decides]**.

**Explicitly refused, with reasons from the survey [measured]:**

- `cockroachdb/pebble` — compiles C when cgo is on (`DataDog/zstd`, 40 `.c`
  files). Fails ADR-0015 outright. 134 modules.
- Azure SDK `azblob` / `azdatalake` — links Apache Arrow through
  `container` → `internal/arrow`. 89–94 modules.
- `cloud.google.com/go/storage` — gRPC, nine OpenTelemetry modules, Envoy,
  SPIFFE, CEL. 105 modules, 50 MB binary.
- `k8s.io/client-go` — 46 `go.mod` lines, 38 MB binary.
- `google.golang.org/grpc` — fine technically (6 modules), but needs protoc
  codegen in the build and buys only polyglot clients we do not want.
- `hashicorp/raft` — MPL-2.0, 10 modules, and pointless: the commit log in
  object storage is already the source of truth.

**Later, outside this plan:** `parquet-go/parquet-go` for lake tables (10
modules), `twmb/franz-go` for Kafka (4), `jackc/pgx` plus `pglogrepl` for
Postgres CDC (6). All measured in the survey; none needed for distribution.

---

## 9. Recommendation

1. **Build the prototypes P3, P5 and P6 first.** They are small, they are
   cheap, and each one can invalidate a later assumption for almost no cost.
2. **Build P1, the spine prototype, with its GC measurement.** It is the
   single largest piece of new code in the plan and the one Go-specific
   risk. Measure before committing.
3. **Ship phase 0.** It removes the project's biggest stated limit and it
   touches nothing a user can see. If the project does only this, it has
   won.
4. **Ship phase 1, and treat check 1.5 as a go/no-go gate** for everything
   after it.
5. **Decide on phases 2 and 3 with phase 1's numbers in hand**, not now.
   They are correct as designed, they need no third-party module, and they
   are a lot of work for a payoff that only exists above a dataset size
   this project has not yet been asked to handle.

The thing worth protecting is that this engine is small, provably correct,
and dependency-free. Phases 0 and 1 make it bigger in capability without
giving any of that up. Phases 2 and 3 are where the trade becomes real.

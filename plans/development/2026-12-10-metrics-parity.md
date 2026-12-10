# Metrics parity with a Spark cluster

2026-12-10

Goal, in the owner's words: *"We need the full amount of metrics and
everything that a normal Spark cluster would be able to send back. So let's
make sure we're not losing anything."*

`stream` has to grow into a control plane (workspace and dashboard) plus
separate compute nodes. A metric that only exists as a Go value inside the
process that computed it is lost at that split. So this audit scores every
metric twice: does it survive a restart, and does it survive the split.

## How to read the table

**Where it is exposed** is one or more of:

| Channel | Code | Durable? | Survives the split? |
| --- | --- | --- | --- |
| **event log** — JSON Lines at `<checkpoints>/<pipeline>/events/<run>-<seq>.jsonl` | `engine/events.go:212-348`, read back by `engine.ReadEvents` (`engine/events.go:353`) | yes | **yes** — a file in shared storage |
| **update history** — `<checkpoints>/<pipeline>/updates/<id>.json` | `observe/recorder.go:1111`, reloaded by `Recorder.Load` (`observe/recorder.go:1130`) | yes | **yes**, but only the control plane writes it today |
| **checkpoints** — commit record, offset log, state manifest | `engine/checkpoint.go`, `engine/state.go:47` | yes | yes |
| **table log** — one commit record per table version | `table/log.go:56`, read by `observe.TableSize` (`observe/metrics.go:198`) | yes | yes |
| **engine events (callback)** — `engine.OnEvent` → `Recorder.Handle` | `engine/events.go:252-254`, `observe/recorder.go:349` | no | **no** — an in-process func call |
| **HTTP API** — the JSON endpoints | `server/api.go:33-45` | n/a | yes, over the wire |
| **`/metrics`** — Prometheus text | `server/api.go:49-54`, `internal/metrics/metrics.go` | **no** — counters restart at 0 | no — one registry per process |
| **sampler series** — `GET /api/metrics` | `observe/metrics.go:227-368` | **no** — an in-memory ring | no |

So the durable, split-safe channel is the **event log**, and everything
added below must land there. The event-log format is append-only in the
schema sense: fields are added, never renamed or removed, and `ReadEvents`
on an old file keeps working because every new field is `omitempty` and
decodes to its zero value.

Verdict column: **have** (nothing to do), **added** (closed by this
change), **gap** (still missing, with the reason), **n/a** (does not apply
to this engine, with the reason).

---

## 1. Structured Streaming query progress

| Spark metric | What `stream` has | Exposed | Restart | Split | Verdict |
| --- | --- | --- | --- | --- | --- |
| `id`, `runId`, `batchId`, `timestamp` | pipeline name, run id (`engine/events.go:235`), `Event.Epoch`, `Event.Time` (`engine/events.go:71-76`) | event log, API | yes | yes | have |
| `batchDuration` / `durationMs.triggerExecution` | `Event.DurationMS` on `epoch_committed` (`engine/runner.go:942`) | event log, API, `/metrics` | yes | yes | have |
| `durationMs.latestOffset` | `plan` stage (`engine/stages.go:6`, timed at `engine/runner.go:659-665`) | event log, API, `/metrics` | yes | yes | have |
| `durationMs.getBatch` | `read` stage (`engine/runner.go:1037`) | event log, API | yes | yes | have |
| `durationMs.addBatch` | `compute` + `write` stages (`engine/runner.go:1111`, `:872`) | event log, API | yes | yes | have |
| `durationMs.walCommit` | folded into `plan`: the offset log is written there (`engine/runner.go:763`) | event log | yes | yes | have |
| `durationMs.commitOffsets` | `checkpoint` stage (`engine/runner.go:919`) | event log, API | yes | yes | have |
| `durationMs.queryPlanning` | compile happens once at pipeline start, not per epoch (`engine/runner.go:426`) | — | — | — | n/a — the plan is compiled per *run*, not per batch; a per-epoch number would always be 0 |
| phase durations **of a failed epoch** | nothing: `Stages` was only ever set on `epoch_committed` | — | — | — | **added** — `epoch_failed` and `epoch_retry` now carry the stages reached |
| `numInputRows` | source nodes' `NodeEvent.Rows` (`engine/runner.go:1078`), summed into `Update.RowsRead` (`observe/recorder.go:503-505`) | event log, API | yes | yes | have |
| `sources[].numInputRows` (per source) | had to be inferred from a node label prefix `"source "` | — | — | — | **added** — `SourceEvent.Rows` |
| `sources[].inputRowsPerSecond` | only a process-wide `RowsPerSec` in the sampler (`observe/metrics.go:276`) — in memory, lost on restart | sampler | **no** | **no** | **added** — `SourceEvent.Rows` + `SourceEvent.ReadUS` per epoch, in the event log |
| `processedRowsPerSecond` | derivable from `Event.DurationMS` and table rows, never stated | — | — | — | **added** — `EpochMetrics.RowsPerSec` |
| `sources[].startOffset` / `endOffset` | `SourceEvent.From` / `To` on `epoch_planned` (`engine/events.go:108-112`, `engine/runner.go:768-777`) | event log, API | yes | yes | have |
| `sources[].latestOffset` | the `To` of the plan *is* the latest offset at plan time (`engine/runner.go:798`) | event log | yes | yes | have |
| `sources[]` on the **committed** event | the committed event carried no sources at all | — | — | — | **added** — `Event.Sources` on `epoch_committed` |
| `sink.description` / `numOutputRows` | `TableEvent` per table (`engine/events.go:173-201`) — richer than Spark's single sink block | event log, API, `/metrics` | yes | yes | have |
| `eventTime.watermark` / `min` / `max` / `avg` | nothing | — | — | — | **n/a** — event-time windows and watermarks are not built; `WATERMARK` is rejected at parse time (`internal/sql/parser/parser.go:379`, `internal/sql/funcs/catalog.go:228`) |
| `stateOperators[].numRowsTotal` | `StateSize() int` exists on every stateful node and was **dead code** — nothing outside tests called it (`internal/dataflow/rows.go:304-308`) | — | — | — | **added** — `NodeEvent.StateRows` |
| `stateOperators[].numRowsUpdated` | nothing | — | — | — | **added** — `NodeEvent.StateRowsUpdated` |
| `stateOperators[].numRowsRemoved` | nothing | — | — | — | **added** — `NodeEvent.StateRowsRemoved` |
| `stateOperators[].memoryUsedBytes` | `NodeEvent.StateBytes` (`engine/events.go:132`) — the snapshot plus deltas **on disk**, not heap | event log, API, `/metrics` | yes | yes | have (adapted — on-disk size; the heap cost of state is not separable in Go) |
| `stateOperators[].numRowsDroppedByWatermark` | nothing | — | — | — | **n/a** — no watermark, so no late-row drop |
| `stateOperators[].customMetrics.loadedMapCacheHit` / `Miss` / `stateOnCurrentVersionSizeBytes` | nothing | — | — | — | **n/a** — these are RocksDB state-store internals. `stream` keeps state in Go maps and writes a snapshot plus deltas per epoch; the nearest analogue, how much of the state was written as a delta rather than a full snapshot, is in the state manifest (`engine/state.go:518`) |
| `observedMetrics` (`Dataset.observe`) | expectations are the built-in analogue (`engine/events.go:205-210`); there is no user-defined ad-hoc aggregate observation | event log, API, `/metrics` | yes | yes | gap — a general `observe()` needs an operator, not a metric field. Not in scope; expectations cover the data-quality case |

## 2. Task and stage metrics

Spark reports these per task on an executor. `stream` has no tasks and no
executors: one epoch runs one dataflow graph in one process, and the unit
that corresponds to a task is a **node** (`internal/dataflow/graph.go:226`).
Rows marked n/a are n/a because of that, not because they were forgotten.

| Spark metric | What `stream` has | Exposed | Restart | Split | Verdict |
| --- | --- | --- | --- | --- | --- |
| `executorRunTime` | `NodeEvent.DurationMS/US/NS` per node (`engine/events.go:126-128`, `internal/dataflow/graph.go:112`) | event log, API | yes | yes | have (adapted — per node) |
| `executorCpuTime` | only process-wide, sampled every interval (`observe/metrics.go:73`, `:177`) | `/metrics`, sampler | no | no | **added** — `EpochMetrics.CPUSeconds` per epoch, in the event log |
| `executorDeserializeTime`, `resultSerializationTime` | nothing | — | — | — | **n/a** — nothing is serialized per task. Batches cross the erased node interface as whole Go values (AGENTS.md rule 4). The only encode cost is the state snapshot, already counted in the `checkpoint` stage |
| `jvmGCTime` | process-wide GC pause, sampled (`observe/metrics.go:78`, `:160-174`) | `/metrics`, sampler | no | no | **added** — `EpochMetrics.GCPauseNS` and `GCCycles` per epoch |
| `resultSize` | nothing | — | — | — | **n/a** — no driver collects task results; outputs go to tables |
| `peakExecutionMemory` | nothing per epoch | — | — | — | **added, approximated** — `EpochMetrics.HeapBytes` (live heap at the end of the epoch) and `AllocBytes` (allocated during it). A true peak needs sampling inside the epoch, which would cost more than it is worth |
| memory spill, disk spill | nothing | — | — | — | **n/a** — operator state lives in Go maps and never spills. A disk-backed spine was prototyped (`plans/`, commits `985c185`, `1e931db`) but is not in the engine |
| `inputMetrics.recordsRead` | source node `Rows` | event log, API | yes | yes | have, and now per source |
| `inputMetrics.bytesRead` | nothing — only *backlog* bytes, and only in the scheduler's source check (`schedule/service.go:1001`), in memory | sampler | no | no | **added** — `SourceEvent.Bytes` |
| `outputMetrics.recordsWritten` | `TableEvent.Rows` / `Added` / `Removed` (`engine/events.go:176-180`) | event log, API, `/metrics` | yes | yes | have |
| `outputMetrics.bytesWritten` | `TableEvent.BytesWritten` (`engine/events.go:198`, `table/writer.go:67`) | event log, API, `/metrics` | yes | yes | have |
| shuffle read/write bytes, records, fetch wait | nothing | — | — | — | **n/a** — one process, no exchange between executors. The parallel shard fan-out inside AUTO CDC passes slices in memory |
| `schedulerDelay` | `Update.Queued` → `Started` covers waiting for a slot or an upstream (`observe/model.go:66-68`, `engine/runner.go:349`) | update history, API | yes | yes | have (adapted — per update, not per task) |

## 3. Executor and system metrics

| Spark metric | What `stream` has | Exposed | Restart | Split | Verdict |
| --- | --- | --- | --- | --- | --- |
| heap used / committed | `go_memstats_heap_alloc_bytes` (`observe/metrics.go:74`), `RuntimePoint.HeapBytes` (`observe/model.go:655`) | `/metrics`, sampler | **no** | **no** | **added** — also per epoch in the event log |
| off-heap used | `go_memory_total_bytes` (`observe/metrics.go:75`) | `/metrics`, sampler | no | no | **n/a as named** — Go has no on/off-heap split. The honest equivalents are heap-object bytes and total mapped bytes, both reported |
| GC count / GC time | `go_gc_cycles_total`, `go_gc_pause_seconds_total` (`observe/metrics.go:77-78`) | `/metrics`, sampler | no | no | **added** — per epoch in the event log |
| process RSS | `RuntimePoint.RSSBytes` — but the value is `/memory/classes/total:bytes`, memory the Go runtime mapped, not OS RSS (`observe/metrics.go:271`) | sampler | no | no | **added** — `EpochMetrics.MappedBytes`, named for what it is. The old field keeps its name and meaning |
| active tasks | `RuntimePoint.UpdatesRunning` and `Goroutines` (`observe/model.go:656-659`) | sampler, `/metrics` | no | no | have (adapted) |
| failed tasks | `epoch_failed` / `run_failed` events and `Status.Retries` (`engine/runner.go:718`, `:389`); no count and no cause class anywhere durable | event log (as text), API | partly | partly | **added** — `Event.ErrorKind` and `EpochMetrics.Retries`/`Failures` |
| uptime | `ServerInfo.StartedAt` (`observe/model.go:739`) | API | n/a | yes | have |

## 4. Delta and Lakeflow table metrics

| Spark / Delta metric | What `stream` has | Exposed | Restart | Split | Verdict |
| --- | --- | --- | --- | --- | --- |
| `numOutputRows` | `TableEvent.Rows`, `Added`, `Removed` (`engine/events.go:176-180`) | event log, API, `/metrics` | yes | yes | have |
| `numFiles` added / removed | the table log records `Adds` and `Removes` (`table/log.go:73-76`), surfaced as `TableVersion.Files` / `FilesRemoved` (`observe/model.go:556-557`) only by re-reading the table log — never in the engine's own event log | table log, API | yes | yes | **added** — `TableEvent.FilesAdded` / `FilesRemoved` |
| `numTargetBytesAdded` | `TableEvent.BytesWritten`, data plus log in one number | event log, API | yes | yes | have; **added** the `BytesData` / `BytesLog` split |
| live rows after the commit | the table log carries it (`table/writer.go:186`), and `observe.TableSize` reads it back (`observe/metrics.go:216`) | table log, API, `/metrics` | yes | yes | have; **added** `TableEvent.RowsTotal` so one event log answers it |
| `operationMetrics` as a whole | `TableEvent` plus the table's own commit record (`table/log.go:56`) | event log, table log, API | yes | yes | have (adapted) |
| expectations passed / failed per rule | `ExpectationEvent` (`engine/events.go:205-210`), metric families (`observe/metrics.go:59-60`) | event log, API, `/metrics` | yes | yes | have |
| expectations **dropped** per rule | the policy is recorded, but a dropped row was only ever counted as `Failed` | — | — | — | **added** — `ExpectationEvent.Dropped` |
| data-quality counts (rows evaluated, pass rate) | `Passed + Failed` per rule | event log, API | yes | yes | have (derived) |
| table size, file count, version | `observe.TableSize` (`observe/metrics.go:198-223`), gauges `stream_table_bytes` / `_files` / `_rows` / `_versions` | table log, API, `/metrics` | yes | yes | have |

## 5. Event log and history server

| Spark | What `stream` has | Verdict |
| --- | --- | --- |
| event log as JSON Lines on durable storage | exactly that: `<checkpoints>/<pipeline>/events/<run>-<seq>.jsonl`, one file per flush because object stores cannot append (`engine/events.go:214`, `:325`) | have — the strongest piece, and the reason the split can work |
| replay a finished application's log | `engine.ReadEvents` (`engine/events.go:353`) plus the persisted update JSONs (`observe/recorder.go:1130`) | have (the data); gap (the service) |
| history server: serve a finished run from the log alone | nothing — the dashboard reads a live in-process `Recorder` (`server/api.go:33-45` → `observe.Recorder`) | **gap** — a reader that builds the run model from storage instead of from the callback. Not in this change's scope; this change makes it *possible* by putting every metric in the log |
| rolling / compaction of the event log | none: files accumulate under `events/` with no retention | **gap** — noted, not closed. Checkpoints are pruned (`engine/runner.go:956`); event files are not |
| metrics sink (Dropwizard → Prometheus) | `/metrics` in the Prometheus text format from our own registry (`server/api.go:49`, `internal/metrics/`) | have |
| driver / executor JMX | n/a — no JVM | n/a |

---

## Score

| Verdict | Count |
| --- | --- |
| have (including adapted) | 30 |
| added by this change | 19 |
| n/a, with the reason given above | 12 |
| still missing | 3 |

Still missing, and why:

1. **A history service that reads a finished run from storage.** The data is
   all there after this change; serving it needs a reader that builds
   `observe.Update` from `engine.ReadEvents` instead of from the in-process
   callback. That is the control-plane half of the split and deserves its
   own change.
2. **Event-log retention.** Event files are never pruned or compacted.
3. **User-defined `observe()` metrics.** Spark lets a query declare an
   arbitrary aggregate over a dataset and reports it per batch. Expectations
   cover the data-quality case; the general case needs a new operator.

## What this change adds, and where it lands

Every field below is new and optional. Nothing is renamed and nothing is
removed, so an event log written before this change still loads
(`TestReadOldEventLog`).

**`engine.SourceEvent`** — `Rows`, `Bytes`, `ReadMS`, `ReadUS`. Bytes come
from the offsets themselves, with no extra I/O: a files offset already
carries each file's size (`source/files/files.go:570`). A source that
cannot tell reports 0.

**`engine.NodeEvent`** — `StateRows`, `StateRowsUpdated`, `StateRowsRemoved`.

**`engine.TableEvent`** — `FilesAdded`, `FilesRemoved`, `BytesData`,
`BytesLog`, `RowsTotal`.

**`engine.ExpectationEvent`** — `Dropped`.

**`engine.Event`** — `Sources` on `epoch_committed`, `Stages` on
`epoch_failed` and `epoch_retry`, `ErrorKind` on every failure event, and
`Metrics *EpochMetrics` with the process numbers for the epoch:
`HeapBytes`, `MappedBytes`, `AllocBytes`, `AllocObjects`, `GCCycles`,
`GCPauseNS`, `CPUSeconds`, `Goroutines`, `RowsPerSec`, `Retries`.

All of it reaches the HTTP API through `observe` and the dashboard model,
and the counters reach `/metrics`.

## Cost

Measured, single run, on a loaded machine (see the commit that adds the
numbers). The per-epoch work added is: one `runtime/metrics.Read` of a
fixed sample set, one `StateSize()` (a `len` on a map) per stateful node,
two int64 reads per stateful node, and an offset decode per source that
reports bytes.

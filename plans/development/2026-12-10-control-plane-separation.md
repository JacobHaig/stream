# Separating the workspace from compute

**Goal, in the owner's words.** "Are we splitting out the engine for the
ingestion separate from the dashboard? I'm hoping these are separate
entities within our project, so that eventually the dashboard and
orchestration and all these components are separate from the nodes running
on the compute cluster. For now combined can be the default state, but in a
production-style environment the workspace itself should just be a front end
that orchestrates the nodes and agents, like a Databricks/Spark cluster."

**Labels.** Every claim is **[measured]** (I read it in this tree at commit
`7113ffe`, or ran `go list` against it), **[inferred]** (follows from
something measured, but I did not observe it), or **[guess]** (my judgment).
No benchmarks were run for this document.

**Scope.** This is about *where the control and the view live*. It is not
about where the data is computed — that is the distributed compute plan's
job. The two cross at that plan's phase 2, and §2.5 says exactly how.

**A warning about the word "phase".** There are two live numbering schemes
in this repo. `docs/ARCHITECTURE.md:352-361` and ADR-0010 call distributed
execution **phase 5**; the distributed compute plan numbers its own phases
0 to 3 and calls the same work **phase 2** **[measured]**. This document
always writes "distributed-plan phase N" and never a bare number, and names
its own steps rather than numbering them into a third scheme. Settling the
two schemes is worth a line in `docs/ARCHITECTURE.md` whenever someone next
touches it; it is not this document's job.

---

## The answer, first

**Partly. The engine is already separable; the dashboard and the scheduler
are not.**

- `engine` imports nothing from `observe`, `schedule` or `server`
  **[measured]**. It is already a library that could run on a machine that
  has never heard of the dashboard.
- `observe` imports `engine`, and builds its entire model from an in-process
  callback (`engine.OnEvent`) **[measured]**. Nothing reads the model back
  from storage except a thin history file.
- `schedule` holds one long-lived `*engine.Engine` in a struct field, and
  every control action — pause, resume, run now, full refresh, cancel — is a
  mutation of an in-memory struct under a mutex **[measured]**.
- `server` holds pointers to the live `*schedule.Service`, `*observe.Recorder`,
  `*observe.Metrics` and `*observe.Sampler`, and makes 46 direct calls into
  them **[measured]**.

So the seam the owner wants exists at exactly one place today: the engine's
public API. Everything above it is one object graph in one process. The work
is to move the three couplings above onto contracts that do not require
shared memory, without building a second implementation of anything.

---

## 1. Today's coupling, exactly

### 1.1 The import graph

From `go list -f '{{.ImportPath}} -> {{join .Imports " "}}'` on the packages
that matter, filtered to this module **[measured]**:

| Package | Imports (this module only) |
|---|---|
| `engine` | `internal/dataflow`, `plan`, `row`, `storage`, `storage/s3`, `table`, `zset` |
| `observe` | **`engine`**, `internal/dataflow`, `internal/metrics`, `plan`, `row`, `storage`, `table` |
| `schedule` | `config`, **`engine`**, **`observe`**, `storage` |
| `server` | `config`, **`engine`**, `internal/metrics`, `internal/sqlproject`, **`observe`**, **`schedule`**, `server/ui`, `storage`, `storage/s3`, `table` |
| `server/ui` | *(none — it is an `embed.FS` of static files)* |
| `internal/cli` | root `stream`, `config`, **`engine`**, `internal/sql/token`, `internal/sqlproject`, `plan`, `row`, **`server`**, `storage`, `table` |
| `cmd/stream` | `internal/cli` |
| `storage` | *(none)* |
| `config` | *(none)* |
| `internal/metrics` | *(none)* |
| `table` | `internal/dataflow`, `row`, `storage`, `storage/s3`, `typed`, `zset` |

Read upward, the dependency chain is a clean line:

```
cmd/stream → internal/cli → server → schedule → observe → engine → storage
                              ↘ server/ui (static)
```

There is no cycle and no back-edge. `engine` is clean **[measured]**: the
owner's hope that the engine is already a separate entity is correct at the
package level. The problem is not the import graph; it is that nothing in
the layers above it can be *started separately*, because they are wired by
pointer, not by a contract.

### 1.2 The process shape today

`stream serve` → `internal/cli/serve.go:serve` → `server.FromConfig` →
`server.New`, which in one constructor builds **[measured,
`server/server.go:199-238`]**:

1. `observe.NewMetrics()` — an in-process Prometheus registry;
2. `observe.NewRecorder(...)` — the run model, with `Persist(checkpoints)`;
3. `observe.NewSampler(met, interval, keep)` — the dashboard's time series,
   held entirely in memory **[measured, `observe/metrics.go:227-241`]**;
4. `schedule.New(rec, met, ...)` — the scheduler, given the recorder and the
   metrics registry by pointer;
5. `svc.Add(ctx, pipeline, trigger, ...)` for every pipeline;
6. `s.routes()` — the HTTP mux, closing over all of the above.

`Server.Run` then runs the HTTP server and `Server.RunService` (scheduler +
sampler) as two goroutines in one process **[measured,
`server/server.go:269-350`]**.

The scheduler builds one `*engine.Engine` in `Run` and keeps it for the
process's life, so that compiled graphs and operator state stay warm between
updates **[measured, `schedule/service.go:70-74`, `engine/serve.go:103-109`]**.

### 1.3 Every place the dashboard, API or scheduler reaches into a live engine

This is the complete inventory, from a grep of `server/*.go` for `s.svc.`,
`s.rec.`, `s.met.` and `s.sampler.` **[measured]**. 46 call sites.

**a. Control actions — direct method calls on the live scheduler**
(`server/api.go:398-442`, `handleControl`):

| HTTP | Call | What it does in memory |
|---|---|---|
| `POST /api/pipelines/{p}/run` | `svc.RunNow(name)` | sets `p.request` under `s.mu`, wakes the pipe |
| `POST .../full-refresh` | `svc.FullRefresh(name)` | walks `downstreams`, sets `refreshing` and a `request` on each |
| `POST .../pause` | `svc.Pause(name)` | sets `p.paused = true` |
| `POST .../resume` | `svc.Resume(name)` | sets `p.paused = false` |
| `POST .../cancel` | `svc.Cancel(name)` | calls the update's `context.CancelFunc` |

All five are in-memory only **[measured, `schedule/service.go:1318-1444`]**.
Nothing is written to storage. Two consequences the owner should know:

- **A restart forgets that a pipeline was paused.** `p.paused` lives in a
  struct, is never persisted, and `Add` does not read it back **[measured]**.
  A paused pipeline resumes silently on the next `stream serve`.
- **There is no way to pause a pipeline you are not in the same process as.**
  Control is reachable only through the HTTP API of the process that owns
  the engine.

**b. Read paths that reach into live scheduler state** (not storage):

- `svc.Pipelines()`, `svc.Snapshot(name)`, `svc.Names()`, `svc.Info(name)`,
  `svc.Trigger(name)`, `svc.Sources(name)`, `svc.NodeState(name)`,
  `svc.RunningUpdates()`, `svc.Ready()`, `svc.Healthy()` — all take
  `s.mu` and read `*pipe` fields **[measured]**.
- `/healthz` and `/readyz` answer from `svc.Healthy()` and `svc.Ready()`
  **[measured, `server/api.go:56-75`]**, so the liveness of the *workspace*
  is today the liveness of the *scheduler*. Split them and these probes
  change meaning.

**c. The sharpest one: a GET that recompiles a live pipeline.**
`GET /api/tables/{p}/{t}` calls `svc.Redescribe(ctx, p)` when the table has
no plan yet **[measured, `server/tables.go:46-50`]**. `Redescribe` runs
`observe.Describe` against the live pipeline definition and then **mutates
scheduler state**: it writes `p.info`, recomputes the table-ownership map,
calls `setLayers`, and re-registers with the recorder **[measured,
`schedule/service.go:1538-1565`]**. A dashboard page view is a write to the
control plane. This cannot survive a split unchanged.

**d. The event path — an in-process callback, not a log reader.**

```
engine emits Event
  → eventLog.emit           (engine/events.go:246)
      → l.on(ev)            the OnEvent callback
          → Service.handleEvent   (schedule/service.go:1058)
              → s.rec.Handle(ev)  (observe/recorder.go:349)
      → l.buf = append(...)  buffered for the durable file
```

`schedule.Service` sets `engine.OnEvent(s.handleEvent)` when it builds the
engine **[measured, `schedule/service.go:456`]**. The recorder's doc comment
says it plainly: "Give its `Handle` method to `engine.OnEvent`"
**[measured, `observe/recorder.go:18-19`]**. The recorder is also driven by
two calls the *scheduler* makes that the engine knows nothing about:
`Begin(pipeline, cause, reason, fullRefresh)` before a run, so the update
gets its cause, and `Cancel(...)` **[measured]**. So the run model is not a
function of the event log alone today — it is a function of the event log
*plus* scheduler-only facts.

**e. Live metrics and SSE.**

- `s.met.Registry` is written by three different owners in one process: the
  recorder (update, flow, expectation families), the scheduler (source,
  state, pipeline families) and the sampler (table, process families)
  **[measured, `observe/metrics.go:15-18` and the call sites]**.
- `s.sampler` holds every dashboard time series in Go maps, bounded by
  `keep` (default 720 points, one hour at 5 s) **[measured]**. It is never
  written to storage. A restart loses every chart.
- `GET /api/events` (SSE) serves `s.rec.Subscribe(after)` — an in-process
  pub/sub over a ring of the last 5000 messages **[measured,
  `observe/recorder.go:66`, `observe/pubsub.go`]**. SSE ids carry a random
  per-process `instance` string, and an id from another process forces the
  browser to reset rather than replay **[measured, `server/api.go:460-469`]**.
  That is already a correct and honest design for a world with more than one
  producer; it just has no way to *catch up* across processes.

**f. The dashboard itself is already clean.** `server/ui` imports nothing
and the JavaScript talks only to `/api/...` and `/metrics` **[measured: grep
of `server/ui/js`]**. The browser is already a detached client. The coupling
is entirely between `server`, `schedule` and `observe` in Go.

### 1.4 What already goes through storage

More than I expected, which is why this plan is cheap.

| Thing | Where | Written by | Read back by |
|---|---|---|---|
| Event log | `<checkpoints>/<pipeline>/events/<run>-<seq>.jsonl` | `eventLog.flush` | `engine.ReadEvents` **[measured, `engine/events.go:353`]** |
| Offset log | `<checkpoints>/<pipeline>/offsets/<epoch>.json` | engine, `PutIfAbsent` | engine recovery |
| Commit log | `<checkpoints>/<pipeline>/commits/<epoch>.json` | engine, `PutIfAbsent` | engine recovery |
| State manifest | `<checkpoints>/<pipeline>/state/` | engine | engine recovery |
| Epoch base / refresh marker | `epoch_base.json`, `refresh_in_progress.json` | engine | engine |
| Update history | `<checkpoints>/<pipeline>/updates/<id>.json` | `Recorder.save` | `Recorder.Load` **[measured, `observe/recorder.go:1130`]** |
| Table data + log | the table's own location | `table` writer | `table.LatestVersion`, `observe.TableSize`, the API's preview |

The event log layout is confirmed: `eventsDir = "events/"` under
`<checkpoints>/<pipeline>/`, files named
`fmt.Sprintf("%s%s-%08d.jsonl", eventsDir, run, seq)` where `run` is the
run's start time formatted `20060102T150405.000000000Z` and `seq` counts
flushes from 1 **[measured, `engine/events.go:334`, `engine/checkpoint.go:22`]**.
It is flushed at three points: after a committed epoch, on the first skipped
epoch of a quiet stretch, and at the end of a run **[measured,
`engine/runner.go:204, 674, 966`]**.

`storage.Bucket` already has the one primitive a split control plane needs:
`PutIfAbsent`, with a documented "exactly one of several concurrent callers
succeeds" contract that holds on local disk, memory and S3 **[measured,
`storage/storage.go:105-114`]**. There is no compare-and-swap.

### 1.5 What exists only in memory, and would be lost by a naive split

Stated plainly, because these are the real costs of §3:

1. **Pause state** — never persisted (§1.3a).
2. **The metric time series** — the sampler's maps (§1.3e).
3. **The live message ring** — 5000 messages for SSE catch-up (§1.3e).
4. **Trigger state** — next check time, backoff, queue position, "waiting
   for upstream" live in `*pipe` **[measured]**.
5. **Compiled pipeline descriptions** — `p.info`, built by `observe.Describe`
   at `Add` time or by `Redescribe` (§1.3c). Reconstructing these needs the
   pipeline *definitions*, which come from `stream.yaml` and the SQL files,
   not from the checkpoint location.
6. **Warm engine state** — the long-lived `*engine.Engine` keeps compiled
   graphs and operator state between updates **[measured]**. This is a
   deliberate performance property, not an accident; a split must not cost
   it (§5).

Item 5 is the one that decides the shape in §2: **the catalog is not in the
lake today.** The workspace knows what pipelines exist because it parsed
`stream.yaml` and the SQL at startup, in the same process that runs them.

---

## 2. The target shape

### 2.1 Three roles

**Workspace.** The front end. Owns the UI, the JSON API, the catalog
(what pipelines exist, their SQL or Go definition, their triggers, their
table locations), auth, and the view of everything that happened. Owns no
operator state and no engine. Can be started against nothing but a storage
URL and show the history of a lake that no one is currently computing.

**Orchestrator.** Owns *what should run next*: triggers, cron, source
checks, upstream wake-ups, the dependency DAG, concurrency limits, backoff,
and — once there is more than one node — leases and placement. It consumes
control commands and produces work assignments. **It may run inside the
workspace process, and by default it does.**

> **Naming, carefully.** The distributed plan's "headless orchestrator" is
> not this one. Its orchestrator plans *epochs*: it asks sources for
> `Latest`, writes `offsets/<epoch>.json` and `assignments/<epoch>.json`,
> collects per-worker reports and writes the table log entry and the commit
> record itself **[measured, distributed plan, phase 2 "Roles"]**. That is a
> compute coordinator, and it is correctly described as headless. The role
> above plans *updates*: which pipeline should run next and where. Call them
> the **update orchestrator** (here) and the **epoch orchestrator** (there)
> when both are in view. The update orchestrator may share a process with
> the workspace. The epoch orchestrator should not — it is on the data path
> and belongs with compute. A full cluster therefore has three roles, not
> two, and nothing in this document asks the distributed plan's orchestrator
> to grow a UI.

**Compute node.** Runs `engine`. Owns operator state, compiled graphs, the
epoch protocol, and every write to the offset log, the commit log, the state
manifest, the table logs and the event log. Owns no view and no UI.

The cut between workspace and orchestrator is a *module* cut, not a process
cut, and probably never becomes a process cut for a single-tenant install.
The cut between orchestrator and compute node is the one that becomes a
process cut and later a machine cut.

### 2.2 The contract between them

Two contracts, and the choice between them is decided by one question: *does
this have to survive the death of the process that produced it?*

**Storage-mediated state — the system of record.** Everything durable goes
through the checkpoint location and the table locations. Nothing in the
workspace is authoritative.

| Direction | Record | Mechanism |
|---|---|---|
| compute → everyone | event log, offsets, commits, state manifests | existing, `PutIfAbsent` |
| compute → everyone | table data and table log | existing |
| orchestrator → compute | **commands** (`pause`, `resume`, `run`, `full-refresh`, `cancel`) | new, `PutIfAbsent` under `<checkpoints>/<pipeline>/control/` |
| orchestrator → compute | **assignments** (which node runs which pipeline/epoch) | new, phase 2 of the distributed plan already specifies this |
| compute → orchestrator | **node heartbeat and claim** | new, lease terms as the distributed plan §Phase 2 specifies |
| workspace → user | update history | existing, `updates/<id>.json` |

The property that makes this work is already in the engine and is the single
strongest argument for the whole design: **object storage is already the
arbiter.** `writeOffsets` returns the *stored* plan when the key exists and
`writeCommit` treats `ErrExists` as success **[measured, per the distributed
plan's §Phase 2, which cites `engine/checkpoint.go:155` and `:192`]**. Two
writers racing cannot corrupt an epoch. Commands and leases ride the same
primitive.

**A wire API — only for liveness and latency.** Storage round-trips are too
slow and too chatty for three things, and only these three:

1. **Dispatch.** "Run pipeline P now" as an HTTP call, so a manual run does
   not wait for a poll interval. The storage command is the durable record;
   the HTTP call is the doorbell. If the doorbell fails, the poll still
   delivers it. This makes the command path idempotent by construction: the
   command object is the truth, the call is an optimization.
2. **Live status.** The workspace asking a node "what are you doing right
   now" for the running-update view, between event-log flushes.
3. **Exchange.** Node-to-node row shuffling. Out of scope here; the
   distributed plan owns it.

The unit of dispatch already exists as a Go method with JSON-shaped
arguments and results:

```go
func (e *Engine) RunPipeline(ctx context.Context, name string, opts RunOptions) (UpdateResult, error)
// RunOptions{FullRefresh bool, Cause string}
// UpdateResult{Pipeline, State, Waiting, FirstEpoch, LastEpoch, ...}
```
**[measured, `engine/serve.go:26-46, 125`]**. A worker's HTTP handler is a
thin wrapper over this call. That is the whole wire protocol for the control
plane at the update grain — no new concepts, no new state machine.

### 2.3 How "combined" stays the default, with one set of code paths

The rule, and it is the whole design: **the combined binary uses the same
transports as the split one, with a local implementation of each.**

```go
// orchestrator -> compute
type Compute interface {
    Run(ctx context.Context, pipeline string, opts engine.RunOptions) (engine.UpdateResult, error)
    Cancel(ctx context.Context, pipeline string) error
    Status(ctx context.Context) ([]engine.Status, error)
}
```

- `local.Compute` wraps `*engine.Engine` directly — today's code path, same
  goroutines, same warm state, no serialization, no network **[guess: this
  costs one interface dispatch per update, which is unmeasurable against an
  update that takes milliseconds at best]**.
- `remote.Compute` is `net/http` + `encoding/json` over the same method set.

The same rule applies on the view side: `observe` reads the event log
through one reader, and the combined process hands it a reader that is fed
by the in-process flush, while the detached workspace hands it a reader that
lists and tails storage. One model builder, two sources.

And it applies to commands: `handleControl` writes a command object and
rings the doorbell. In the combined process the doorbell is a channel send
into the same scheduler loop that handles it today.

The test that keeps this honest is **not** a unit test of the interface. It
is a conformance test: run `e2e`'s medallion scenario combined and split,
and require the same table bytes and the same final update history. The
distributed plan already uses exactly this shape for its checks (1 vs 2 vs
7 workers, byte-identical data files) **[measured, plan check 2.1]**.

### 2.4 House rules every new record must satisfy

The new durable records in §2.2 — command objects, the control state file,
the catalog snapshot, lease terms — are writes to the checkpoint location,
so the repo's existing rules bind them. Stating them here so no step gets to
discover them late:

- **AGENTS.md rule 9 / ADR-0011.** "Every new write is ordered or deferred
  in the epoch's sync group" **[measured, AGENTS.md]**. Each new record must
  name its class. My recommendation **[guess]**: command objects and the
  control state file are **ordered** writes — something later depends on
  them being visible, and losing a pause on a power cut is the bug step 3
  exists to fix. The catalog snapshot is **deferred**. Neither joins
  exactly-once; both are outside the epoch protocol, as the update history
  already is (ADR-0010's "stored next to the tables but is not part of
  exactly-once").
- **AGENTS.md rule 11.** "Old checkpoints and tables must still load; never
  change an existing encoding in place" **[measured]**. The event log change
  in step 1 adds fields to `engine.Event` and changes nothing existing. New
  record types get a version field from their first line.
- **ADR-0013.** A package is public only when users need it. The command
  loop, the lease, the `Compute` transports and the worker's HTTP handlers
  all go under `internal/`. The distributed plan already places its
  equivalents at `engine/cluster` and `internal/exchange` for the same
  reason **[measured]**.
- **AGENTS.md rule 13.** Port 8080 belongs to the owner and must never be
  bound **[measured]**. The workspace keeps ADR-0010's `127.0.0.1:8081`
  default; a worker needs its own default, and the distributed plan's
  example uses `:7777` **[measured]**. Pick one default, write it down, and
  keep both off 8080.
- **AGENTS.md rule 1 / ADR-0015.** Nothing in §3 needs a third-party
  module. `net/http`, `encoding/json` and `storage` cover all of it
  **[inferred]**, which matches the distributed plan shipping all four
  phases at zero required modules.

### 2.5 Alignment with the distributed compute plan's phase 2

The distributed plan (`plans/development/2026-12-09-distributed-compute-plan.md`)
is right about everything it covers, and this document does not change any of
its data-plane decisions. Where it and this document meet:

**What already agrees.**

- Its phase 2 roles — "one orchestrator process with no operator state, and
  1 to hundreds of worker processes" — are §2.1's orchestrator and compute
  nodes, under the same names **[measured, plan L468-504]**.
- Its lease design — a sequence of claimed terms,
  `control/terms/<20-digit>.json`, acquire = `PutIfAbsent` on term `T+1`,
  term number as the fencing token — is exactly the mechanism §2.2 needs for
  "who may write commands" and needs no change **[measured, plan L505-530]**.
- Its assignment record and its `control: JSON over HTTP` arrow are §2.2's
  wire API, one level finer.
- Its §7 "untouched" list keeps `server/ui` and the whole user-facing Go and
  SQL API out of every phase. This document keeps that promise too.

**Where it should change.** Three places, each small, and I recommend
amending the distributed plan rather than contradicting it here.

1. **"`observe` untouched" cannot survive phase 2's own `runner.go` split.**
   The plan lists `observe`, `server`, `schedule` and `internal/cli` as
   untouched by all four phases **[measured, plan L1013-1018]**, while the
   same document says phase 2 "adds leases, terms, membership, assignment
   records, orphan data files, a vacuum, and a dashboard that must show all
   of it", and then says "**The dashboard work is not costed in this plan**"
   **[measured, plan L1066-1070]**. Those two statements cannot both hold.

   The mechanical reason, which is sharper than the bookkeeping one: phase 2
   requires splitting `engine/runner.go` into a planner (orchestrator) and
   an executor (worker) **[measured, plan L579-583]**, and the per-node row
   counts the dashboard shows are produced in the *executor* half — the
   `NodeEvent` values that carry `Rows`, `RowsIn`, per-node durations and
   `StateBytes` are built there **[measured, `engine/runner.go:1054`,
   `engine/events.go:114-138`]**. `observe` is fed by `engine.OnEvent`, an
   in-process callback **[measured, `engine/engine.go:89-93`]**. So an
   orchestrator-role process wired the way it is today would see planning
   and commit events and would **not** see per-node or per-table detail from
   its workers. The dashboard would silently lose most of what it shows.

   This is the strongest argument for this document existing, and it makes
   it a *fix* to the distributed plan rather than a competitor: moving
   `observe` onto the durable event log (step 1) is what makes phase 2's
   "observe untouched" claim nearly true again, because the log already
   carries exactly the same events as the callback — `emit` fans one `Event`
   out to slog, to `l.on` and to the file buffer **[measured,
   `engine/events.go:246-257`]**. The "untouched" table should move
   `observe`, `schedule`, `server` and `internal/cli` into "disturbed", with
   a pointer here.

2. **The role flag.** Phase 2 specifies
   `stream serve --role orchestrator|worker|single`, default `single`
   **[measured, plan L585]**. I recommend `stream workspace` and
   `stream worker` as separate commands, with `stream serve` kept as it is
   and meaning `workspace + worker in one process`. Reasons: the two roles
   take genuinely different flags (a workspace needs `--addr`, a token and a
   dashboard switch; a worker needs a node id, a slot count and an
   orchestrator URL), and a flag that silently changes which half of a
   binary runs is the kind of thing that gets set wrong once and is debugged
   for a day **[guess]**. A flag is also fine; this is a UX call, not an
   architectural one, and the owner should make it. Either way the default
   must stay "one command, one process, everything".

3. **The split point.** Phase 2 cuts at the **epoch**: the orchestrator
   plans every epoch, writes `assignments/<epoch>.json`, collects per-worker
   reports and writes the table log entry itself. That is the right cut for
   *partitioned* execution, and it is a large change to `engine`
   (`runner.go` must be split into a planner and an executor first
   **[measured, plan L579-583]**). This document cuts at the **update**: the
   orchestrator says "run pipeline P", one node runs every epoch of that
   update, and the engine writes its own logs as it does today. The update
   cut needs no `runner.go` split, no spine and no partitioning. It is a
   strict subset of phase 2's control plane and nothing in it has to be
   rebuilt when the epoch cut arrives — the epoch cut replaces *what the
   compute side does with an assignment*, not *how an assignment travels*.

   Stated as a rule for the owner: **the update-grain split in §3 is
   shippable before phase 0 and does not consume phase 1's go/no-go gate.**
   The distributed plan's recommendation to decide phases 2 and 3 only with
   phase 1's numbers in hand **[measured, plan L1127-1140]** stays intact,
   because nothing here commits the project to partitioned execution.

**Three gaps in phase 2 that this document fills** **[inferred, from what
the plan does not say]**. None is a contradiction; they are holes that are
squarely control-plane work, which is why the plan does not cover them.

- **How a worker learns the pipeline definition.** Phase 2 never says how a
  compiled graph, a SQL project or a schema reaches a worker, nor how two
  nodes agree on a fingerprint. §1.5 item 5 and step 2's catalog are that
  answer.
- **Heartbeat and discovery.** "Membership by heartbeat" is the whole
  specification **[measured, plan L568]**, and how a worker finds the
  orchestrator is unspecified. Step 5 owes both a format.
- **Where triggers live in a cluster.** `schedule` is listed untouched in
  every phase, yet phase 2's orchestrator does the per-epoch planning that
  `schedule` drives today. §2.1's update/epoch orchestrator distinction is
  how the two coexist.

---

## 3. The sequence

Six steps. Each one ships on its own, each one ends in a check somebody can
run, and each one leaves the combined binary working exactly as it does
today. They are ordered so that the hardest reversal (the event-log model)
comes first while the blast radius is still one package.

Sizes are **[guess]**, in the distributed plan's units (lines of Go with
tests).

---

### Step 1 — `observe` builds its model from the durable event log

**What.** Put a reader between the engine and the recorder. Today:
`engine.OnEvent → Recorder.Handle`. After: `engine` writes the event log
(as it already does), and a `Source` feeds the recorder either from the
in-process flush (combined) or by listing and tailing
`<checkpoints>/<pipeline>/events/` (detached). `engine.ReadEvents` already
does the read half **[measured]**; what is missing is incremental tailing
(remember the last key and offset, list for keys after it) and a seek by
`(run, seq)`.

Two facts make this harder than it looks, and both must be handled in this
step or the step is a lie:

- **The recorder needs scheduler-only facts.** `Begin(pipeline, cause,
  reason, fullRefresh)` supplies an update's cause; without it a
  `run_started` event opens an update with cause `"run"` **[measured,
  `observe/recorder.go:18-21`]**. Fix at the source: put `cause` and
  `reason` on the `run_started` event itself. `Event.Cause` already exists
  and is already used for full-refresh causes **[measured,
  `engine/events.go:89-92`]**. This is an additive JSON field; old event
  files keep parsing.
- **The event log is explicitly best-effort.** `flush` logs and *drops*
  events on a write error, with the comment "the event log must never stop a
  pipeline" **[measured, `engine/events.go:324`]**, and its writes are
  deferred into the next epoch's sync group **[measured,
  `engine/runner.go:970-976`]**. That is the right call for a log nobody
  depended on. It is the wrong call for the only input to the dashboard.
  See §4.

**Size.** 600–900 lines. **Risk: medium.** It changes how every number the
dashboard shows is produced. Mitigated by the obvious check.

**Check.** Run the `e2e` medallion scenario. Build the run model twice — once
from the live callback, once from `ReadEvents` over the finished run — and
require the two `observe.Update` trees to be equal after normalizing
wall-clock fields. If they differ, the event log is missing something the
dashboard shows, and this step is not done.

**What users see.** Nothing, in the combined binary. A dashboard chart may
lag by up to one epoch flush instead of being instant **[inferred]**.

**Shipped** on `feat/observe-from-log`, 2026-12-11. What it turned out to
need, over what this section guessed:

- `engine.EventReader` reads a log incrementally and tolerates a torn
  final line, which `ReadEvents` used to fail on. `observe.LogSource`
  drives the recorder from it; `schedule` keeps `OnEvent` only for its own
  state. The recorder is unchanged as a builder: one builder, two sources,
  as §2.3 asks.
- `run_started` carries `Cause`, `Reason` and `FullRefresh`, and the log
  is flushed right after it, so the dashboard shows an update as running
  before its first epoch commits. A new `OnEventsFlushed` hook wakes the
  reader when events land, so the lag is a write and a read, not a poll.
- An update is stamped with the times its events carried, not with the
  clock, or a replay would date every update to the restart.
- Replay had to be bounded: the engine flushes per committed epoch and an
  object store cannot append, so a 10k-epoch run leaves 10k files and a
  cold replay costs 10k object reads. The recorder writes
  `updates/position.json` beside the stored history, and a restart reads
  only the tail. A lake with no position keeps its stored history and
  follows the log from where it stands, so old lakes neither lose history
  nor record it twice.
- An update a crash left open is now closed at the next start, where it
  used to vanish.
- What stays live only, and why, is written down in `observe/doc.go`
  (pause, the sampler's series, the Prometheus counters, the SSE ring,
  trigger state, the compiled descriptions, the engine's warm state).
  Each names the later step that makes it durable, where one does.

---

### Step 2 — A detached read-only workspace

**What.** `stream workspace --checkpoints <url> [--catalog <dir>]`: the
server, the UI and the API, with no scheduler and no engine. The run model
comes from step 1's reader; table pages come from `table` against storage,
which already works that way **[measured]**; control actions return 409 with
"this workspace is not attached to an orchestrator".

This is where the **catalog** problem from §1.5 gets solved, and it is the
part of this step that is genuinely new design rather than rewiring. Three
options, in increasing cost:

- **A.** the workspace reads the same `stream.yaml` and SQL from a path, and
  describes pipelines itself with `observe.Describe` — zero new formats,
  requires the files to be reachable from the workspace;
- **B.** the orchestrator writes a catalog snapshot
  (`<checkpoints>/_catalog/<pipeline>.json`: name, origin, trigger, table
  locations, compiled plan text) whenever a definition changes, and the
  workspace reads that — the lake becomes self-describing;
- **C.** both: A for a project folder, B for a lake with no source nearby.

I recommend **B as the target and A as this step's implementation**, because
A is nearly free and proves the rest of the step, and B then has a working
consumer to be written against **[guess]**.

**Size.** 400–700 lines plus the catalog writer if B. **Risk: low** —
it adds a command and a code path; it changes none.

**Check.** Run `stream serve` on the medallion example, stop it, then start
`stream workspace` against the same checkpoint URL and require that
`/api/pipelines`, `/api/pipelines/{p}/updates` and
`/api/pipelines/{p}/updates/{id}` return what the live server returned for
the same ids, field for field.

**What users see.** The first genuinely new capability: open the dashboard
on a lake that nothing is currently computing, and read its whole history.
This is the step that makes the owner's "the workspace is just a front end"
sentence true for reads.

---

### Step 3 — Control actions become durable commands

**What.** `handleControl` stops calling `svc.Pause` and friends. It writes
`<checkpoints>/<pipeline>/control/<ulid>.json`:

```json
{"id":"01JF…","action":"pause","pipeline":"silver","by":"token:…",
 "at":"2026-12-10T12:00:00Z","reason":"manual"}
```

with `PutIfAbsent`, and returns `202 Accepted` with the command id — which
the API already does for control actions **[measured,
`server/api.go:441`]**. The orchestrator watches the prefix, applies each
command exactly once, and records the outcome. Desired state that must
survive a restart (`paused`) is folded into a small `control/state.json`
that the orchestrator rewrites and reads at startup.

Make each command idempotent by id, not by effect: applying `pause` twice is
already harmless, but applying `run` twice is not, so the orchestrator must
record applied ids.

**Size.** 500–800 lines. **Risk: medium**, concentrated in one place: a
command that is applied twice runs a pipeline twice. The engine's
exactly-once protocol means that is a wasted update, not corruption
**[inferred from ADR-0003 and the `PutIfAbsent` epoch protocol]**, but it is
still a bug.

**Check.** Pause a pipeline, kill the process, restart it, and require the
pipeline to still be paused — a behaviour that is **impossible today**
(§1.3a). Then: write 1000 commands concurrently from two clients and require
each to be applied exactly once.

**What users see.** A real bug fix they will notice: pause survives a
restart. Control actions become auditable — there is a record of who asked
for what and when, which there is not today.

---

### Step 4 — The `Compute` interface, with the local implementation only

**What.** Introduce §2.3's `Compute` interface in `schedule`, implement it
once as a direct wrapper over `*engine.Engine`, and make the scheduler call
it instead of the engine. No remote implementation, no new command, no new
process. This is the pure refactor that makes step 5 small, and it is the
step most at risk of growing scope — it must not.

Delete the back-channel while you are there: `Service.Redescribe` must stop
being reachable from a `GET` (§1.3c). Either describe eagerly at `Add` and
on a definition change, or make the recompile an explicit `POST`.

**Size.** 200–400 lines, mostly moved. **Risk: low.**

**Check.** `make check` passes, and `e2e` produces byte-identical table data
for the medallion scenario before and after. No new behaviour, so no new
test beyond the one that proves nothing changed.

**What users see.** Nothing. If anything is visible, the step is wrong.

---

### Step 5 — `stream worker`, and the remote `Compute`

**What.** `stream worker --orchestrator <url> --id <node>`: a process that
holds an `*engine.Engine`, serves `POST /run`, `POST /cancel` and
`GET /status` over `net/http`, and heartbeats. `remote.Compute` is the
client. The orchestrator gains placement: with one worker it is a lookup;
with several it is "the worker that last ran this pipeline, else the least
loaded", and a lease per `(pipeline)` so two nodes never run one pipeline's
update at once.

The lease is the distributed plan's term sequence, scoped per pipeline
rather than per cluster **[measured, plan L505-530]**. Do not invent a
second lease design.

Workers need the pipeline *definitions*, not just their names. For a SQL
project that is the SQL files; for a Go program it is compiled in. This is
the real constraint on the split and it should be said out loud: **a worker
runs the same binary and the same project as the workspace.** Shipping
arbitrary user Go code to a node is not in scope and should not be.

**Size.** 900–1400 lines. **Risk: high** — this is the first step where two
processes can disagree. The engine's protocol means disagreement costs
duplicated work rather than wrong data **[inferred]**, but "the pipeline ran
twice and the dashboard shows two updates" is a user-visible failure.

**Check.** The distributed plan's check 2.2 shape, at the update grain: kill
a worker mid-update repeatedly under load, and require the final table
contents to equal an uninterrupted run. Plus: two workers forced to race for
one pipeline for 1000 updates, with no epoch getting two commit records —
the plan's check 2.4, which is already specified.

**What users see.** The owner's target state: a workspace that orchestrates
nodes. Also a new operational surface — a worker can be unreachable, and the
dashboard has to say so.

---

### Step 6 — Fold the durable view back into the split

**What.** The cleanup that makes the split honest rather than merely
possible: the workspace's `/healthz` and `/readyz` stop meaning "the
scheduler is alive" (§1.3b) and start meaning "the workspace can serve";
node health becomes its own endpoint and its own dashboard panel; the SSE
stream multiplexes events from more than one node without the per-process
reset (§1.3e) by keying resumption on `(pipeline, run, seq)` from the event
log instead of a per-process instance id.

**Size.** 400–600 lines, mostly `server` and `server/ui`. **Risk: low.**

**Check.** With two workers running, a browser left open across a worker
restart catches up without a reset and shows every update exactly once.

**What users see.** The dashboard tells the truth about a cluster:
which node ran what, and which node is down.

---

### If only one step ships

**Step 1.** It is the one that is hard to reverse, the one every other step
depends on, and the only one that is worth doing even if the owner decides
tomorrow never to split anything: a run model derived from a durable log is
a model that survives a crash, and today's does not.

---

## 4. What the separation requires of metrics

A Spark-parity metrics audit is running on `feat/metrics-parity`. This
section states only what the *separation* requires of metrics. It does not
pick metrics, name them, or design the model. Where the two overlap, the
audit wins on content and this section wins on transport.

**Three requirements.**

**R1. Every metric the dashboard shows must be derivable from a durable
record.** Today three of the four producers write to an in-process registry
and nothing else (§1.3e), and the sampler's series are in Go maps that a
restart erases. After a split, the process that *computes* and the process
that *displays* are different, so an in-memory-only number is a number the
workspace can never see. Concretely: a metric is either (a) derivable from
the event log, (b) derivable from the table logs, or (c) carried on the
node's status response and explicitly marked as live-only and lost on
restart. Category (c) must be small and must be visibly labelled in the UI,
or users will think a gap in a chart is a gap in the data.

**R2. The event log must become as durable as the thing it reports.** It is
best-effort today by design: events are dropped on a write error
**[measured, `engine/events.go:324`]** and their writes are deferred into
the next epoch's sync group **[measured, `engine/runner.go:970-976`]**. The
handoff already records the consequence: "On macOS a power loss can drop the
last few history records" **[measured, handoff §9]**. That was an acceptable
trade when the log was a secondary copy of something the in-process recorder
already had. Once it is the *only* input to the dashboard, a dropped flush
is a permanently missing update. This does **not** mean making the event log
part of exactly-once (ADR-0011 is right that one flush per epoch is the
budget). It means: retry a failed flush, never discard a buffer silently,
and surface drops as a counter the dashboard shows. **[guess: this is tens
of lines, not hundreds.]**

**R3. The wire format must be versioned and additive-only.** Two formats
cross the split, and in a rolling upgrade a workspace will read records
written by an older node:

- the **event log JSON** (`engine.Event` and its nested `SourceEvent`,
  `NodeEvent`, `StageEvent`, `TableEvent`, `ExpectationEvent`) — already
  JSON with `omitempty` on nearly every field **[measured,
  `engine/events.go:70-210`]**, which makes additive change safe. Keep it
  that way: new fields only, never a changed meaning, never a removed field.
  This is AGENTS.md rule 11 applied to the event log.
- the **node status response**, which is new and should carry an explicit
  version from its first line of code.

The Prometheus text exposition is a third surface, but it does not change
shape: after the split each process exposes its own `/metrics` and a scraper
aggregates by label, which is the normal arrangement and needs nothing from
this plan **[inferred]**. Note for the audit: `internal/metrics` is the
in-house registry and `ContentType` is pinned to `text/plain; version=0.0.4`
**[measured, `internal/metrics/metrics.go:89`]**.

**One thing the audit should know.** Metric *ownership* splits three ways
across the new roles, and some families change owner: today the scheduler
writes the source, state and pipeline families **[measured,
`observe/metrics.go:15-18`]**, and after step 5 the source backlog is known
by the node that reads the source, not by the orchestrator. Any metric whose
value is "what the scheduler currently believes" needs a decision about
which role is authoritative after the split.

---

## 5. Costs, and what stays untouched

### Untouched

`zset`, `row`, `plan`, `internal/sql`, `typed`, `format`, `source/files`,
`storage`, `storage/s3`, `table`, `internal/dataflow`, `config`,
`internal/sqlproject`, `server/ui`, and the entire user-facing Go and SQL
API **[measured: none of these imports `observe`, `schedule` or `server`;
the dependency chain runs one way]**. A user who writes `p.SQL(...)` and
runs `stream run` sees nothing from any step in §3.

`engine` is touched in exactly two places, both additive: `cause` and
`reason` on the `run_started` event (step 1), and the event log's flush
retry (step 1 / §4 R2). No format change, no protocol change, no epoch
change. `runner.go` is **not** split by this plan — that stays a phase 2
prerequisite.

### Disturbed

| Package | Steps | Change |
|---|---|---|
| `observe` | 1, 2, 6 | The recorder gains a log-backed source; `Begin` loses its role as the cause carrier. The largest single change. |
| `schedule` | 3, 4, 5 | A command loop, a `Compute` interface, leases and placement. |
| `server` | 2, 3, 6 | Control writes commands; health probes change meaning; two new commands. |
| `internal/cli` | 2, 5 | `stream workspace`, `stream worker`. |
| `engine` | 1 | Two additive changes, above. |

**Total [guess]: 3,000–4,800 lines with tests**, against 89k in the tree
**[measured: the distributed plan's `wc -l`]**. That is the same order as
the distributed plan's phase 0 alone, spread over six independently
shippable steps.

### The real costs

1. **A second thing that can be stale.** Today the dashboard is the
   scheduler's memory and is never wrong about the present. After step 1 it
   is a projection of a log, and it lags by up to one flush. Every "is it
   running right now" question becomes a question with a freshness answer
   attached. **[inferred]** This is the cost the owner will feel first.

2. **The operational surface roughly doubles before it triples.** Commands
   that can be stuck, a lease that can be held by a dead node, a worker that
   is slow rather than down. The distributed plan already warns that phase 2
   "triples" this **[measured, plan L1066]**; steps 3 and 5 pay the first
   instalment. Each of those states needs a dashboard panel, which is more
   `server/ui` work than any step above costs in Go.

3. **Warm state is a per-process property.** The engine keeps compiled
   graphs and operator state in memory between updates **[measured]**. With
   one worker that is unchanged. With several, a pipeline that moves between
   workers pays a cold start: recompile plus a state load from the
   checkpoint. Placement must therefore be sticky by default — "the worker
   that ran this pipeline last" — and that is why step 5 says so.
   **[inferred from `engine/serve.go:103-109`.]**

4. **Test matrix.** Every control test runs combined and split. This is
   cheaper than the distributed plan's matrix because there is no partition
   count and no byte-identity requirement on *control* output, but it is not
   free, and `make check` already runs `-race` **[measured, AGENTS.md]**.

5. **One API meaning changes.** `/healthz` and `/readyz` are a scheduler
   probe today (§1.3b). Anything watching them in a deployment will have to
   be re-pointed. Step 6 should be a release note, not a silent change.

### What would be a mistake

- **Writing a second model builder.** If the detached workspace gets its own
  code path for turning events into updates, the two will drift and the
  dashboard will mean different things in the two deployments. One builder,
  two sources (§2.3).
- **Splitting at the epoch grain now.** That is phase 2 and it requires the
  `runner.go` split, the spine and partitioning. The update grain buys the
  owner's stated goal at a small fraction of the cost (§2.5, item 3).
- **Letting "combined" become a compatibility mode.** It is the default and
  it must stay the path everything is tested on. The moment the split path
  is the real one and combined is emulation, single-machine users start
  paying for a cluster they do not have.

---

## Appendix A — Draft ADR (not ratified)

> **Status of this appendix.** This is a *draft*. ADRs are ratified by the
> owner, not by an agent. Nothing has been written to
> `plans/architecture/`. The number `ADR-0016` is the next free number:
> `DECISIONS.md` lists up to ADR-0015 **[measured]**.
>
> **One question for the owner before this is ratified.** ADR-0010 ("Run
> pipelines as one long-lived process with an embedded dashboard, API and
> metrics", Accepted, Operations) considered and rejected "Option B.
> Separate control plane and workers" on the grounds that "distribution is
> phase 5" **[measured, `plans/architecture/2026/2026-12.md:551`]**, and its
> follow-on work says "distributed execution (phase 5) would need a new ADR"
> **[measured, L572]**. I have drafted this as a *new* record that takes up
> that named follow-on, **not** as a superseding one, because ADR-0010's
> decision — one process, scheduler driving the engine through its public
> API — remains the default and is not reversed. If the owner reads the
> addition of a split deployment as a change of direction rather than an
> extension, then per the DECISIONS.md rules this must instead set
> `Supersedes: ADR-0010`, and ADR-0010's status and `Superseded by` field
> must be edited in the same change. That is the owner's call.
>
> **Ratifying this touches four files, not one** **[measured, from
> `DECISIONS.md` and `TEMPLATE.md`]**: the record itself in
> `plans/architecture/2026/2026-12.md`, a row in
> `plans/architecture/2026/INDEX.md`, a row in the Operations table of
> `plans/architecture/DECISIONS.md`, and the informal "Key decisions" table
> in `docs/ARCHITECTURE.md`. `docs/ARCHITECTURE.md` needs a second edit
> anyway whenever step 1 lands: its layering paragraph says "`observe`
> records `engine` events; `schedule` drives `engine`" **[measured,
> `docs/ARCHITECTURE.md:101-106`]**, which becomes true only within one
> process. Its own header asks for exactly that upkeep. The one sentence in
> that paragraph worth protecting word for word is "**The engine does not
> import any of them**" — it is still true, and it is the property that
> makes this whole plan cheap.

```markdown
## ADR-0016 — Separate the workspace from compute; combined remains the default

- **Status:** Proposed
- **Date:** 2026-12-10
- **Domain:** Operations
- **Confidence:** Medium
- **Supersedes:** None
- **Superseded by:** None

### Context

ADR-0010 put the scheduler, the run model, the HTTP API and the dashboard in
one process with one long-lived engine. That is still the right default: one
binary, no deployment, warm operator state between updates, and a served
one-row update in 13 to 21 ms.

ADR-0010 also considered and rejected, in writing, "Option B. Separate
control plane and workers — For: scales out. Against: distribution is phase
5; much more to build and run." This record re-opens that option, so it owes
an account of what changed rather than a fresh argument.

Three things changed. The distributed compute plan now exists and shows that
the engine's exactly-once protocol needs no change to run on many machines,
because object storage is already the arbiter. ADR-0010's confidence was
recorded as Medium — "would not be surprised to revisit" — so revisiting is
sanctioned by the record itself, not a reversal of a settled call. And
ADR-0010's own follow-on work says distributed execution "would need a new
ADR". What has *not* changed is Option B's stated cost, "much more to build
and run": that cost is real, and it is why combined stays the default rather
than a compatibility mode.

Two pressures have appeared since.

The owner wants the workspace to become a front end that orchestrates compute
nodes, in the shape of a Databricks or Spark cluster, while staying a single
binary for everyone who does not need that.

The distributed compute plan's phase 2 introduces a headless orchestrator and
N workers. Its §7 lists `observe`, `schedule`, `server` and `internal/cli` as
untouched by every phase, and also says the dashboard work for phase 2 "is
not costed in this plan". Both cannot be true. Phase 2 cannot ship with a
dashboard that only works when it shares memory with the scheduler.

Today the coupling is total above the engine. `engine` imports nothing from
`observe`, `schedule` or `server`, but `observe` builds its entire model from
the `engine.OnEvent` callback; `schedule` holds the engine in a struct field
and implements pause, resume, run, full refresh and cancel as mutations of
in-memory structs that no restart recovers; and `server` makes 46 direct
calls into the live scheduler, recorder, metric registry and sampler,
including one HTTP GET that recompiles a pipeline and writes scheduler state.

The architecturally significant requirement: the view and the control of a
pipeline must not require being in the same process as the pipeline.

### Options considered

| Option | For | Against |
|--------|-----|---------|
| A. **(chosen)** Three roles — workspace, orchestrator, compute node — with durable state in storage and a thin wire API for dispatch and liveness. Combined in one process stays the default and uses the same code paths with local transports. | Ships in small steps; fixes real bugs on the way (pause survives a restart, a dashboard works against a cold lake); no second implementation; phase 2 inherits the control plane instead of inventing one | Dashboard data becomes a projection of a log and can lag; the operational surface grows before any user asks for a cluster |
| B. Keep one process; let phase 2 build its own control plane and dashboard later | Nothing to do now | Phase 2 is the worst time to design a control plane — it would be designed under the pressure of partitioning and shuffles, and today's dashboard would be rewritten rather than extended |
| C. Split the process now with no shared contract: a separate UI process that polls the existing HTTP API of a server process | Quick | The server process still owns the engine, so nothing is actually separated; it adds a hop and solves none of the coupling |
| D. Split at the epoch grain immediately, as the distributed plan's phase 2 specifies | One cut instead of two | Requires splitting `engine/runner.go` (1201 lines, the hardest file in the repo), the disk-backed spine and partitioning, none of which the owner's goal needs; and it spends phase 1's go/no-go gate before phase 1 has run |

### Decision

Option A. The system has three roles.

- A **workspace** owns the UI, the JSON API, the catalog and auth. It holds
  no engine and no operator state. It can run against a storage URL alone.
- An **orchestrator** owns triggers, control commands, leases and placement.
  By default it runs inside the workspace process.
- **Compute nodes** run the engine and own every durable write: offsets,
  commits, state manifests, table logs and the event log.

Durable state crosses between roles through storage, claimed with
`storage.Bucket.PutIfAbsent`, which already arbitrates the epoch protocol. A
wire API exists only for dispatch, live status and (later) row exchange; it
is an optimization over a storage record that remains the truth, so losing a
call costs latency, never correctness.

`stream serve` keeps today's behaviour and remains the default and the
primary tested path. A split deployment runs the same code with remote
transports substituted for local ones — never a second implementation of the
run model, the scheduler or the API.

The split is made at the **update** grain, not the epoch grain. The
distributed plan's phase 2 refines the compute side to the epoch grain later
without changing how an assignment travels.

**Tradeoff accepted:** the dashboard stops being the scheduler's memory and
becomes a projection of the durable event log, so it can lag by up to one
flush and the event log must stop being best-effort. We also accept a larger
operational surface — commands, leases, node liveness — in the default
single-process deployment, where it buys nothing except the ability to grow.

### Consequences

- **Positive:** a dashboard can be opened on a lake nothing is computing;
  pause and other desired state survive a restart, which they do not today;
  control actions become auditable; the distributed plan's phase 2 inherits a
  working control plane instead of designing one under pressure; the engine,
  the dataflow, the table format and the entire user-facing API are untouched.
- **Negative:** live status gains a freshness delay; the event log must
  become reliable enough to be the only input to the view, which is new work
  in the engine; two processes can disagree, and a duplicated dispatch costs
  a wasted update; a pipeline that moves between nodes pays a cold start, so
  placement must be sticky; `/healthz` and `/readyz` change meaning.
- **Follow-on work:** the distributed plan's §7 "untouched" table must move
  `observe`, `schedule`, `server` and `internal/cli` into "disturbed" and
  point at the separation plan; the role-naming question
  (`stream workspace` + `stream worker` versus `stream serve --role`) must
  be settled; the metrics audit on `feat/metrics-parity` must mark every
  metric as derivable from the event log, derivable from the table logs, or
  live-only; `docs/ARCHITECTURE.md`'s layering paragraph must stop
  describing the in-process wiring as the only wiring.

### Related

- [Control plane separation plan](../../development/2026-12-10-control-plane-separation.md)
- [Distributed compute plan](../../development/2026-12-09-distributed-compute-plan.md), phase 2
- ADR-0010 (one long-lived process), whose named follow-on this takes up
- ADR-0003 (exactly-once epoch protocol), ADR-0011 (one flush per epoch),
  ADR-0013 (public only when users need it)
```

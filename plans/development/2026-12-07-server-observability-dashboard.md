# Server mode, observability and dashboard

- **Date:** 2026-12-07
- **Status:** Built (wave D). The live dashboard review in §6 is still open.
- **Branch:** `feat/engine-foundation`
- **Builds on:** `2026-12-07-stream-engine-foundation.md` and
  `2026-12-07-dynamic-rows-and-sql.md`

## 1. What the user expects (2026-12-07)

1. **It runs as a long-lived streaming service**, not only as a one-off batch.
   The service always runs. It checks every source for new input (new files,
   new commits on upstream tables, later new Kafka offsets or CDC events) on a
   schedule, processes what arrived, and waits again.
2. **Zero-Go setup:** someone drops SQL files into a folder, writes a small
   config file and runs one binary. Tables are created and kept up to date
   automatically.
3. **Go setup:** the same service, dashboard and metrics, but with pipelines
   compiled into the user's own Go program. Pipelines registered in Go appear
   exactly like SQL-defined ones.
4. **A dashboard with Databricks-style visibility:**
   - every pipeline;
   - every run ("update") and every incremental load;
   - the pipeline graph (bronze → silver → gold), with each table as a task;
   - for each task: how long it took, rows read and written, expectation
     results, schema changes, and the actual expressions and plan it runs.

## 2. How someone uses it

### 2.1 With config and SQL, no Go

```
my-lake/
├── stream.yaml
└── pipelines/
    ├── ingest/     bronze.sql  users.sql
    └── analytics/  silver.sql  gold.sql
```

```yaml
# stream.yaml
name: shop
storage: s3://lake/shop            # or ./data for local
checkpoints: s3://lake/_checkpoints

pipelines:
  - name: ingest
    sql: pipelines/ingest           # every *.sql in the folder
    trigger: { every: 30s }         # check sources every 30 seconds
  - name: analytics
    sql: pipelines/analytics
    trigger: { every: 1m }

server:
  address: 127.0.0.1:8081           # the default: this machine only
  dashboard: true
  metrics: true                     # Prometheus at /metrics
```

```
$ stream serve            # runs forever; Ctrl-C or SIGTERM shuts down cleanly
$ stream run --once       # process what is there, then stop (CI, cron, backfills)
$ stream validate         # parse, bind and print every table's schema and plan
```

### 2.2 In Go, compiled in

```go
srv := server.New(
    server.Pipelines(ingest, analytics),     // built with the dynamic Go API or p.SQL
    server.Checkpoints("s3://lake/_checkpoints"),
    server.Address("127.0.0.1:8081"),
    server.Dashboard(), server.Metrics(),
)
log.Fatal(srv.Run(ctx))                      // same service, dashboard and API as `stream serve`
```

`server.FromConfig("stream.yaml")` also works, and Go and SQL pipelines can be
mixed in one service.

## 3. The run model: what the dashboard shows

This follows the Databricks vocabulary, so the screens read the same way.

| Concept | Meaning here |
|---|---|
| **Pipeline** | A named graph of tables, from one SQL folder or one Go `Pipeline`. |
| **Update** | One run of a pipeline: one epoch, or a full refresh, or a recompute by difference. It has an id, a cause (schedule, new data, manual, schema change, upstream refresh), a state (queued, running, completed, failed, canceled), a start time and a duration. |
| **Flow (task)** | One table's work inside an update, such as `read bronze`, then `page_views`, then `views_per_day`. Each flow records its stages (plan, read sources, compute, write, checkpoint) with their durations, rows read, rows written (+ and −), bytes, expectation pass and fail counts, schema changes, and its recompute decision (none, grow, recompute by difference, breaking). |
| **Operator** | One node in a flow's compiled plan (scan, filter, project, join, aggregate, CDC). Each has its rows in and out, time spent, and state size. Its **expression text** comes from the normalized SQL printer or the Go API's explain output. |
| **Source status** | For each source: last check, last new input, and **backlog**, which is how many files or versions are waiting. |

All of this is written to the existing event log (`<checkpoints>/<pipeline>/events/`)
so history survives restarts. A bounded in-memory index serves the
dashboard quickly.

## 4. Components

### 4.1 Always-on scheduler (`engine`)

- **Triggers:**
  - `every: <interval>` polls sources and runs an update when anything is new;
  - `continuous` runs back-to-back updates with a short idle wait;
  - `cron: "..."` is our own cron parser;
  - `manual` runs only from the API or dashboard;
  - `once` is for the CLI.
- **Per-source polling** is cheap when nothing changed: the file source lists
  only after the last seen key where the storage backend allows it.
  Change-feed sources read only the `_last` hint.
- **Upstream-triggered runs:** when pipeline A commits a table that pipeline B
  reads, B is woken up at once instead of waiting for its next poll.
- **Control:** pause, resume, run now, full refresh, and cancel the running
  update. A cancel stops between steps, never inside a commit.
- **Clean shutdown on SIGTERM:** the current update finishes or is abandoned
  safely (the exactly-once protocol makes either case safe), the server
  drains, and the process exits 0.
- **Health:** `/healthz` (the process is alive) and `/readyz` (checkpoints are
  loaded and no pipeline is stuck failing), for Kubernetes and Docker.

### 4.2 Observability (`observe`, new)

- **Run model** (§3) recorded by the engine through one small interface, so the
  engine does not depend on the server.
- **Metrics:** our own small metrics library (counters, gauges, histograms with
  fixed buckets), exposed in the Prometheus text format at `/metrics`.
  - Examples: `stream_update_duration_seconds{pipeline,cause}`,
    `stream_flow_rows_written_total{pipeline,table,sign}`,
    `stream_expectation_failed_total{pipeline,table,expectation}`,
    `stream_source_backlog{pipeline,source}`, `stream_state_bytes{pipeline,node}`,
    `stream_pipeline_state{pipeline,state}`.
  - Standard library only, so we write the exposition format ourselves.
- **Traces:** every update is a span tree (update → flow → stage → operator),
  stored with the update and drawn by the dashboard as a timeline. Exporting
  to OpenTelemetry (OTLP over HTTP/JSON, hand-written) is a later option.
- **Logs:** `slog` with `pipeline`, `update_id` and `table` attributes on every
  line.

### 4.3 Server and API (`server`, new; `net/http` only)

| Endpoint | Returns or does |
|---|---|
| `GET /api/pipelines` | Every pipeline: state, trigger, last update, backlog |
| `GET /api/pipelines/{p}` | The graph (tables and edges), sources, config |
| `GET /api/pipelines/{p}/updates?before=&limit=` | Update history, paged |
| `GET /api/pipelines/{p}/updates/{id}` | One update: flows, stages, operators, timings, rows, expectations, schema changes, errors |
| `GET /api/tables/{p}/{t}` | Schema and its history, versions and commits, row counts, the plan and its expressions |
| `GET /api/tables/{p}/{t}/preview?limit=` | Current rows from a snapshot read, with a capped limit |
| `GET /api/events` | Server-Sent Events: live updates for the dashboard |
| `POST /api/pipelines/{p}/run`, `/full-refresh`, `/pause`, `/resume`, `/cancel` | Control |
| `GET /metrics`, `/healthz`, `/readyz` | Monitoring |

- **Security defaults:** listen on 127.0.0.1. An optional bearer token
  (`server.token` / `STREAM_TOKEN`) protects everything except the health
  endpoints. The control endpoints need the token whenever the server listens
  on a non-loopback address, so a dashboard never exposes write actions to the
  network by accident.

### 4.4 Dashboard (`server/ui`, embedded with `embed.FS`)

- **Plain HTML, CSS and JavaScript:** no npm, no build step, and nothing
  third-party. It works offline and the binary needs no other files.
- **Pipelines page:** every pipeline with its state, last update, next
  scheduled check, backlog, and a sparkline of rows per update.
- **Pipeline graph:** an SVG of tables and their edges (bronze → silver →
  gold), laid out by our own layered layout. Nodes are coloured by the state
  of the latest update. Hovering a node shows its rows and duration; clicking
  opens the table.
- **Update detail:** a timeline (Gantt chart) of every flow and its stages in
  that update, like Databricks' update view, with rows, expectations, schema
  changes and errors for each flow. Expanding a flow shows its operators
  together with their expressions.
- **Table page:**
  - schema and schema history ("`seq` added in update 14");
  - version history;
  - expectation charts over time;
  - the plan and its expressions;
  - a data preview.
- **Event log:** filterable live event stream.
- **Controls:** run now, pause/resume, full refresh (asks for confirmation).
- **Live updates** come over SSE. When the browser reconnects, it catches up
  from the API.

### 4.4.1 Dashboard requirements (user, 2026-12-07)

The panel must read like a Databricks pipelines and workloads view:

- **A DAG on every pipeline page and on the overview page:**
  - an all-pipelines graph showing the dependencies between pipelines;
  - each pipeline's table graph (bronze → silver → gold);
  - live state colours: idle, queued, running, completed, failed,
    recomputing;
  - edges labelled with rows moved in the last update.
- **A workloads panel:** everything running right now, with each pipeline's
  current update and its running flows, a progress indicator, elapsed time,
  and what is queued next or waiting for its schedule.
- **All pipelines:** their state, trigger and next check, last update result,
  backlog, and throughput sparklines.
- **Metrics on the dashboard itself**, not only at `/metrics`:
  - **Resource use:** process CPU, heap and RSS memory, GC pauses and
    goroutines (from `runtime/metrics`), and operator state size for each
    pipeline and each node, as charts over time.
  - **Tables:** row count, size on disk (data bytes and file count), versions,
    the time of the last commit, and growth over time.
  - **Updates:** duration, rows per second, rows added and removed, retries,
    and whether a table was **recomputed** (no-op, schema grow, recompute by
    difference, full refresh) with the reason, plus expectation pass and fail
    rates.
  - **Sources:** backlog over time, time since new input was last seen, and
    poll latency.
- **Charts:** our own small SVG chart helpers (line, bar, sparkline). There
  are no chart libraries, because of the stdlib-only, no-build-step rule.

### 4.5 Config (`config`, new)

- `stream.yaml` is read by **our own parser for a strict YAML subset**:
  mappings, sequences, scalars, comments, quoted strings and flow-style
  `{ }`/`[ ]`, but no anchors, tags or multi-documents. The reason is the
  stdlib-only rule. A JSON config (`stream.json`) is also accepted.
- `${ENV_VAR}` expansion works for secrets and per-environment URLs.
- Unknown keys are errors, with their line numbers, so a typo is never
  silently ignored.
- `stream validate` checks the config together with every SQL file.

## 5. Work breakdown (wave D)

| Workstream | Owns | Notes |
|---|---|---|
| D1. **Scheduler and run model**: triggers, wake-ups from upstream commits, control, clean shutdown, recording the run model | `engine/`, `observe/` | builds on the wave B/C engine |
| D2. **Server, API and metrics**: HTTP API, SSE, `/metrics`, health, auth | `server/` (not `ui`) | depends on the D1 interfaces; can start once the run model types exist |
| D3. **Dashboard**: embedded UI, graph layout, timeline, table pages | `server/ui/` | builds against D2's API, using recorded fixtures to start early |
| D4. **Config and CLI**: the YAML-subset parser, `stream serve`, `stream run`, `stream validate`, `server.FromConfig` | `config/`, `cmd/stream/` | extends the wave C CLI |
| D5. **End-to-end and review**: a test that starts `stream serve` on a temp folder, drops files, and asserts through the API that updates, flows and metrics appear; a browser check of the dashboard; an independent review | `e2e/` | |

## 6. Done criteria

- [x] `stream serve` with the §2.1 folder runs indefinitely. Dropping a new
      JSON file is picked up at the next check. The update shows in the
      dashboard with each table's flow, timings and rows. *(e2e
      `TestServeMedallionDays`, through the API that the dashboard reads.)*
- [x] The same service runs from Go (§2.2), mixing a Go-API pipeline and a SQL
      pipeline. *(e2e `TestServeMixedGoAndSQL`: a Go-API pipeline reads a
      table of the SQL medallion pipeline in one `server.New`.)*
- [x] The day-2 `seq` scenario shows in the dashboard as a schema change on
      bronze ("column added") and as a recompute decision on each downstream
      table. *(e2e `TestServeMedallionDays`, days 2 and 3.)*
- [x] `/metrics` scrapes cleanly; the metric names in §4.2 exist. *(e2e
      `TestServeMonitoring`.)*
- [x] SIGTERM during an update leaves the tables exactly-once correct after a
      restart (tested). *(e2e `TestServeStopMidUpdate`.)*
- [x] The dashboard works offline from the single binary; there are no
      external requests. *(e2e `TestServeMonitoring` checks every embedded
      file for external URLs.)*
- [x] **Live dashboard review.** An agent starts `stream serve` with the
      example pipelines on a free port. Port 8080 is in use by the user, so it
      checks first and uses 8081 or the next free port. It drives real data
      through the service, including the day-2 `seq` schema change and a
      recompute. It opens the dashboard in a real browser and reviews every
      page against §4.4 and §4.4.1, with screenshots. It reports visual and
      functional defects, and they are fixed before the wave is committed.
      *(Two review rounds on 2026-12-07. The first found 12 defects, among
      them wrong row counts for tables with removals. The second confirmed
      all 12 fixed and found 5 minor ones. Four were fixed before the commit. The fifth, two decision events for one table when a column arrives mid-update, is accurate history and stays. Not
      covered: real narrow windows, because the browser kept a 2000 px
      viewport, and typing a token into the dashboard's token form.)*

## 7. What changed during the build

The build kept the plan's shape. These points differ from the text above,
or were decided while building.

- **The scheduler is in package `schedule/`, not `engine/`** (§4.1). It
  drives the engine through its public API only.
- **A long-lived engine.** The scheduler holds one engine for every
  pipeline. Each update is one `Engine.RunPipeline` call, and
  `Engine.Stop` ends the running updates at a safe point. Between updates
  the engine keeps each pipeline's compiled graph and operator state in
  memory, so an update reads only what is new.
- **An explicit storage opener.** Credentials for S3 are given with a
  `storage.Opener` (built by `s3.Opener`), not read from a process-wide
  setting. It is passed with `stream.Opener` (a pipeline),
  `engine.WithOpener` (the engine's checkpoints) and `server.Opener` (the
  server's table reads and update history). `stream.yaml` builds one from
  its `s3:` section, whose secrets must be `${VAR}`. We rejected a global
  default (such as `s3.SetDefaults`): a library-level global breaks two
  configs with different credentials in one process.
- **One auth environment variable: `STREAM_TOKEN`.** The config key is
  `server.auth_token` (not `server.token`). A placeholder token such as
  `<redacted>` is an error.
- **The dashboard's static files need no token; the API does.** The HTML,
  JavaScript and CSS hold no data, so a browser loads them. On a 401 the
  dashboard asks for the token, keeps it for the browser session and sends
  it as a bearer header (and as `?token=` only for the SSE stream).
  `/api/*` and `/metrics` need the token; `/healthz` and `/readyz` do not,
  and they return only a status word. The reason a server is not ready is
  in `/api/info`.
- **Live row counts for each table version.** Each commit in the table
  log records the number of live rows after it. The dashboard shows row
  counts for each version without reading the data.
- **`NodeEvent.Origin`.** In a recompute by difference, a node that did
  not run says where its output came from: `stored_table_rows` (a kept
  table read from storage) or `skipped`.
- **Unknown numbers are `null`** in the API, not 0. For example, the row
  count of a table version from before row counts were recorded is null.
- **Bounded history.** An update keeps its first 50 and its last 50 epochs
  in detail; the epochs between are folded into one summary. A long
  backlog therefore costs the same per epoch. The update history is also
  limited by `history.max_updates` and `history.retention`.
- **`server.FromConfig` takes a loaded config** (`config.Load` or
  `config.Discover`), not a file name (§2.2).

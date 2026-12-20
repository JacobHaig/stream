# Server API

The JSON API of `stream serve` and `server.New(...).Run(ctx)`. The Go types
are in [`observe/model.go`](../observe/model.go); this file lists every
endpoint with an example. Examples are under [`internal/ui/fixtures/api/`](internal/ui/fixtures/api/), one file per
path (the URL tree is mirrored, the query string dropped). Responses from a
real run are under `internal/ui/fixtures/api/recorded/` (`/api/x` is `recorded/x.json`,
plus `events.sse`): the SQL medallion pipeline ("medallion") of the test
scenario `internal/scenario/pageviews` over its four days, with a Go
pipeline "reports" that reads `page_views_slim`. Both first wait for input (no files yet); day 2 adds
`seq`; day 3 restarts the service with the edited silver.sql (recompute by
difference); day 4 deletes bob; then a manual run of reports, a full refresh
of medallion, and a file that is not JSON, so medallion's last update failed. The
project folder is shown as `/srv/shop`. Regenerate them with
`STREAM_RECORD_FIXTURES=1 go test ./server -run TestRecordFixtures`.
- Triggers are `{"kind": "every", "every": "10s"}`, `{"kind": "continuous"}`,
  `{"kind": "cron", "cron": "0 6 * * *", "timezone": "Europe/Paris"}`
  (timezone absent means the server's local zone), `{"kind": "manual"}` or
  `{"kind": "once"}`.

Conventions:

- JSON names are `snake_case`. Times are RFC 3339 UTC strings. Durations are
  milliseconds (`*_ms`). Update ids are **strings of digits** (`"18"`), per
  pipeline, counting up from 1 and kept across restarts. An id is never
  given to two updates. A run that found nothing to do (a check with no
  new input, a repeated wait) is not kept, so ids can have gaps; the run
  at service start is kept even when it finds nothing.
- Errors: a non-2xx status with `{"error": "message"}`.
  404 for an unknown pipeline, table or update; 400 for a bad parameter;
  401 without a valid token; 403 for a control action on a read-only server
  or a request the token's role does not allow (see "Roles");
  409 for a `cancel` with no update running or queued; 503 for a control
  action while the service is not running (starting or shutting down).
  Every other control action returns 202 when accepted, even when it
  changes nothing (pausing a paused pipeline, resuming a running one).
- Auth: when a token is set (`server.Token`, config `server.auth_token`, or
  `STREAM_TOKEN`, named `default`; and `server.NamedToken`, config
  `server.tokens`, each with its own name), every endpoint
  except `/healthz` and `/readyz` needs `Authorization: Bearer <token>`.
  The name of the token is the **actor**: control actions, settings
  changes and deploys record it in their events (`actor`), in the update
  they queue (`Update.actor`) and in the settings history. A server
  without tokens records the actor `anonymous`; what the service does on
  its own (a schedule, new data, an upstream) has no actor. Each update
  also records the **identity** it ran as (`Update.run_as`, and
  `run_as` on its `run_started` event): what its SQL could read,
  whoever asked for it (see "Identities"). The
  SSE endpoints (`/api/events` and `/api/inspect/{p}/tap`) also accept
  `?token=` because `EventSource` cannot send headers. Without a token, a server that listens on a non-loopback address
  is read-only: control POSTs return 403, unless `server.AllowUnauthenticated()`
  (config `server.allow_unauthenticated`) is set. Each token has a
  **role**, and each route needs one: see "Roles".
- Engine decisions (`decision.kind`) are the engine's words: `new`,
  `unchanged`, `schema_grew`, `recompute`, `new_data_only`, `breaking`,
  `full_refresh` (a full refresh rebuilt the table: reason
  `full refresh requested` on the pipeline asked for, `full refresh of
  upstream <pipeline>` on the ones downstream of it), `keep` (an input
  changed, but not the rows this table reads: it keeps its rows and
  state and is not computed again).
- Planned changes (see "Planned changes") carry an `action` and a
  `category` per table.
- Update causes: `schedule`, `new_data`, `manual`, `startup`, `upstream`,
  `full_refresh`, `once`, `run`.
- Update states: `queued`, `running`, `completed`, `failed`, `canceled`,
  `waiting` (the input is not there yet; not a failure).
- Pipeline states: `idle`, `queued`, `running`, `waiting`, `paused`,
  `failed`, `completed` (a once pipeline that finished), `stopped`.
- Graph node `status`: `idle`, `queued`, `running`, `completed`, `failed`,
  `recomputing`, `skipped`.

| Method and path | Returns (Go type) |
|---|---|
| `GET /api/info` | `ServerInfo` |
| `GET /api/compute` | Serving process and CPU capacity |
| `GET /api/pipelines` | `PipelineList`: every pipeline plus the links between pipelines |
| `GET /api/pipelines/{p}` | `PipelineDetail`: graph, sources, config |
| `GET /api/pipelines/{p}/updates?before=&limit=` | `UpdateList`, newest first, without flows (limit default 50, max 500) |
| `GET /api/pipelines/{p}/updates/{id}` | `Update` with `flows`, `spans` and `events` |
| `GET /api/pipelines/{p}/quality` | the quality dimensions of every table, see "Quality dimensions" |
| `GET /api/pipelines/{p}/checks?limit=` | `Checks`: the pipeline's check runs, newest first (limit default 20, max 200) |
| `POST /api/pipelines/{p}/checks/run?table=` | `CheckRun`: the gates measured again over the stored tables (role: operator) |
| `GET /api/tables/{p}/{t}` | `Table`: schema, schema history, versions, stats, plan, decisions, history |
| `GET /api/tables/{p}/{t}/preview?limit=` | `Preview` (limit default 100, max 1000) |
| `GET /api/tables/{p}/{t}/tags` | the table's tags: names for versions that clean-up keeps, see "Tags and diffs" |
| `POST /api/tables/{p}/{t}/tags` | create a tag (role editor); returns the tag, see below |
| `DELETE /api/tables/{p}/{t}/tags/{name}` | delete a tag (role editor) |
| `GET /api/tables/{p}/{t}/diff?from=&to=&key=&sample=` | a keyed diff of two versions: counts and a sample of each group, see below |
| `GET /api/catalog` | `catalog.Tree`: every catalog with its schemas and tables |
| `GET /api/catalog/{c}` | `catalog.CatalogView`: one catalog with its schemas |
| `GET /api/catalog/{c}/{s}` | `catalog.SchemaView`: one schema with its tables |
| `GET /api/catalog/{c}/{s}/{t}` | `catalog.Details`: columns, schema history, versions, stats, lineage |
| `GET /api/catalog/{c}/{s}/{t}/preview?limit=` | `catalog.Preview` (limit default 100, max 1000) |
| `GET /api/lineage` | `server.LineageGraph`: the column lineage of every table, and which source reads which table |
| `GET /api/lineage/{p}/{t}` | `lineage.Table`: one table's columns and what each depends on, one hop deep |
| `GET /api/lineage/{p}/{t}/trace?column=` | `server.LineageTrace`: one column followed back to its sources |
| `GET /api/lineage/{p}/{t}/impact?column=` | `server.LineageImpact`: every column that depends on one; `{t}` is a table or a source of the pipeline |
| `GET /api/lineage/{p}/{t}/versions/{n}` | `lineage.Version`: the epochs and files behind version `n`, and its contract |
| `GET /api/workloads?since=&before=&limit=` | `Workloads`: running, queued, waiting, scheduled, recent |
| `GET /api/metrics?since=` | `MetricSeries`: runtime, table, state and source series (`since` is RFC 3339 or unix ms) |
| `GET /api/log?pipeline=&type=&level=&update=&limit=` | `Log`: event log, newest last (limit default 200, max 2000) |
| `GET /api/events` | Server-Sent Events, see below |
| `GET /api/inspect/{p}/nodes` | the nodes of a pipeline's graph, and the epochs it remembers |
| `GET /api/inspect/{p}/nodes/{node}/rows?source=&epoch=&side=&limit=` | `inspect.Rows`: the rows at one node |
| `GET /api/inspect/{p}/nodes/{node}/compare?source=&epoch=&limit=` | `inspect.Comparison`: rows in beside rows out |
| `GET /api/inspect/{p}/nodes/{node}/profile?source=&epoch=` | `inspect.ProfileSet`: one profile per output column |
| `GET /api/inspect/{p}/tap?nodes=&rows=&profiles=` | Server-Sent Events, one frame per epoch, see below |
| `POST /api/inspect/{p}/preview` | `inspect.Report`: every step of a bounded run that writes nothing |
| `POST /api/editor/preview` | the same shapes, over the document on the editor's canvas |
| `GET /api/pipelines/{p}/settings` | the pipeline's settings: from stream.yaml, saved, and in effect, with the source of each, see below |
| `PUT /api/pipelines/{p}/settings?dry_run=&full_refresh=&reason=` | save settings (role editor); returns what changes, see below |
| `DELETE /api/pipelines/{p}/settings?dry_run=&full_refresh=&reason=` | forget the saved settings, so stream.yaml applies again (role editor) |
| `GET /api/pipelines/{p}/settings/history` | every saved version of the settings, newest first, see "Settings history" |
| `GET /api/pipelines/{p}/settings/history/{version}` | one saved version |
| `GET /api/pipelines/{p}/settings/diff?from=&to=` | what changed between two versions, field by field |
| `POST /api/pipelines/{p}/settings/rollback?dry_run=&full_refresh=` | save an old version again (role editor) |
| `GET /api/pipelines/{p}/settings/patch` | the stream.yaml keys that promote the saved settings into the file, see "Drift and promotion" |
| `GET /api/settings/drift` | every pipeline whose saved settings differ from stream.yaml, see "Drift and promotion" |
| `POST /api/pipelines/{p}/run` | `ControlResult`: queue an update now (cause `manual`); an optional body runs once with other settings, see below |
| `POST /api/pipelines/{p}/full-refresh` | `ControlResult`: queue a full refresh (and of its downstreams) |
| `POST /api/pipelines/{p}/pause` | `ControlResult`: no new updates; a running one finishes |
| `POST /api/pipelines/{p}/resume` | `ControlResult` |
| `POST /api/pipelines/{p}/cancel` | `ControlResult`: stop the running update (it resumes safely from its checkpoint) |
| `GET /api/pipelines/{p}/backfills` | the pipeline's backfills, newest first, see "Backfills" |
| `GET /api/pipelines/{p}/backfills/{id}` | one backfill, with one row per value |
| `POST /api/pipelines/{p}/backfills` | start a backfill over parameter values, or a dry run (role editor), see "Backfills" |
| `POST /api/pipelines/{p}/backfills/{id}/cancel` | cancel a running backfill (role editor) |
| `POST /api/pipelines/{p}/backfills/{id}/resume` | run the values of a stopped backfill that did not complete (role editor) |
| `GET /metrics` | Prometheus text format 0.0.4 |
| `GET /healthz` | `200 ok` while the process serves |
| `GET /readyz` | `200 ready`, or `503` with the reason: checkpoints not loaded yet, or a pipeline failing |
| `GET /` and other paths | the dashboard (`server/internal/ui`), `index.html` for client routes |

## GET /api/compute

This read uses the same authentication as `/api/info`. It describes the
process that answered, including `now`, `os`, `arch`, `logical_cpus`,
`gomaxprocs`, `goroutines`, `gc_cycles`, `heap_bytes` and `mapped_bytes`.
The last figure includes space the Go runtime reserved. It does not
measure physical RAM or process RSS. Optional `memory_limit_bytes` is the
Go runtime soft target. Optional `engine_limit_bytes` is the configured
pipeline memory target from the project.

`pools` lists the compute pools (see "Pipeline settings"): `name`,
`description`, `parallelism`, `memory_bound`, `max_concurrent_updates`
(0: no limit), `running` (updates that hold a slot now), `queued`
(updates that wait for a slot), `pipelines`, and `maintenance`, the open
maintenance window that holds the pool (absent when none does). The pool
`default` is always there.

`maintenance` lists the maintenance windows of `stream.yaml`, in its
order, and where each stands:

```json
{"maintenance": [
  {"pool": "large", "cron": "0 2 * * SUN", "timezone": "Europe/Berlin", "duration_seconds": 7200,
   "reason": "database backup", "open": true, "since": "2026-12-20T01:00:00Z", "until": "2026-12-20T03:00:00Z",
   "next": "2026-12-27T01:00:00Z"},
  {"pipeline": "billing", "cron": "@daily", "duration_seconds": 900, "open": false, "next": "2026-12-21T00:00:00Z"}]}
```

A window holds a `pool` or one `pipeline`. It opens each time `cron`
matches, in `timezone` (absent: the server's zone), and stays open for
`duration_seconds`. `since` and `until` are set while it is `open`;
`next` is when the next one opens. While a window is open, the pipelines
it holds start no update by themselves: their requests wait and run when
it closes. An update that already runs or holds a queue place finishes,
and `run` and `full-refresh` still run. Each pipeline it holds gets a
`maintenance_started` and a `maintenance_ended` event, and the window a
`maintenance_started` and a `maintenance_ended` notice (see
"Notifications").

## GET /api/info

```json
{"name":"shop","version":"devel","now":"2026-12-07T15:41:58Z","started_at":"2026-12-07T15:24:40Z",
 "address":"127.0.0.1:8081","read_only":false,"auth":true,"checkpoints":"s3://lake/_checkpoints",
 "go_version":"go1.27.4","pipelines":2,"ready":true,"target":"prod","saved_settings":"allow",
 "caller":{"name":"bob","role":"operator","pipelines":["ingest"]}}
```

`target` is the target of stream.yaml the server runs (`--target` or
`STREAM_TARGET`); it is absent when none applies. `saved_settings` is
`refuse` when only stream.yaml counts (see "Drift and promotion").

`caller` is who asked: the name of the token (`anonymous` on a server
without tokens), its role, and, when the role applies to some pipelines
only, those pipelines. The dashboard uses it to turn off the controls
the caller cannot use. See "Roles".

## GET /api/pipelines

```json
{
  "now": "2026-12-07T15:41:58Z",
  "pipelines": [
    {
      "name": "ingest", "state": "running", "paused": false,
      "trigger": {"kind": "every", "every": "30s"},
      "next_check": null, "origin": "sql", "path": "pipelines/ingest",
      "upstreams": [], "downstreams": ["analytics"], "tables": 2,
      "table_kinds": {"streaming_table": 1, "auto_cdc": 1}, "sources": 1, "backlog": 3, "source_errors": 0,
      "last_update": {
        "pipeline": "ingest", "id": "23", "cause": "new_data", "trigger": "every 30s", "state": "completed",
        "queued": "2026-12-07T15:41:12.800Z", "started": "2026-12-07T15:41:12.822Z", "ended": "2026-12-07T15:41:14.391Z",
        "duration_ms": 1569, "epochs": [23], "rows": 24020, "rows_added": 22287, "rows_removed": 1733,
        "rows_read": 22976, "bytes_written": 0, "retries": 0, "expectations": {"passed": 4721, "failed": 17},
        "recomputed": [], "schema_changes": [], "flows_done": 2, "flows_total": 2, "progress": 1
      },
      "current_update": {"pipeline": "ingest", "id": "24", "state": "running", "elapsed_ms": 1900, "progress": 0.5, "...": "as above"},
      "queued": null,
      "waiting": null,
      "error": null,
      "history": [{"id": "22", "state": "completed", "cause": "new_data", "started": "2026-12-07T15:40:42Z", "duration_ms": 1300, "rows": 12000}],
      "state_bytes": 2048
    }
  ],
  "links": [
    {"from": {"pipeline": "ingest", "table": "page_views"}, "to": {"pipeline": "analytics", "table": "page_views"}, "rows": 506}
  ]
}
```

`table_kinds` counts the pipeline's tables by kind: `streaming_table`,
`materialized_view`, `auto_cdc` and `auto_cdc_history`. It is `{}` for a
pipeline with no tables, and its counts add up to `tables`.

`source_errors` counts the pipeline's sources whose last check or read
failed (the sources with an `error` in `GET /api/pipelines/{p}`). It goes
back to 0 when a read of the source succeeds.

`compute` is the name of the pipeline's compute pool. `run_override` is
`{"update_id": "3", "reason": "...", "since": "..."}` while the pipeline
runs the update of a run with its own settings (`POST .../run` with a
body); it is absent otherwise. The saved settings come back as soon as
that update ends.

`links[].to.table` is the name of the reading source (for SQL pipelines,
the table name it reads). `queued` is `{"reason": "...", "since": "...",
"pool": "large"}` while an update waits for a slot or for an upstream
refresh. `pool` is set when it waits for a slot of a compute pool, and
`reason` then says how full the pool is, such as `waiting for a slot in
pool large (1 of 1 in use, 2 waiting before it)`, or `waiting for a slot
of the service (...)` for the service's own limit. In a full pool the
updates go by `priority` (higher first), then in the order they arrived.

`priority` is the pipeline's priority in its pool (absent when 0).
`retries_stopped`, when set, says why the pipeline stopped trying a
failed update by itself (its `retries` setting): a `run`, a
`full-refresh`, a `resume` or a settings change starts it again.
`maintenance` is the open maintenance window that holds the pipeline, as
in `GET /api/compute`; it is absent when none does.

## GET /api/pipelines/{p}

The `Pipeline` fields, plus:

```json
{
  "now": "2026-12-07T15:41:58Z",
  "sources": [
    {"name": "ingest.page_views", "kind": "table", "path": "ingest/page_views",
     "last_check": "2026-12-07T15:41:49Z", "poll_ms": 28, "last_new_input": "2026-12-07T15:32:03Z",
     "backlog": 0, "backlog_unit": "versions", "offset": "version 34"},
    {"name": "page_view_files", "kind": "files", "path": "landing/views/",
     "last_check": "2026-12-07T15:41:49Z", "poll_ms": 3, "last_new_input": null,
     "backlog": 2, "backlog_unit": "files", "backlog_bytes": 48211, "offset": "12 files"}
  ],
  "graph": {
    "nodes": [
      {"id": "ingest.page_views", "name": "page_views", "kind": "external", "pipeline": "ingest",
       "layer": "source", "status": "completed", "rows": 1817, "rows_added": 46, "rows_removed": 0, "rows_last": 46,
       "duration_ms": 900, "backlog": 0, "backlog_unit": "versions"},
      {"id": "daily_views", "name": "daily_views", "kind": "materialized_view", "pipeline": "analytics",
       "layer": "silver", "status": "recomputing", "rows": 3907, "rows_added": 30, "rows_removed": 16, "rows_last": 46, "duration_ms": 1500,
       "decision": {"kind": "recompute", "reason": "input page_views was recomputed"}}
    ],
    "edges": [{"from": "ingest.page_views", "to": "daily_views", "rows": 506}]
  },
  "config": {"name": "analytics", "trigger": {"kind": "every", "every": "1m0s"},
             "checkpoints": "s3://lake/_checkpoints/analytics", "storage": "s3://lake/shop", "sql": "pipelines/analytics"}
}
```

Source nodes (`source`, and `external` nodes for another pipeline's table)
also carry the source's `backlog` (null when unknown), `backlog_unit` and
last check `error`, as in `sources`; a source whose check failed has status
`failed`.

Graph node numbers: `rows` is the table's live rows at its latest version
(null when unknown and for sources); `rows_added` and `rows_removed` are
what the latest update that ran the table added and removed, `rows_last`
their sum.

Node ids: a table of the pipeline is its name; a source is `source:<name>`;
a table of another pipeline is `<pipeline>.<table>`. `layer` is `source`
for sources and external tables, then `bronze`, `silver`, `gold` by depth
(deeper tables are `gold`).

Sources: `path` is the URL of a files source with its glob, or
`<pipeline>/<table>` for a table source. `backlog` is the number of files
(or table versions) waiting after the committed offset; `backlog_bytes` is
the size of the waiting files (or of the data files of the waiting
versions). Both are `null` when unknown (for example while a source cannot
be listed); the pipeline's `backlog` adds up the known ones. The API never
sends a sentinel such as -1 for an unknown number: unknown is `null`
(also `since_new_ms` in the metric series, and an operator's `node` when
it is fused into its parent). The `stream_source_backlog` gauge has no
series for a source whose backlog is unknown.

Use `null` checks, not `> 0`: a known backlog of 0 is `0`.

## GET /api/pipelines/{p}/updates?before=&limit=

```json
{"updates": [{"pipeline": "analytics", "id": "18", "state": "completed", "...": "Update summary"}],
 "before": "18"}
```

Pass `before` back to get the next (older) page; it is absent on the last
page.

## GET /api/pipelines/{p}/updates/{id}

The `Update` fields, plus `flows`, `spans` and `events`:

```json
{
  "pipeline": "analytics", "id": "3", "cause": "upstream", "state": "completed",
  "started": "2026-12-07T10:00:00.410Z", "ended": "2026-12-07T10:00:01.910Z", "duration_ms": 1500,
  "recomputed": ["daily_views"], "schema_changes": ["daily_views"],
  "rows_read": 1550, "bytes_read": 245295, "retries": 0, "failures": 0,
  "expectations": {"passed": 181, "failed": 0, "dropped": 0},
  "sources": [{"name": "page_view_files", "rows": 1550, "bytes": 245295, "read_ns": 610400000,
               "rows_per_sec": 2539.32, "offset": "12 files"}],
  "process": {"heap_bytes": 117289210, "peak_heap_bytes": 131072000, "mapped_bytes": 210069355,
              "alloc_bytes": 48234496, "alloc_objects": 310244, "gc_cycles": 3, "gc_pause_ns": 595059,
              "cpu_seconds": 2.41, "goroutines": 66, "rows_per_sec": 30.6},
  "flows": [
    {
      "table": "daily_views", "kind": "materialized_view", "layer": "silver", "state": "completed",
      "decision": {"kind": "recompute", "reason": "input page_views was recomputed"}, "recomputed": true,
      "start_ms": 12, "duration_ms": 1478, "progress": 1,
      "stages": [{"name": "plan", "start_ms": 12, "duration_ms": 3, "duration_us": 3120},
                 {"name": "read", "start_ms": 15, "duration_ms": 610, "duration_us": 610400},
                 {"name": "compute", "start_ms": 625, "duration_ms": 820, "duration_us": 820150},
                 {"name": "write", "start_ms": 1445, "duration_ms": 31, "duration_us": 31000},
                 {"name": "checkpoint", "start_ms": 1490, "duration_ms": 9, "duration_us": 9300}],
      "rows": 46, "rows_added": 30, "rows_removed": 16, "rows_read": 1550, "rows_computed": 181, "bytes": 18432,
      "bytes_data": 16384, "bytes_log": 2048, "files_added": 1, "files_removed": 0, "rows_total": 3907,
      "versions": [7], "dropped": 0,
      "expectations": [{"name": "valid_day", "policy": "drop", "rule": "day IS NOT NULL", "passed": 181, "failed": 0, "dropped": 0}],
      "schema_changes": [{"epoch": 3, "changes": ["compatible: add column \"seq\" int at 4"], "schema": "day date, page string, views int, users int, seq int"}],
      "operators": [
        {"id": 1, "kind": "table", "label": "daily_views", "inputs": [2], "node": 5, "rows_in": 46, "rows_out": 46, "time_ms": 0, "time_us": 410, "state_bytes": 0},
        {"id": 2, "kind": "aggregate", "label": "aggregate", "expr": "day, page: count(*) AS views", "schema": "day date, page string, views int",
         "inputs": [3], "node": 4, "state": true, "rows_in": 1550, "rows_out": 46, "time_ms": 812, "time_us": 812300,
         "state_bytes": 20480, "state_rows": 412, "state_rows_updated": 46, "state_rows_removed": 0},
        {"id": 3, "kind": "scan", "label": "scan", "expr": "page_views", "inputs": [], "node": 0, "rows_in": 0, "rows_out": 1550, "time_ms": 601, "time_us": 601200, "state_bytes": 0}
      ],
      "plan": "table daily_views\n└─ aggregate  [day, page: count(*) AS views]\n   └─ scan  [page_views]",
      "sql": "CREATE MATERIALIZED VIEW daily_views AS SELECT ...",
      "inputs": ["page_views"]
    }
  ],
  "spans": [
    {"id": 0, "parent": -1, "kind": "update", "name": "update 3", "start_ms": 0, "duration_ms": 1500, "state": "completed"},
    {"id": 1, "parent": 0, "kind": "epoch", "name": "epoch 3", "epoch": 3, "start_ms": 0, "duration_ms": 1492},
    {"id": 2, "parent": 1, "kind": "stage", "name": "plan", "epoch": 3, "start_ms": 12, "duration_ms": 3, "duration_us": 3120},
    {"id": 3, "parent": 1, "kind": "stage", "name": "read", "epoch": 3, "start_ms": 15, "duration_ms": 610, "duration_us": 610400},
    {"...": "compute, write, checkpoint stages"},
    {"id": 7, "parent": 1, "kind": "flow", "name": "daily_views", "table": "daily_views", "epoch": 3, "start_ms": 15,
     "duration_ms": 1461, "duration_us": 1461400, "attrs": {"wrote": "true"}},
    {"id": 8, "parent": 7, "kind": "operator", "name": "aggregate", "table": "daily_views", "node": 4, "epoch": 3,
     "start_ms": 625, "duration_ms": 812, "duration_us": 812300, "attrs": {"rows_in": "1550", "rows_out": "46", "state_bytes": "20480"}}
  ],
  "events": [{"seq": 812, "time": "2026-12-07T10:00:00.410Z", "pipeline": "analytics", "update_id": "3",
              "type": "run_started", "level": "info", "message": "triggered"}]
}
```

Decisions: every flow of an update that ran has a `decision`, from the
engine, which decides every table in every update: `new` (first run),
`unchanged` ("same definition and schema"), `schema_grew` (a column
arrived, possibly during the update), `recompute`, ... The latest decision
of the update wins. In a full refresh, every table is `full_refresh` with
reason "full refresh requested" or "full refresh of upstream ingest", and
is `recomputed`. `reason` on an update says why it ran ("woken by ingest
(page_views)" lists only the tables it reads). Expectations carry their
`rule` (condition text; absent for typed pipelines).

Success rates: count `completed` against `failed` only. `waiting` (no
input yet) and `canceled` updates are neither a success nor a failure;
the `stream_updates_total` counter has the state label to do the same.

Timings: the engine reports each committed epoch's stages (`plan`, `read`,
`compute`, `write`, `checkpoint`), each node's time, and each table's own
commit time. The stages are laid out back to back, ending when the epoch
committed. A flow's stages are its epochs' stages, with `write` replaced by
the table's own commit. Spans: update > epoch > stage, and update > epoch >
flow (from the start of `read` to the end of the table's commit) >
operator (one per operator that runs as a node; scans start with `read`,
the others with `compute`; operators fused into their parent, whose `node`
is `null`, have no span).
An update with many epochs (draining a backlog) keeps the first 50 and the
last 50 in detail: between them one `epoch` span named "N epochs not
shown (A to B)" (attrs `elided`, `from_epoch`, `to_epoch`) covers the
rest, whose time still counts in each flow's `duration_ms` but adds no
stages. `epochs` lists the same first and last 50, `epochs_elided` counts
the others, and `first_epoch`/`last_epoch` give the whole range. `events`
keeps the first 500 and the last 500 (`events_elided` counts the others).
`duration_us` and `time_us` keep the times under 1 ms; operators also have
`time_ns` and operator spans `duration_ns`, for times under 1 µs. An operator's
`origin` (also in its span's attrs) is set in a partial recompute, such as
after a definition edit: `stored_table_rows` for a kept table that a
recomputed table reads (its stored rows were fed in, read from the table,
not from files: show "read from stored table"; `rows_out` counts them), or
`skipped` for a kept table's node that did not run at all (no source had
new data for the kept tables). It is absent when the node ran, even with 0
rows; for a kept table's node that ran, the rows and time are those of its
run over the epoch's new data. Epochs from before
the engine reported stages have `plan` and `run` stages instead. `bytes` and
`bytes_written` are the data files plus the log entries written.

Expectations: a flow's `dropped` is the rows its drop rules kept out of the
table, counted once per row, and the update's `expectations.dropped` is the
sum of those. Each rule's own `dropped` counts every row that rule
rejected, so a row that breaks two rules counts against both of them and
the rules can add up to more than the table's `dropped`.

Inputs: `sources` is what the update read from each source, with `bytes` 0
for a source that does not count what it reads (file sources and table
feeds do) and `rows_per_sec` over the time spent reading. `bytes_read` on
the update is their sum. `read_ns` is in nanoseconds, not the milliseconds
the other durations use: a read from a warm local source takes less than a
microsecond, which milliseconds would report as nothing.

State: an operator that keeps state reports `state_rows` (the entries it
holds after the update's last epoch), `state_rows_updated` and
`state_rows_removed` (what the update's epochs added, changed and dropped),
alongside `state_bytes` (the size of its checkpoint on disk). The same
three are in operator spans' `attrs`. Where a watermark bounds the state,
`state_rows_expired` counts the entries it dropped (closed groups, join rows
nothing can match any more), and a table's watermark operator reports
`late_rows`, the rows it dropped as late; both are left out when 0.

Process: `process` is what the whole process did while the update ran, read
from `runtime/metrics` at the start and end of each epoch. The counters
(`alloc_bytes`, `alloc_objects`, `gc_cycles`, `gc_pause_ns`, `cpu_seconds`)
add up the epochs; `heap_bytes`, `mapped_bytes` and `goroutines` are the
reading at the end of the last epoch, and `peak_heap_bytes` the largest
heap seen at the end of any of them. **These numbers are process-wide**:
when pipelines run at once their windows overlap, so they say what the
machine was doing, not what this update alone did. `process` is absent for
updates recorded before the engine reported it.

Failures: `failures` counts the epochs of the update that failed for good
(a failed attempt that was retried counts in `retries` instead), and
`error_kind` says where the last failure came from, without matching on the
text of `error`: `source`, `compute`, `table`, `sink`, `state`,
`checkpoint`, `expectation`, `schema`, `upstream`, `waiting`, `canceled`,
`other`. The same `error_kind` is on `epoch_retry`, `epoch_failed` and
`run_failed` events, and both carry the stages the failed attempt reached,
so a pipeline that dies in `write` is told apart from one that dies in
`read`.

## Checks and failures

Gates (`CONSTRAINT name GATE (...)`, `stream.Gate`) are graded per update.
A flow of `GET /api/pipelines/{p}/updates/{id}` lists its table's gates in
`gates`, the update (and each entry of the update lists) sums them in
`checks`, and a failed update says where it failed in `failure`:

```json
{
  "checks": {"passed": 1, "warn": 1, "error": 0, "critical": 0, "worst": "warn"},
  "failure": {
    "epoch": 12, "table": "invoices", "operator": "gate amounts", "error_kind": "gate",
    "error": "table invoices: gate amounts failed at level error: range(amount, 0, 50000), measured 40",
    "location": "table invoices, operator gate amounts, epoch 12",
    "sql": "streaming_table invoices\nAS (SELECT ...)\nGATE amounts: range(amount, 0, 50000) ERROR AT 0.01 THEN FAIL UPDATE",
    "plan": "table  [streaming_table invoices ...]\n└─ project  [...]",
    "gates": [{"name": "amounts", "kind": "range", "rule": "range(amount, 0, 50000)",
               "levels": "ERROR AT 0.01 THEN FAIL UPDATE", "blocking": true, "passed": false,
               "value": 40, "failing": 40, "units": 1200, "severity": "error", "action": "fail_update"}]
  }
}
```

A gate: `kind` is `unique`, `row_count`, `range`, `outliers_iqr`,
`schema_matches` or `reconcile`; `levels` its grading as written;
`failing` of `units` failed (rows or keys; 0 or 1 of 1 for a rule that
passes or fails as a whole); `severity` is the highest level reached
(`warn`, `error`, `critical`; absent when none was) and `action` what it
did (`log`, `fail_update`, `quarantine`, `pause_pipeline`). `detail` says
more (the first duplicate key, the quartile fences, the two totals of a
reconcile), `quarantined` counts the rows a quarantine level held, and
`error` is set instead when the gate could not be measured. `checks`
counts the gates by the level they reached (`unmeasured` for those with
an `error`); `worst` is the highest.

`failure` names the table and the operator that failed: `gate NAME`,
`expect NAME`, or the operator of the plan (such as `aggregate team;
sum(amount)` for an overflow); both are absent when the error names no
table (a source that could not be read). `sql` is the table's compiled
definition with its parameters bound and its secrets masked, and `plan` its
plan, as `GET /api/tables/{p}/{t}` gives them. `gates` are the failed
table's gates as the failed epoch measured them. `failure` is not in the
update lists.

`GET /api/pipelines/{p}/checks` lists the check runs: one per finished
update that measured a gate (`source: "update"`, with its `update_id`) and
one per checks-only run (`source: "rerun"`, with the `version` and `rows`
of each table it read). The checks-only runs are kept in memory, the last
50 per pipeline, and rebuilt from the event log at start.

```json
{"pipeline": "billing", "runs": [
  {"pipeline": "billing", "source": "rerun", "time": "2026-12-07T15:42:00Z", "actor": "ops",
   "summary": {"passed": 2, "warn": 0, "error": 0, "critical": 0},
   "tables": [{"table": "invoices", "version": 12, "rows": 7074, "gates": [{"name": "amounts", "...": "..."}]}]}
]}
```

`POST /api/pipelines/{p}/checks/run` measures every gate again over the
tables as they are stored, with the SQL as it is now: nothing is read
from the sources, nothing is recomputed and no action is taken. It waits
for a running update of the pipeline to end, and answers the `CheckRun`
(200). `table` (repeated, or comma-separated) limits it to some tables (an
unknown one: 404). A typed (Go) pipeline answers 409: its gates are Go code
over its own row types, so only a run measures them. It needs the
`operator` role, as the other control actions do.

`GET /api/tables/{p}/{t}` lists the table's recent check runs in `checks`
(newest first, at most 20): each with `source`, `update_id` or `version`,
`time` and `gates`.

A gate whose level has the action `pause_pipeline` pauses the pipeline
after the epoch commits; the pipeline's event log has a `gate_paused`
event, and `POST /api/pipelines/{p}/resume` lets it run again.

## GET /api/tables/{p}/{t}

```json
{
  "pipeline": "analytics", "name": "daily_views", "kind": "materialized_view", "layer": "silver",
  "location": "/srv/lake/daily_views",
  "schema": [{"name": "day", "type": "date", "nullable": true}, {"name": "seq", "type": "int", "nullable": true}],
  "schema_history": [
    {"version": 1, "table_version": 1, "time": "2026-12-07T09:00:02Z", "update_id": "1", "changes": ["initial schema: day, page, views, users"], "columns": []},
    {"version": 2, "table_version": 7, "time": "2026-12-07T10:00:01Z", "update_id": "3", "changes": ["compatible: add column \"seq\" int at 4"], "columns": []}
  ],
  "versions": [
    {"version": 7, "time": "2026-12-07T10:00:01Z", "operation": "WRITE", "writer": "analytics/daily_views", "epoch": 3,
     "update_id": "3", "rows": 3907, "rows_added": 30, "rows_removed": 16, "files": 1, "files_removed": 0, "bytes": 2210, "data_change": true,
     "watermark": "2026-12-07T09:00:00Z"}
  ],
  "watermark": {"column": "day", "time": "2026-12-07T09:00:00Z", "version": 7, "pipeline": "analytics"},
  "watermarks": [
    {"name": "ingest.page_views.ts", "table": "page_views", "column": "ts", "pipeline": "ingest",
     "source": "page_views", "time": "2026-12-07T09:58:00Z", "version": 41}
  ],
  "stats": {"rows": 3907, "bytes": 1233431, "files": 36, "versions": 7, "last_commit": "2026-12-07T10:00:01Z"},
  "sql": "CREATE MATERIALIZED VIEW daily_views AS ...", "plan": "table daily_views\n└─ ...",
  "operators": [{"id": 1, "kind": "table", "label": "daily_views", "inputs": [2], "node": 5, "rows_in": 46, "rows_out": 46, "time_ms": 0, "time_us": 410, "time_ns": 410200, "state_bytes": 0}],
  "operators_update": "3",
  "fingerprint": "4be1...", "upstream": ["ingest.page_views"],
  "decisions": [{"kind": "recompute", "reason": "input page_views was recomputed", "update_id": "3", "time": "2026-12-07T10:00:00.410Z"}],
  "history": [{"update_id": "3", "time": "2026-12-07T10:00:01.910Z", "state": "completed", "rows": 46, "rows_added": 30,
               "rows_removed": 16, "duration_ms": 1480, "decision": "recompute", "recomputed": true,
               "expectations": [{"name": "valid_day", "policy": "drop", "passed": 181, "failed": 0}]}]
}
```

`stats.rows` is the table's live rows at its latest version, and a
version's `rows` the live rows after it (both null when unknown);
`rows_added` and `rows_removed` are what the version added and removed (an
updated row counts once in each). `operation` is `WRITE`, `COMPACT` or
`CHECKPOINT`. `operators` carry the rows and times of the update named by
`operators_update`, the last one that ran the table with the current plan
(absent when none did: the numbers are then 0). `decisions` lists the
table's decision in every recent update that ran it, newest first.
`tags` lists the table's tags, oldest version first, as
`GET /api/tables/{p}/{t}/tags` does, and a version that a tag pins lists
the tag names in its own `tags`. `key` and `key_source` are the key a diff
uses when the request names none: the `KEYS` of the table's contract
(`"contract keys"`), else of its AUTO CDC flow (`"auto cdc keys"`, with
`__START_AT` for SCD type 2); empty when the table declares none.
`quality` is the table's four quality dimensions, as
`GET /api/pipelines/{p}/quality` gives them; it is absent for a pipeline
built in Go code.

## Quality dimensions

`GET /api/pipelines/{p}/quality` sorts what each table declares into four
quality dimensions (ADR-0038), and gives each one a status from the last
update that completed the table and from its freshness reading:

| Dimension | Declared by |
|---|---|
| `completeness` | `NOT NULL` contract columns, expectations of the form `x IS NOT NULL` (or several joined by `AND`), `row_count()` and `reconcile()` gates |
| `uniqueness` | contract `KEYS`, `unique()` gates |
| `timeliness` | the freshness bound of the contract, else the `freshness.*` table properties, else the pipeline's `freshness` block |
| `validity` | the contract's column types, `range()`, `outliers_iqr()` and `schema_matches()` gates, every other expectation |

```json
{
  "pipeline": "shop",
  "tables": [
    {"table": "orders", "dimensions": [
      {"name": "completeness", "status": "ok", "rules": [{"source": "contract", "rule": "id NOT NULL", "enforced": true}],
       "detail": "met in update 7"},
      {"name": "uniqueness", "status": "ok", "rules": [{"source": "contract", "rule": "KEYS (id)", "enforced": true}],
       "detail": "met in update 7"},
      {"name": "timeliness", "status": "ok", "rules": [{"source": "contract", "rule": "backlog_age, error after 1h0m0s", "enforced": false}],
       "detail": "12s behind, may be 1h0m0s"},
      {"name": "validity", "status": "warn",
       "rules": [{"source": "contract", "rule": "id int, status string", "enforced": true},
                 {"name": "known_status", "source": "expectation", "rule": "status IN ('new', 'paid')", "enforced": false}],
       "passed": 1, "failed": 1, "detail": "1 of 2 rows broke known_status in update 7"}
    ]}
  ]
}
```

`status` is `none` (nothing declared), `unmeasured` (no update of the
table has completed, or no freshness reading yet), `ok`, `warn` (rows broke
a rule of the dimension in the last completed update, a gate of the
dimension failed in it, or the table passed its freshness warning) or `breach` (the table is later than its bound).
`passed` and `failed` count the rows the dimension's expectations checked
in that update. A rule is `enforced` when rows that break it never reach
readers or fail the update; a rule that only warns is not, nor a gate
that only logs or pauses the pipeline. Contract rules, keys and gates that
fail the update are enforced every epoch, so an update that
completed met them. `source` is `contract`, `expectation`, `gate`,
`freshness` (a table property) or `pipeline` (the pipeline's block). A
pipeline built in Go code has no plan to read rules from, and the answer
is 422.

`maintenance` is the history the table keeps and its maintenance tiers,
from its table properties (ADR-0036), with the last run of each tier:

```json
"maintenance": {"keep_versions": 10, "keep_for": "2 days",
  "keeps": "the latest 10 versions, and every version of the last 2 days", "after_writes": true,
  "tiers": [
    {"tier": "compact_light", "schedule": "6 hours",
     "last": {"started": "2026-12-20T15:00:00Z", "ended": "2026-12-20T15:00:02Z", "summary": "packed 14 files into 1; wrote a checkpoint of 3 files"}},
    {"tier": "compact_full", "schedule": "window"},
    {"tier": "expire_snapshots", "schedule": "off",
     "last": {"started": "2026-12-20T15:41:00Z", "ended": "2026-12-20T15:41:01Z", "summary": "deleted 4 log entries; …"}},
    {"tier": "remove_orphans", "schedule": "off"}]}
```

`keep_versions` and `keep_for` are `pipelines.retention.versions` and
`pipelines.retention.duration` (absent when not set); `after_writes` is
true when one is set, and the engine then drops older history after the
table's writes. Each tier's `schedule` is `pipelines.maintenance.<tier>`:
`off`, `window` (once in each maintenance window that holds the pipeline)
or an interval (at the first idle point after it). `last` is the last run,
by the service or after a write, with `error` when it failed; absent when
the tier never ran. `error` on `maintenance` names a property value the
server cannot read.

`delta_copy` is the table's Delta copy (`'delta.copy'`, ADR-0042), absent
when the table has none:

```json
"delta_copy": {"location": "file:///data/lake/analytics/orders_delta", "weights": "rows",
  "written": true, "delta_version": 11, "table_version": 18, "epoch": 18,
  "time": "2026-12-20T15:41:44Z", "files": 4, "rows": 3907, "bytes": 612204}
```

`weights` is `rows` or `column` (`'delta.copy.weights'`). `written` is
false until the table commits after the copy was turned on; the numbers
are then 0. `delta_version` is the Delta version of the copy's latest
commit, and `table_version` and `epoch` the table version and the epoch it
holds. `files`, `rows` and `bytes` are the copy's live data files, the
rows in them (with weights as rows, a row of weight n counts n times) and
their size. `error` names a property value or a copy the server cannot
read.

Watermarks: `watermark` is the watermark the table commits with its latest
version that a pipeline wrote, as of that version; absent when the table
declares none. A version's `watermark` is the one it recorded. `watermarks`
lists every watermark that reaches the table's plan and so bounds its
state: `pipeline` is the pipeline that declares it, and `source` the change
feed it comes through when that is another pipeline (empty for one of the
table's own pipeline). `time` and `version` are the declaring table's latest
committed watermark (absent when it has none yet). A reader of another
pipeline's table moves its watermark only as far as the version it read, so
its own bound can be behind this `time` (ADR-0041).

## GET /api/tables/{p}/{t}/preview?limit=

```json
{"pipeline": "analytics", "table": "daily_views", "version": 7,
 "columns": [{"name": "day", "type": "date", "nullable": true}, {"name": "views", "type": "int", "nullable": true}],
 "rows": [["2026-12-06", 41], ["2026-12-07", 12]], "limit": 100, "total": 2, "truncated": false}
```

A row with weight `n > 1` appears `n` times (capped by `limit`).

A cell is the JSON of its value. A decimal is a string of its exact
digits. An array, struct or map value (ADR-0044) is a JSON array, a JSON
object, or a JSON object of its entries. The column `type` of a nested
column is its full type, such as `struct<sku:string,qty:int>` or
`array<decimal(10,2)>`.

## Tags and diffs

A **tag** names one version of a table. Clean-up (vacuum and log clean-up)
never deletes what a tagged version needs, so the version stays readable
until the tag is deleted: SQL reads it with `FROM t AT (TAG => 'name')`,
and a diff can compare it. A tag is stored beside the table
(`_tags/<name>.json`, ADR-0033) and never changed: to move one, delete it
and create it again. A full refresh deletes the table's tags.

### GET /api/tables/{p}/{t}/tags

```json
{"pipeline": "crm", "table": "customers",
 "tags": [{"name": "before_migration", "version": 12, "created": "2026-12-19T10:00:00Z", "created_by": "alice", "note": "monthly close"}]}
```

### POST /api/tables/{p}/{t}/tags

Needs the editor role. The body is `{"name": "before_migration", "version": 12,
"note": "monthly close"}`; `version` 0 or absent tags the latest version,
and `note` is optional (one line). The name is 1 to 64 letters, digits,
`_`, `-` and `.`, not starting with `.` or `-`. The actor is recorded as
`created_by`. It returns 201 with the tag; 400 for a bad name or body, 409
when the name is taken or when a clean-up that may delete the version is
running (try again when it ends; ADR-0036), 422 when the version does not
exist or clean-up has already deleted it.

### DELETE /api/tables/{p}/{t}/tags/{name}

Needs the editor role. It returns `{"deleted": "before_migration"}`, or 404 when
the table has no such tag. Clean-up may then delete the version.

### GET /api/tables/{p}/{t}/diff?from=&to=&key=&sample=

Compares two versions of the table by key. `from` is required; `to`
defaults to the latest version; `key` is a comma-separated list of columns
and defaults to the table's `key` (see `GET /api/tables/{p}/{t}`), else
whole rows; `sample` is the most rows of each group (default 10, max 100).
Both versions must still be readable, and the server holds both in memory.

```json
{"pipeline": "crm", "table": "customers", "from": 1, "to": 2,
 "key": ["id"], "key_source": "auto cdc keys", "columns": ["id", "seq", "city"],
 "from_rows": 3, "to_rows": 3,
 "counts": {"match": 1, "changed": 1, "missing": 1, "extra": 1, "duplicate": 0, "duplicate_from": 0, "duplicate_to": 0},
 "samples": {
   "changed": [{"key": [1], "before": [1, 1, "Oslo"], "after": [1, 2, "Bergen"], "columns": ["seq", "city"]}],
   "missing": [{"key": [3], "values": [3, 1, "Oslo"]}],
   "extra": [{"key": [4], "values": [4, 1, "Bodø"]}],
   "duplicate": []},
 "sample_limit": 10}
```

Every key is in one group: `match` (the same row in both), `changed`
(another value in some column, named in `columns`), `missing` (only in
`from`), `extra` (only in `to`), or `duplicate` (more than one row has the
key in a version; `from_rows` and `to_rows` in its sample say how many).
`key_source` is `given`, `contract keys`, `auto cdc keys` or `whole row`.
Values follow `columns`, the columns of the `to` version. 400 for a bad
parameter; 422 when a version cannot be read or a key column does not
exist.

## The catalog

`catalog.schema.table`, as in Unity Catalog. The catalog is one lake (the
`storage` of the project), the schema is the pipeline that owns the table,
and the table is the table. The Go types are in
[`internal/catalog`](../internal/catalog/catalog.go).

What a table's own log holds — columns, schema history, versions, rows and
size — is read from the table. What only the pipeline knows — the owner
pipeline, the table type, the lineage and a comment — is written by the
service into `<storage>/_catalog/` as readable JSON, so that a process that
can read the lake can read the catalog without the engine:

```
<storage>/_catalog/_catalog.json          the catalog: name and comment
<storage>/_catalog/<schema>/_schema.json  a schema: comment, owner pipeline
<storage>/_catalog/<schema>/<table>.json  a table descriptor
<storage>/_catalog/_contracts/<schema>/<table>.json     every version of a table's data contract
<storage>/_catalog/_lineage/<schema>/<table>/           a table's column lineage, one file per definition
```

A table found in the lake that no pipeline claims is listed in the schema
`default`, so a lake written before the catalog existed needs no action to
appear. `comment` is the user's field: edit the file, and the service keeps
it. `format` is recorded per table (`stream` is this engine's own format)
and never assumed, so the catalog survives a new table format.

Table types: `streaming_table`, `materialized_view`, `auto_cdc`,
`auto_cdc_history`, `view`, and `table` for a table whose pipeline is not
loaded. `upstream` and `downstream` hold three-level names, or
`source:<name>` for an input that is not a table.

## GET /api/catalog

```json
{
  "lake": "/srv/shop/_lake",
  "catalogs": [{
    "name": "main", "tables": 2,
    "schemas": [{
      "catalog": "main", "name": "ingest", "pipeline": "ingest",
      "tables": [{
        "catalog": "main", "schema": "ingest", "name": "page_views",
        "type": "streaming_table", "format": "stream", "location": "/srv/shop/_lake/page_views",
        "pipeline": "ingest", "comment": "", "upstream": ["source:view_files"],
        "downstream": ["main.analytics.daily_views"],
        "stats": {"rows": 3907, "bytes": 1233431, "files": 36, "versions": 7, "last_commit": "2026-12-07T10:00:01Z"}
      }]
    }]
  }]
}
```

`GET /api/catalog/{c}` returns one `catalogs` element, and
`GET /api/catalog/{c}/{s}` one `schemas` element. A catalog, schema or
table that is not there is a 404.

## GET /api/catalog/{c}/{s}/{t}

The entry above, plus the table itself:

```json
{
  "catalog": "main", "schema": "ingest", "name": "page_views",
  "type": "streaming_table", "format": "stream", "location": "/srv/shop/_lake/page_views",
  "pipeline": "ingest", "upstream": ["source:view_files"], "downstream": ["main.analytics.daily_views"],
  "columns": [{"name": "day", "type": "date", "nullable": true}],
  "schema_history": [{"version": 1, "table_version": 1, "time": "2026-12-07T09:00:02Z",
                      "changes": ["initial schema: day, page, views"], "columns": []}],
  "versions": [{"version": 7, "time": "2026-12-07T10:00:01Z", "operation": "WRITE",
                "writer": "ingest/page_views", "epoch": 3, "rows": 3907, "rows_added": 30,
                "rows_removed": 16, "files": 1, "files_removed": 0, "bytes": 2210, "data_change": true}],
  "stats": {"rows": 3907, "bytes": 1233431, "files": 36, "versions": 7, "last_commit": "2026-12-07T10:00:01Z"}
}
```

`versions` is newest first, at most 100. `operation` is `WRITE`, `COMPACT`
or `CHECKPOINT`. A table whose files cannot be read keeps its entry and
carries `error`.

## GET /api/catalog/{c}/{s}/{t}/preview?limit=

```json
{"catalog": "main", "schema": "ingest", "name": "page_views", "version": 7,
 "columns": [{"name": "day", "type": "date", "nullable": true}, {"name": "views", "type": "int", "nullable": true}],
 "rows": [["2026-12-06", 41], ["2026-12-07", 12]], "limit": 100, "total": 2, "truncated": false}
```

A row with weight `n > 1` appears `n` times (capped by `limit`). The limit
is 1 to 1000; the same rows as `GET /api/tables/{p}/{t}/preview`.

## Lineage

What `stream lineage` prints, from the running service. The routes only read.
A `column` that is missing is a 400, and a table, column or version that is not
there is a 404.

`GET /api/lineage/{p}/{t}/trace?column=page`:

```json
{
  "kind": "table", "schema": "analytics", "name": "per_page", "column": "page",
  "steps": [
    {"kind": "table", "schema": "ingest", "name": "views", "column": "page", "derivation": "identity", "depth": 0},
    {"kind": "source", "name": "view_files", "column": "page", "derivation": "identity", "depth": 1, "terminal": true}
  ]
}
```

`impact` has the same head and `columns`, a list of
`{"kind", "schema", "name", "column"}`. Sources are matched by name across
pipelines, as in `stream lineage`.

`incomplete`, on the graph, a trace and an impact, lists the tables whose
pipeline has not compiled yet because an input is not there. The answer misses
what those tables read. Asking for one of them by name is a 409.

`GET /api/lineage/{p}/{t}/versions/{n}`:

```json
{
  "schema": "ingest", "table": "views", "version": 7,
  "definition_fingerprint": "4be1...",
  "contract": {"version": "1.1", "contract_fingerprint": "90aa...", "after_table_version": 4},
  "epochs": [{"epoch": 9, "time": "2026-12-07T10:00:01Z",
              "reads": [{"source": "view_files", "files": [{"key": "part-009.json", "size": 2210}]}]}]
}
```

`contract` is absent when the table declared none at that version. `epochs` is
null when lineage capture was off when the version was written: turn it on with
`lineage: { capture: true }` in `stream.yaml` or `stream serve --lineage`. It
cannot be applied to versions already written.

## GET /api/workloads?since=&before=&limit=

```json
{
  "now": "2026-12-07T15:41:58Z",
  "running": [{"pipeline": "ingest", "update": {"id": "24", "state": "running", "elapsed_ms": 1900, "progress": 0.5, "...": "Update summary"},
               "flows": [{"table": "page_views", "state": "running", "stage": "run", "progress": 0.5, "rows_read": 0, "...": "Flow without operators"}]}],
  "queued": [{"pipeline": "analytics", "reason": "waiting for a slot in pool large (1 of 1 in use)", "since": "2026-12-07T15:41:56Z",
              "pool": "large", "priority": 5}],
  "waiting": [{"pipeline": "billing", "reason": "waiting for column user_id from source raw (table silver)"}],
  "scheduled": [{"pipeline": "analytics", "trigger": {"kind": "every", "every": "1m0s"}, "next_check": "2026-12-07T15:42:49Z"}],
  "recent": [{"pipeline": "ingest", "id": "23", "state": "completed", "...": "Update summary"}],
  "recent_more": true
}
```

`recent` lists the finished updates of every pipeline, newest first by the
time they ended. The query picks a window of them:

| Parameter | Meaning |
|---|---|
| `since` | only updates that ended at or after this time |
| `before` | only updates that ended before this time |
| `limit` | the most updates to return: 1 to 1000, 20 by default |

`since` and `before` are RFC 3339 times or unix milliseconds; anything
else is a 400, as is a `limit` out of range. `recent_more` is true when
more updates match than `limit` let through. To read older updates, ask
again with `before` set to the `ended` time of the last update in
`recent`. "Every update of the last hour" is `since` an hour ago with a
large `limit`. The server keeps the updates of each pipeline that
`history.max_updates` and `history.retention` allow, so a window can only
hold those.

## GET /api/metrics?since=

`cpu_pct` measures process user and system CPU time over the sample interval.
One fully occupied core is 100%. It includes background source checks and
dashboard requests even when no pipeline is running. The first sample has
no preceding interval and reports zero.

```json
{
  "now": "2026-12-07T15:41:58Z", "interval_ms": 5000,
  "runtime": [{"t": "2026-12-07T15:41:55Z", "cpu_pct": 54.1, "heap_bytes": 117289210, "rss_bytes": 210069355,
               "goroutines": 66, "gc_count": 4000, "gc_pause_ns": 595059, "updates_running": 1, "rows_per_sec": 6391}],
  "tables": [{"pipeline": "ingest", "table": "page_views", "points": [{"t": "2026-12-07T15:41:55Z", "rows": 1817, "bytes": 245295, "files": 1, "version": 35}]}],
  "state": [{"pipeline": "analytics", "node": "", "points": [{"t": "2026-12-07T15:41:55Z", "bytes": 8192}]},
            {"pipeline": "analytics", "node": "4 aggregate", "table": "daily_views", "points": [{"t": "2026-12-07T15:41:55Z", "bytes": 8000}]}],
  "sources": [{"pipeline": "ingest", "source": "page_view_files", "unit": "files",
               "points": [{"t": "2026-12-07T15:41:55Z", "backlog": 0, "poll_ms": 3, "since_new_ms": 94104},
                          {"t": "2026-12-07T15:42:00Z", "backlog": null, "poll_ms": 2, "since_new_ms": null}]}]
}
```

The server keeps one hour of samples (720 at 5 s). `state` has one series
per pipeline with `node: ""` (the checkpointed state size); per-node series
appear when the engine reports them. `rss_bytes` is the memory the Go runtime
has mapped from the OS (`/memory/classes/total:bytes`).

## GET /api/log

```json
{"events": [{"seq": 812, "time": "2026-12-07T15:41:44.412Z", "pipeline": "analytics", "update_id": "18",
             "type": "epoch_committed", "level": "info", "epoch": 18, "duration_ms": 1852, "rows": 5344},
            {"seq": 813, "time": "2026-12-07T15:41:46.100Z", "pipeline": "analytics", "update_id": "18",
             "type": "epoch_failed", "level": "error", "epoch": 19,
             "error": "source raw: read: ...", "error_kind": "source"}]}
```

Event `type` is the engine's event type (`run_started`, `epoch_planned`,
`epoch_started`, `epoch_committed`, `epoch_retry`, `epoch_failed`,
`epoch_skipped`, `run_completed`, `run_stopped`, `run_failed`,
`table_decision`, `schema_changed`, `waiting`, `full_refresh`, `recovered`)
or a service event: `update_queued`, `update_canceled`, `paused`, `resumed`,
`full_refresh_requested`, `settings_changed`, `settings_saved`,
`settings_failed`, `deployed`. `actor` names the token used for the action
(see Auth); it is absent when the service acted on its own. A
`run_started` event, and the update it starts (`actor`), name who asked
for the update.

## GET /api/events (SSE)

`Content-Type: text/event-stream`. Each message has an `id` (the event
sequence) and one of these `event` names; `data` is one line of JSON:

| event | data | sent when |
|---|---|---|
| `event` | `Event` | every engine and service event |
| `update` | `Update` summary | an update is queued, starts, commits an epoch, or ends |
| `pipeline` | `Pipeline` | a pipeline's state, schedule or pause changes |

```
retry: 3000

id: 9f3c01ab-812
event: event
data: {"seq":812,"time":"2026-12-07T15:41:44.412Z","pipeline":"analytics","update_id":"18","type":"epoch_committed","level":"info","epoch":18,"rows":5344}

id: 9f3c01ab-813
event: update
data: {"pipeline":"analytics","id":"18","state":"completed","...":"..."}

: keepalive
```

A comment line `: keepalive` comes every 15 s. A message id is
`<instance>-<seq>`: the instance changes every time the server starts, and
`seq` is the message's sequence in that process (the `seq` of an `Event`).
On reconnect, the browser sends `Last-Event-ID`; the server replays the
newer messages it still holds (at least the last 5000). If the id is older than
that, or from an earlier process (the server restarted), the server sends
`event: reset` (data `{}`): reload from the API. `?after=<id>` does the
same as `Last-Event-ID`; a bare number is a sequence of this process, and a
value that is not an id is a 400.

## The data inspector

The rows themselves, at any node of a pipeline. Four sources fill **one**
response shape (`inspect.Rows`), so a panel that shows rows is one panel and
not four:

| `source` | what it is | when |
|---|---|---|
| `preview` | a run over a bounded prefix of the real sources, computed and thrown away | asked for, of a saved pipeline or of the editor's draft; nothing is written |
| `tap` | an epoch of a pipeline that is running now | a run is in flight |
| `recorded` | an epoch a watched pipeline remembers | a past epoch |
| `committed` | the stored rows of a table | a table node |

**Taps cost nothing when nobody is watching.** A pipeline with no open tap
stream pays one atomic load per epoch, remembers no epochs, and samples no
rows; the rows and profile endpoints then answer with an empty response and
a `note` saying so. Opening `GET /api/inspect/{p}/tap` turns the taps on for
that pipeline and closing it turns them off again and drops what was
remembered (at most 32 epochs). Nothing a tap does changes what a pipeline
computes or writes: it reads the batches an epoch has already made, after
the epoch committed.

### GET /api/inspect/{p}/nodes

The compiled graph, without running anything, and the epochs still in hand.
`node` ids are operator ids of the current definition.

```json
{"pipeline":"ingest","watching":true,
 "nodes":[{"node":0,"label":"source orders_files","kind":"source","op":"scan","inputs":[],"source":"orders_files"},
          {"node":1,"label":"table orders","kind":"table","op":"table","table":"orders","inputs":[0]}],
 "epochs":[{"epoch":3,"run":"4","time":"2026-12-11T10:04:11Z","nodes":2}]}
```

A pipeline the inspector cannot compile (one built in Go code, or one whose
sources are unreadable) answers 200 with `error` set and no nodes, because
its remembered epochs are still worth showing.

### GET /api/inspect/{p}/nodes/{node}/rows

`source` is `tap`, `recorded` (the default), `preview` or `committed`;
`side` is `out` (the default), `in` (the rows the node read) or `dropped`;
`epoch` names one remembered epoch, and without it the answer is the newest
epoch that moved a row through this node, which on a short trigger is not
the newest epoch; `limit` is 1 to 500, default 10.

```json
{"node":"2","operator":2,"label":"filter","kind":"operator","side":"out","source":"tap",
 "provenance":{"run":"18","epoch":14,"sampled":200,"of":1480,"truncated":true,
               "files_read":3,"bytes_read":245295,"wrote_anything":false,
               "computed_at":"2026-12-11T10:04:11Z"},
 "schema":[{"name":"id","type":"int","nullable":true}],
 "rows":[[1],[2]],
 "weights":[1,-1],
 "at":[0,7],
 "dropped":[{"row":[4],"weight":1,"at":3,"by":"valid_amount","why":"amount > 0"}]}
```

Three parts of it are not optional:

- **`weights`** is the Z-set weight of each row: `+1` adds a row, `-1` takes
  one away. A node's epoch output is a set of *changes*, not a snapshot, so
  a reader that draws them as plain rows lies the first time a row is
  retracted.
- **`provenance.wrote_anything`** says whether getting these rows wrote to a
  table, a checkpoint or a sink. Looking never writes, so it is `false`.
- **`provenance.truncated` with `of`** says the rows are a sample of a
  larger batch. An aggregate over a sample is a sample aggregate.

`rows[i]`, `weights[i]` and `at[i]` describe the same change; `at` is its
place in the whole batch. `origins`, when present, says which file and line
each row came from.

### GET /api/inspect/{p}/nodes/{node}/compare

The rows that went into one node beside the rows that came out, with the
alignment worked out from the batches themselves (`row`: one out for each
in; `keep`: the output is the input minus the dropped rows; `none`: a join,
an aggregate or an AUTO CDC table, which rebuilds its rows).

```json
{"node":"2","label":"filter","source":"tap","align":"keep",
 "rows_in":1480,"rows_out":46,"dropped":1434,
 "in":{"...":"an inspect.Rows"},"out":{"...":"an inspect.Rows"},
 "columns":[{"name":"net","change":"added","to":"int","at":3}],
 "pairs":[{"at":0,"weight":1,"in":[1],"out":[1],"out_at":0}]}
```

`pairs` is filled for `source=preview`, which has the plan's conditions in
hand and can say which one each dropped row failed.

### GET /api/inspect/{p}/nodes/{node}/profile

One profile per output column over the rows that were sampled: type, nulls,
distinct, min, max, the most common values, and a histogram for a number, a
date or a timestamp column. `provenance.sampled` and `of` say how much of
the epoch the profile saw.

### POST /api/inspect/{p}/preview

Runs the pipeline over a bounded prefix of its real sources and reports what
every step did to the rows. Nothing is committed: no table is written and no
checkpoint is saved. The body is optional:

```json
{"node": 2, "rows": 2000, "bytes": 8388608, "sample": 10, "focus": 50, "timeout_ms": 15000}
```

`node` is the step described in full (its rows paired with its input's, and
its dropped rows with the reason each was dropped); `rows` and `bytes` bound
what each source reads. The answer is an `inspect.Report`: the sources it
read, every step in topological order with its counts, columns, sample and
profiles, `wrote_anything` (always false), and `warnings` such as "this pipeline aggregates: counts and sums
below are over the sample, not over all the data".

### POST /api/editor/preview

The editor's own preview, over the document on its canvas rather than a
saved pipeline, answers in **these same shapes**, so the panel that draws
rows is one panel and not two:

```json
{"document": {"...": "the document being edited"}, "node": "n_filt",
 "view": "rows", "side": "out", "limit": 50}
```

`view` is `rows` (the default, an `inspect.Rows`), `compare` (an
`inspect.Comparison`), `profile` (an `inspect.ProfileSet`) or `report` (the
whole `inspect.Report`). `node` is the step's id in the document, and the
answer carries that id back, not the operator number the planner gave it.
Nothing is written: the document is copied with its sources capped, and one
epoch is computed in memory and dropped.

The report includes `step_sql`, the SELECT feeding the chosen step,
with its upstream transformations folded in. This is a read-only view
of the query. Use the saved SQL for the complete pipeline definition.

Use `"auto": true` for a selection or edit. This caps the input at 100
rows per source and requests cancellation after ten seconds. `limit` sets
the displayed row count. Omit `auto` for an explicit larger sample.
Intermediate results, especially joins, can exceed the input row count.

### GET /api/editor/pipelines

The editor's index: every pipeline the service runs, wherever its SQL is,
and every folder directly under the project that holds `.sql` files and
does not run yet. A folder whose SQL another pipeline runs is listed under
that pipeline's name, not its own. The list is sorted by name and holds no
run state; that is on the pipeline page.

```json
{"pipelines": [
  {"name": "audit", "path": "pipelines/audit/audit.sql", "editable": true,
   "deployed": true, "changed": false, "saved": "2026-12-19T10:04:11Z"},
  {"name": "ingest", "path": "pipelines/ingest/ingest.sql", "editable": false,
   "reason": "table orders has declarations the canvas cannot preserve: the editor cannot draw this SQL yet",
   "deployed": true, "changed": false, "saved": "2026-12-19T10:04:11Z"},
  {"name": "golang", "editable": false,
   "reason": "Pipeline golang is built in Go. Change it in its Go code.",
   "deployed": true, "changed": false}]}
```

| Field | Meaning |
|---|---|
| `path` | the SQL file the editor reads and saves, inside the project, with forward slashes; absent when there is no one file |
| `editable` | the editor can open the pipeline on its canvas |
| `reason` | why it cannot, when `editable` is false: built in Go, several SQL files, a file not named `{name}.sql`, other SQL files in its folder, a file outside the project, or SQL the canvas cannot draw |
| `deployed` | the service runs this pipeline |
| `changed` | the saved file differs from the SQL the service runs: a save that is not deployed yet (false when that cannot be known, for example with parameters) |
| `saved` | when the SQL file last changed |

The editor opens and saves a running pipeline in the file it runs from, so
`pipelines/ingest/ingest.sql`, not a new `ingest/ingest.sql`. A name that
does not run is a new folder `{name}/{name}.sql` under the project.

`GET /api/editor/document/{pipeline}` answers with the document, its
`revision` and its `path`. For a pipeline the editor cannot open it answers
422 with the reason, never an empty canvas. A new name is an empty canvas
with the `path` a save would write. `POST /api/editor/save` refuses with 409
a document whose name the editor cannot open, so a save never makes a
second copy of a running pipeline.

### Saving and deploying editor pipelines

`GET /api/editor/catalog` returns `editable`, the `deploy_targets` map of
eligible names, `live_pipelines` and `discover`. When discovery is enabled,
a new project folder can join the service using its default trigger and
settings. A configured pipeline list remains authoritative.

Send `document` and `base_revision` to `POST /api/editor/save`. Use an
empty base for a new SQL file. The returned `revision` identifies the saved
file and layout. Save does not start an update. Check the document with
`POST /api/editor/changes` and review the decisions before sending it and
its saved base revision to `POST /api/editor/deploy`. A deploy is refused
with 409 when a table's contract changes in a way that breaks its readers
and does not declare a new major `VERSION`, compared with the contract the
catalog recorded last (ADR-0038; see `stream contract diff`). The response includes
the new revision and a decimal string `update_id`. Keep the string intact
when reading `GET /api/pipelines/{pipeline}/updates/{update_id}`.
Acceptance starts an update whose final outcome is reported separately.

A 412 means the saved revision changed. Reload or compare edits before
retrying. A 409 means the server refused the change. Read the error before
retrying. A refused deployment preserves the previous live definition.
A separate earlier save remains on disk.

### GET /api/inspect/{p}/tap (SSE)

One `tap` event per epoch, for as long as the stream is read, and nothing
before or after. `nodes` is a comma-separated list of operator ids (default:
every node); `rows` is how many rows each sampled node shows, 1 to 500
(default 10); `profiles=1` adds a profile of each sampled node.

```
retry: 3000

id: 14
event: tap
data: {"pipeline":"ingest","epoch":14,"time":"2026-12-11T10:04:11Z","run":"18","live":true,"source":"tap",
       "nodes":[{"id":2,"label":"filter","kind":"operator","inputs":[1],"rows_in":1480,"rows_out":46,
                 "added":46,"removed":0,"duration_us":312,"align":"keep","dropped_in":1434,
                 "sample":{"columns":[{"name":"id","type":"int","nullable":true}],
                           "rows":[{"at":0,"weight":1,"values":[1]}],"total":46,"shown":10},
                 "dropped_rows":[{"at":3,"weight":1,"in":[4],"out_at":-1,
                                  "drop":{"reason":"filter","text":"amount > 0"}}]}]}
```

It is its own stream, not an event on `/api/events`, for two reasons: a
watcher's options belong to one client, and a frame arrives once per epoch,
which on a 500 ms trigger is twice a second. **A tap is a patch to one
panel**: a client must apply it to the rows it is showing and must not use
it to invalidate caches or reload a page's data.

The stream replays the epochs the pipeline remembers when it opens, each
with its epoch number as the SSE `id`. A watcher that does not keep up
misses epochs rather than holding the pipeline up, and the next frame it
takes says how many in `missed`. `live` is false for a replayed epoch of a
pipeline that is no longer running.

## Roles

Each token has a role. A role can do everything the roles above it in
this list can:

- **viewer** reads everything the API shows. No role reads a secret's
  value: the server masks secrets in every answer.
- **operator** also runs, pauses, resumes and cancels pipelines, and
  starts a one-off run that does not change the definition (another
  compute pool or parallelism, or a dry run).
- **editor** also changes, resets and rolls back settings, asks for a
  full refresh, saves and deploys from the editor, creates and deletes
  table tags, and starts a one-off run that changes the definition (other
  parameters, for example).
- **admin** can do everything, and is the only role that changes the
  identity a pipeline runs as (`run_as`, see "Identities"): with
  `PUT /api/pipelines/{p}/run-as`, or with any settings change, reset or
  rollback that changes `run_as`.

Config: `server.tokens` takes the short form `alice: ${ALICE_TOKEN}`,
which is the role **admin** on every pipeline (so a config written
before roles keeps working), or the long form
`alice: {token: ${ALICE_TOKEN}, role: editor, pipelines: [ingest, reports]}`.
With `pipelines`, the role applies to those pipelines only, and the
token is a viewer on the others; a route without a pipeline (editor
save and deploy name theirs in the body) checks it there. `auth_token`
and `STREAM_TOKEN` (the token named `default`) are admin. A server
without tokens gives the caller `anonymous` the role admin, or viewer
when it is read-only. In Go: `server.NamedToken(name, token)` (admin) and
`server.RoleToken(name, token, role, pipelines...)`.

The role is checked before anything else the request needs, so a token
whose role is too low gets 403 even where `saved_settings: refuse` would
answer 409. A request the role does not allow gets 403, with the role needed:

```json
{"error": "POST /api/pipelines/shop/full-refresh needs the editor role on pipeline shop; the token \"bob\" has the operator role",
 "role": "operator", "needs_role": "editor"}
```

Every route is in this table, with the role it needs. The server's own
table is in `server/access.go`; a test keeps this one equal to it, and
another test fails when a route is not in it.

| Route | Role | Note |
|---|---|---|
| `/api/` | viewer | any other API path: 404 |
| `GET /api/catalog` | viewer |  |
| `GET /api/catalog/{cat}` | viewer |  |
| `GET /api/catalog/{cat}/{sch}` | viewer |  |
| `GET /api/catalog/{cat}/{sch}/{tbl}` | viewer |  |
| `GET /api/catalog/{cat}/{sch}/{tbl}/preview` | viewer |  |
| `GET /api/compute` | viewer |  |
| `GET /api/editor/catalog` | viewer |  |
| `GET /api/editor/document/{pipeline}` | viewer |  |
| `GET /api/editor/events` | viewer |  |
| `GET /api/editor/folders` | viewer |  |
| `GET /api/editor/pipelines` | viewer |  |
| `GET /api/editor/sources` | viewer |  |
| `GET /api/events` | viewer |  |
| `GET /api/identities` | viewer |  |
| `GET /api/info` | viewer |  |
| `GET /api/inspect/{p}/nodes` | viewer |  |
| `GET /api/inspect/{p}/nodes/{node}/compare` | viewer |  |
| `GET /api/inspect/{p}/nodes/{node}/profile` | viewer |  |
| `GET /api/inspect/{p}/nodes/{node}/rows` | viewer |  |
| `GET /api/inspect/{p}/tap` | viewer |  |
| `GET /api/lineage` | viewer |  |
| `GET /api/lineage/{p}/{t}` | viewer |  |
| `GET /api/lineage/{p}/{t}/impact` | viewer |  |
| `GET /api/lineage/{p}/{t}/trace` | viewer |  |
| `GET /api/lineage/{p}/{t}/versions/{version}` | viewer |  |
| `GET /api/log` | viewer |  |
| `GET /api/metrics` | viewer |  |
| `GET /api/pipelines` | viewer |  |
| `GET /api/pipelines/{p}` | viewer |  |
| `GET /api/pipelines/{p}/backfills` | viewer |  |
| `GET /api/pipelines/{p}/backfills/{id}` | viewer |  |
| `GET /api/pipelines/{p}/checks` | viewer |  |
| `GET /api/pipelines/{p}/settings` | viewer |  |
| `GET /api/pipelines/{p}/settings/diff` | viewer |  |
| `GET /api/pipelines/{p}/settings/history` | viewer |  |
| `GET /api/pipelines/{p}/settings/history/{version}` | viewer |  |
| `GET /api/pipelines/{p}/settings/patch` | viewer |  |
| `GET /api/pipelines/{p}/settings/records/{hash}` | viewer |  |
| `GET /api/pipelines/{p}/updates` | viewer |  |
| `GET /api/pipelines/{p}/updates/{id}` | viewer |  |
| `GET /api/pipelines/{p}/quality` | viewer |  |
| `GET /api/schema/settings` | viewer |  |
| `GET /api/schema/stream.yaml` | viewer |  |
| `GET /api/settings/drift` | viewer |  |
| `GET /api/tables/{p}/{t}` | viewer |  |
| `GET /api/tables/{p}/{t}/diff` | viewer |  |
| `GET /api/tables/{p}/{t}/preview` | viewer |  |
| `GET /api/tables/{p}/{t}/tags` | viewer |  |
| `GET /api/workloads` | viewer |  |
| `GET /metrics` | viewer |  |
| `POST /api/editor/changes` | viewer |  |
| `POST /api/editor/preview` | viewer |  |
| `POST /api/editor/validate` | viewer |  |
| `POST /api/inspect/{p}/preview` | viewer |  |
| `POST /api/pipelines/{p}/{action}` | viewer | any other action: 404 |
| `POST /api/pipelines/{p}/cancel` | operator |  |
| `POST /api/pipelines/{p}/checks/run` | operator | measures the gates again; takes no action |
| `POST /api/pipelines/{p}/pause` | operator |  |
| `POST /api/pipelines/{p}/resume` | operator |  |
| `POST /api/pipelines/{p}/run` | operator | editor with `full_refresh=true`, or with a body that changes the definition (parameters and the like); a body that changes only `compute` or `parallelism`, and a `dry_run`, need operator |
| `DELETE /api/pipelines/{p}/settings` | editor |  |
| `DELETE /api/tables/{p}/{t}/tags/{name}` | editor |  |
| `POST /api/editor/deploy` | editor | checked on the pipeline in the body |
| `POST /api/editor/save` | editor | checked on the pipeline in the body |
| `POST /api/pipelines/{p}/backfills` | editor | a dry run too |
| `POST /api/pipelines/{p}/backfills/{id}/cancel` | editor |  |
| `POST /api/pipelines/{p}/backfills/{id}/resume` | editor |  |
| `POST /api/pipelines/{p}/full-refresh` | editor |  |
| `POST /api/pipelines/{p}/settings/rollback` | editor |  |
| `POST /api/tables/{p}/{t}/tags` | editor |  |
| `PUT /api/pipelines/{p}/settings` | editor | admin when it changes `run_as` (also `DELETE` and `rollback`) |
| `PUT /api/pipelines/{p}/run-as` | admin |  |
| `/` | none | the dashboard's files; they hold no data |
| `GET /healthz` | none | no token |
| `GET /readyz` | none | no token |

## Identities

A pipeline runs as a service identity, not as the person who asked for
the update (ADR-0039). The identity decides which secrets the pipeline's
SQL may read and which storage locations its sources may open, besides
the project's own tables and checkpoints. stream.yaml declares them:

```yaml
identities:
  ingest:
    description: reads the landing zone
    secrets: [landing_sas, api_*]     # * stands for any text
    storage: [./landing, s3://raw/shop]
defaults:
  run_as: ingest
```

The identity `default` is the one of a pipeline with no `run_as`. When
the file does not declare it, it may read every secret and every
location, as before identities. A secret outside the identity's list is
an error when the pipeline is built (at start, on a settings change, for
a run), and the message names the identity and never the value. A
location outside its list is refused when a source opens it, so the
update fails with the error kind `source`.

`GET /api/identities` lists them, with the pipelines that run as each
now. It names secrets, never their values:

```json
{"identities": [
  {"name": "default", "open": true, "secrets": [], "storage": [], "pipelines": ["reports"]},
  {"name": "ingest", "description": "reads the landing zone", "open": false,
   "secrets": ["landing_sas", "api_*"], "storage": ["/srv/shop/landing", "s3://raw/shop"], "pipelines": ["shop"]}]}
```

`PUT /api/pipelines/{p}/run-as?reason=` with `{"run_as": "ingest"}` sets
the identity in the pipeline's saved settings and keeps its other saved
settings; `{"run_as": null}` takes it away, so stream.yaml's applies
again. It needs the admin role, and so does any settings change, reset or
rollback that changes `run_as`. It takes `If-Match` and `dry_run=true`
and answers as `PUT .../settings` does, with `run_as` (the identity after
the change) and `run_as_changed`. A run's body cannot set `run_as` (400):
a run runs as the pipeline's identity.

## Control

`POST /api/pipelines/{p}/run|full-refresh|pause|resume|cancel`, no body.
`run`, `pause`, `resume` and `cancel` need the operator role,
`full-refresh` the editor role (see "Roles").

```json
{"ok": true, "pipeline": "analytics", "action": "run", "update_id": "19", "message": "queued"}
```

All five return 202 when accepted (`cancel` with nothing running or
queued: 409). `update_id` is set for `run` and `full-refresh` when the
update has already opened, and for `cancel` (the canceled update; absent
when only a queued request was dropped). `full-refresh` refreshes the
pipeline and, after it, every pipeline that reads its tables (directly or
not); each of their tables gets the decision `full_refresh`. Canceling a
full refresh that has not started yet lets the pipelines downstream of it
go on with their own refresh. `cancel` stops the running update
between steps; the exactly-once protocol makes the stop safe, and the next
update continues from the last checkpoint.

## Pipeline settings

The settings of a pipeline come in layers. A later layer wins over an
earlier one, field by field (parameters key by key):

1. the built-in defaults;
2. the compute pool: its `parallelism` and `memory_bound` fill the
   pipeline's when the pipeline does not set them;
3. `stream.yaml`: `defaults:`, then the pipeline's own entry, each with
   the server's target (`targets.<name>`) merged in;
4. the saved settings, in `<checkpoints>/_settings/<pipeline>.json`.
   The server writes this file; `stream.yaml` is never changed. `stream
   run` reads it too;
5. for one run only: the body of `POST .../run`.

`GET /api/pipelines/{p}/settings`:

```json
{"pipeline": "shop",
 "editable": ["trigger", "compute", "parallelism", "refresh_policy", "schema_evolution", "on_violation",
              "lineage_capture", "ingestion", "parameters"],
 "file":      {"trigger": {"kind": "on_arrival", "every": "250ms", "settle": "1s"}, "compute": "small",
               "parallelism": 2, "parameters": {"min_amount": "10", "region": "us"}, "...": "every field"},
 "saved":     {"trigger": {"kind": "every", "every": "30s"}, "parameters": {"min_amount": "100"}},
 "effective": {"trigger": {"kind": "every", "every": "30s"}, "compute": "small",
               "parameters": {"min_amount": "100", "region": "us"}, "...": "every field"},
 "sources": {"trigger": "saved", "compute": "stream.yaml", "parallelism": "compute", "refresh_policy": "default"},
 "parameters": [{"name": "min_amount", "type": "decimal", "value": "100", "file": "10.50", "saved": "100", "source": "saved", "referenced": true},
                {"name": "api_key", "type": "string", "value": "{{secret:api_key}}", "secret": "api_key", "file": "{{secret:api_key}}",
                 "source": "stream.yaml", "referenced": true}],
 "missing": [],
 "pools": [{"name": "small", "description": "shared laptop cores", "parallelism": 2,
            "max_concurrent_updates": 2, "running": 0, "pipelines": ["shop"]}],
 "choices": {"trigger": ["every", "on_arrival", "cron", "continuous", "manual"],
             "parameter_type": ["string", "int", "decimal", "double", "date", "timestamp", "bool", "identifier"],
             "...": "one list per enum field"},
 "updated_at": "2026-12-18T23:19:24Z",
 "version": "3d00beacd9760b66",
 "settings_hash": "559e4fc033483748e63c636f45c0aad6fa8be9f5fa5e994c0810118ae16d2ce1",
 "history_version": 3,
 "pending": {"since": "2026-12-18T23:20:02Z", "overrides": {"...": "as PUT"}, "full_refresh": false},
 "refresh_pending": false,
 "run_override": {"update_id": "7", "reason": "run with parameters region", "since": "2026-12-18T23:19:30Z",
                  "settings_hash": "7c1f..."}}
```

`file` is what stream.yaml gives, `saved` the saved layer (only the
fields it sets), `effective` the result. A source is `default`,
`stream.yaml`, `compute`, `saved` or `code`. `missing` names the
parameters the SQL uses that have no value. A pipeline built in Go, or
one that is not in stream.yaml, can change only `trigger` and `compute`.

**Parameter types.** Each parameter has a `type`: the one stream.yaml
declares (`min_amount: {type: decimal, default: "10.50"}`), or `string`
when it declares none. The types are `string`, `int`, `decimal`,
`double`, `date`, `timestamp`, `bool` and `identifier`. A value is
always sent as text, and the server checks it against the type: a value
that does not fit returns 400 and names the field
(`parameters.min_amount: "ten" is not a decimal: ...`). The value goes
into the SQL as one literal of its type, so it can never change the
shape of a query (ADR-0027).

**Secrets.** A parameter's value may be a secret reference,
`"{{secret:name}}"`. Its `secret` field names the secret; the value of a
secret is never in any answer of the API. A value that is the value of a
known secret is refused with 400, on PUT and on a run: save the
reference instead. The server masks every secret value it knows in every
answer, event and log line, as `<secret:name>`. The settings history
keeps the references, and a change's reason is saved with any secret
value in it masked.

`version` is the version of the saved layer; the `ETag` header gives the
same value. While a change waits (see below), it is the version of that
change. `settings_hash` is the content hash of the effective settings
that the next update records (see "Settings records"). `pending` is a
saved change that waits for the pipeline to be idle; it is absent when
there is none. `refresh_pending` is true when a saved change needs a full
refresh that has not completed yet. `run_override` is set while a run
with its own settings is installed.

`PUT /api/pipelines/{p}/settings` takes the saved layer, all of it
(fields left out are no longer saved):

```json
{"trigger": {"kind": "on_arrival", "every": "5s", "settle": "30s"},
 "compute": "large", "parallelism": 4, "refresh_policy": "new_data_only",
 "schema_evolution": "rescue", "on_violation": "drop", "lineage_capture": false,
 "ingestion": {"mode": "permissive", "skip_mode": "file", "chunk_retries": 5,
               "schema_policy": "evolve", "memory_bound": "256MiB"},
 "parameters": {"min_amount": "100"},
 "timeout": "30m", "retries": {"count": 3, "backoff": "30s", "max_backoff": "10m", "on": ["source", "timeout"]},
 "priority": 10, "run_as": "ingest"}
```

`run_as` is the identity the pipeline runs as (see "Identities"). A
change of it needs the admin role, rebuilds the pipeline with the new
identity's secrets and storage at its next idle point, and the result has
`"run_as_changed": true`.

`timeout`, `retries` and `priority` are the pipeline's update policy, as
in `stream.yaml`. `timeout` is how long one update may run (`"0"`: no
limit); an update that runs longer stops and fails with the error kind
`timeout`. `retries.count` is how many times a failed update is tried
again by itself (absent: no limit), `backoff` the first delay, which
doubles up to `max_backoff`, and `on` the failure kinds to try again
(`choices` lists them; absent: every kind). A `retries` value replaces
the one of `stream.yaml` whole. `priority` orders the pipeline's updates
in a full compute pool, higher first. A policy change applies at once and
does not replace the definition; the result has `"policy_changed": true`.
`GET` shows the three fields in `file` and `effective`, and their sources
in `sources`. They are fields of a SQL pipeline of `stream.yaml`; a
pipeline built in Go sets them in code (`schedule.WithPolicy`).

The trigger kinds are `every` (`every`), `on_arrival` (`every` is how
often to look for files, `settle` how long a file must be unchanged),
`cron` (`cron`, `timezone`), `continuous` and `manual`. `once` cannot be
saved. The result:

```json
{"dry_run": false, "definition_changed": true, "trigger_changed": true, "compute_changed": false,
 "changes": [{"table": "orders", "decision": "recompute", "reason": "definition changed",
              "action": "recompute", "category": "directly_breaking"}],
 "needs_full_refresh": false, "update_id": "4", "settings": {"...": "as GET"}, "message": "saved"}
```

A trigger change applies at once. A change to the definition (parameters,
parallelism, compute, table settings) replaces the running pipeline and
queues an update; `changes` says what each table will do, with its
`action` and `category` (see "Planned changes"). With
`dry_run=true` nothing is saved. A change whose `changes` has a
`breaking` decision returns 409 unless `full_refresh=true`. A bad value
returns 400, and so does a parameter name that no SQL file of the
pipeline uses, unless `stream.yaml` declares it or it is already saved,
a parameter value that does not fit its type, and a secret's value
written as plain text. `DELETE` takes the same query and returns the same
result.

**Stale writes.** Send the `version` you read in an `If-Match` header on
`PUT` and `DELETE` (`If-Match: "3d00beacd9760b66"`). When the settings
changed since, the server changes nothing and returns 412 with the
current version:

```json
{"error": "the settings changed since this page read them (version 5b4a1b612a4fd10a); load them again, then make the change",
 "version": "5b4a1b612a4fd10a"}
```

Without `If-Match` the change is made whatever the version (the last
writer wins). A dry run checks `If-Match` too.

**All or nothing.** A change applies to the saved file, the trigger and
the running definition together, or to none of them. The server first
replaces the definition in the scheduler, then writes the file; if the
write fails, the scheduler gets the old definition and trigger back and
the result is 500. A change that also needs a full refresh writes
`refresh_pending` into the saved file, and the flag is cleared only when
the full refresh completes. If the server stops before that, the full
refresh runs when it starts again.

**A busy pipeline.** A change that replaces the definition waits for the
pipeline's next idle point: the end of the running update, or for a
continuous pipeline the end of the current epoch. The server waits up to
3 seconds (the Go option `server.SettingsWait` changes this). When the change applies in that time, the result is as above.
If not, the result is 202 with `"pending": true`, and the change is kept
and applies at the idle point; `GET` shows it as `pending`. A second
change replaces a pending one. While a change is pending, a run with its
own settings returns 409. A pending change is kept in memory only: if the
server stops before it applies, it is lost and the saved file is as
before.

**Saved files that cannot be used.** At start-up, the server reads every
saved file. When a file cannot be read, or its settings do not build
(an unknown compute pool, a parameter value that does not fit its type),
only that pipeline is held back: an SQL pipeline does not run, and a
pipeline built in Go is paused. The log and a `settings_invalid` event
name the file and the error. `GET` and `PUT` on its settings return 409
with the same message; `DELETE` removes the file, and the pipeline runs
again after a restart.

The event log has a `settings_saved` event for each change that applied
(with its number in the history, the first 12 digits of its settings
hash, and the reason) and a `settings_failed` event for a pending change
that could not apply. Both name the actor.

### Drift and promotion

stream.yaml stays the source of truth: saved settings are an operator
layer for live tuning, and should end up in the file. **Drift** is a
saved setting whose value differs from what stream.yaml gives for the
server's target. `GET /api/pipelines/{p}/settings` has three more fields:

```json
{"target": "prod", "saved_settings": "allow",
 "drift": [{"setting": "trigger", "file": "manual", "saved": "every 30s"},
           {"setting": "parameters.min_amount", "file": "10", "saved": "100"}],
 "ignored": {"trigger": {"kind": "every", "every": "1m"}}}
```

`drift` lists the settings of the saved layer that change the file's
value, with both values as text (an empty `file` is stream's default).
A saved setting that holds the file's value is not drift. `ignored` is
present only with `saved_settings: refuse` (below).

`GET /api/settings/drift` lists every pipeline with a saved layer:

```json
{"target": "prod", "saved_settings": "allow",
 "pipelines": [{"pipeline": "shop", "drift": true, "applied": true,
                "changed": [{"setting": "trigger", "file": "manual", "saved": "every 30s"}],
                "same": ["compute"]}],
 "drifted": 1}
```

`drifted` counts the pipelines whose layer changes a setting, or cannot
apply to the file as it is now (`error` says why). `applied` is false for
a layer the target refuses. Pipelines built in Go are not listed.

`GET /api/pipelines/{p}/settings/patch` gives the stream.yaml keys that
make the file say what the saved layer says, for the drifted settings
only:

```json
{"pipeline": "shop", "target": "prod", "path": ["targets", "prod", "pipelines", "shop"],
 "changed": [{"setting": "trigger", "file": "manual", "saved": "every 30s"}],
 "keys": "trigger: { every: 30s }\n",
 "yaml": "# The saved settings of pipeline shop that differ from stream.yaml for target prod.\n# ...\ntargets:\n  prod:\n    pipelines:\n      shop:\n        trigger: { every: 30s }\n",
 "applied": true}
```

`keys` are the settings alone; `yaml` puts them under `path` with
comments that say where they go. Under a target, the keys merge into
`targets.<target>.pipelines.<pipeline>`, and parameters merge name by
name. With no target they go in the pipeline's entry under `pipelines:`,
whose `parameters` mapping is written whole. A parameter with a declared
type is written with it (`{ type: int, default: "100" }`). With no drift,
`keys` and `yaml` are empty. Commit the keys, deploy, then reset the
saved settings (`DELETE .../settings`). A pipeline built in Go returns
409: it has no entry in stream.yaml.

**`saved_settings: refuse`.** A target (or the whole file) can make
stream.yaml the only source of settings. Then `PUT .../settings` and
`POST .../settings/rollback` return 409 (`target prod refuses saved
settings (saved_settings: refuse): only stream.yaml counts...`). A saved
file found under the checkpoints at start does not apply and holds back
nothing: the pipeline runs with stream.yaml, the file shows as `ignored`
and as drift with `applied: false`, and the history is left as it is.
`DELETE .../settings` deletes that file (recorded in the history as a
reset). A run with its own settings (`POST .../run` with a body) is
still allowed: it saves nothing.

### Settings history

Every change that applies (PUT, DELETE, rollback) is a new **version** of
the pipeline's settings, numbered from 1. `?reason=` on PUT and DELETE
(one line, at most 500 bytes) says why. The history keeps the last 100
versions of each pipeline (config `history.settings_versions`, Go option
`server.SettingsHistory`), in `<checkpoints>/_settings/history/<pipeline>.json`.
`GET .../settings` gives the number in effect as `history_version`, and a
change's result gives its number as `history_version`.

`GET /api/pipelines/{p}/settings/history`:

```json
{"pipeline": "shop", "current": 3, "keep": 100,
 "versions": [
  {"version": 3, "previous": 2, "time": "2026-12-19T10:02:11Z", "actor": "alice", "action": "rollback",
   "reason": "roll back to version 1", "restores": 1, "etag": "3d00beacd9760b66",
   "settings_hash": "559e4fc0...", "saved": {"trigger": {"kind": "every", "every": "1h"}},
   "effective": {"...": "every field, as effective in GET .../settings"}},
  {"version": 2, "previous": 1, "time": "2026-12-19T09:40:00Z", "actor": "bob", "action": "set",
   "etag": "5b4a1b612a4fd10a", "settings_hash": "7c1f...", "saved": {"...": "..."}, "effective": {"...": "..."}}]}
```

`previous` is the version that was in effect before (0: none, stream.yaml
alone). `action` is `set` (PUT), `reset` (DELETE), `rollback`, or
`imported`: the server found saved settings with no history (saved before
the history was kept) and recorded them as they were. `etag` is the
version of the saved layer, as `version` in `GET .../settings`;
`settings_hash` names the settings record of the settings in effect;
`saved` is the saved layer and `effective` the settings in effect, both
as they were when the version was saved. `full_refresh` is set when the
change rebuilt the tables. `GET .../settings/history/{version}` returns
one entry; a version the history no longer keeps, or never had, is 404.

`GET /api/pipelines/{p}/settings/diff?from=2&to=3` compares two versions,
field by field:

```json
{"pipeline": "shop", "from": 2, "to": 3,
 "saved":     [{"field": "parameters.min_amount", "from": "100"}],
 "effective": [{"field": "parameters.min_amount", "from": "100", "to": "10"},
               {"field": "trigger.every", "from": "30s", "to": "1h"}]}
```

`from` and `to` in a change are absent when the field is not set.
`effective` compares the settings in effect, `saved` the saved layers.
Without `to`, the version in effect; without `from`, the version before
`to`. Version 0 is no saved settings: stream.yaml alone, as it is now.

`POST /api/pipelines/{p}/settings/rollback` with `{"version": 1, "reason":
"..."}` saves the saved layer of that version again, as a new version.
It takes the path of PUT: the same checks (a compute pool or a parameter
that is gone is a 400), `dry_run`, the decision of each table,
`full_refresh` for a breaking change, `If-Match` and 412, and the pending
rules. Its result is PUT's, with `restores`. The default reason is "roll
back to version N"; version 0 is a reset.

**Order and crashes.** A change writes its history entry before the saved
file. If the file cannot be written, the entry is taken out again and
the result is 500. If the server stops between the two writes, the entry
describes a change that never applied: the server takes it out when it
starts. A version number is never given twice.

### Settings records

Every update records the content hash of the settings it ran with, in
the update's `settings_hash` (`GET /api/pipelines/{p}/updates/{id}`).
The hash is the SHA-256 of the effective settings: trigger, compute,
parallelism, table and ingestion settings, and every parameter value. A
parameter that refers to a secret is recorded as its reference
(`{{secret:name}}`), never as the secret's value.
`GET /api/pipelines/{p}/settings/records/{hash}` returns the record:

```json
{"hash": "559e4fc0...", "version": 1, "pipeline": "shop",
 "settings": {"trigger": {"kind": "every", "every": "30s"}, "compute": "default", "parameters": {"smallest": "100"},
              "...": "every field, as effective in GET"}}
```

An unknown hash returns 404, and a hash that is not 64 hex digits 400.
The records are files under `<checkpoints>/_settings/records/<pipeline>/`;
the server writes one for each set of settings it runs with, and never
removes one.

`POST /api/pipelines/{p}/run` with a body runs one update with other
settings:

```json
{"parameters": {"min_amount": "20"}, "compute": "large", "parallelism": 8}
```

The body takes the fields of the PUT body except `trigger`, `timeout`,
`retries` and `priority`, which belong to the pipeline, not to one run
(400).
`full_refresh=true` and `dry_run=true` are query flags, as on `PUT`. Only
that update uses the body. The scheduler
installs the run's definition when the update gets its slots, and puts
the saved one back as soon as the update ends, whatever its outcome. A
queued run that is canceled installs nothing. A run whose pipeline got
another definition while it waited fails without running. The update's
reason names what changed, but not the values (`run with parameters
min_amount`); the values are in the update's settings record. The result
has the run's `settings_hash`, and `update_id` when the update has
already opened.

A dry run returns the result above without running. When the run changes
the definition, the result also has `revert_changes`, the decision of each
table at the update after the run, when the saved definition comes back
(with `action` and `category`, as `changes` has them),
and `warnings`, such as a table that is computed again from its history
twice, or rows of the run that stay in a table. A run whose way back is
`breaking` returns 409 with that result, even with `full_refresh`: change
the pipeline's settings instead.

The run cannot change which pipelines the pipeline reads or feeds, nor
add, drop or move a source (a source keeps its progress under its name):
those return 409. An empty body is the plain `run` action, or with
`full_refresh=true` the `full-refresh` action. A body that changes
nothing (the values in effect already) is the plain action too.

### Planned changes

Every list of planned changes (`changes` and `revert_changes` of a
settings change, of a rollback and of a run with its own settings, and
`changes` of `POST /api/editor/changes`) gives each table its `decision`,
its `reason`, an `action` and a `category` (ADR-0035):

```json
[{"table": "orders", "decision": "unchanged", "reason": "same definition and schema", "action": "keep"},
 {"table": "silver", "decision": "recompute", "action": "recompute", "category": "directly_non_breaking",
  "reason": "definition changed, but it only adds columns: the other columns keep their values"},
 {"table": "totals", "decision": "keep", "action": "keep", "category": "indirectly_non_breaking",
  "reason": "an input changed (silver), but not the rows this table reads: it keeps its rows and is not computed again"}]
```

| `action` | What the update does with the table |
| --- | --- |
| `create` | a new table: computed from the history of its inputs |
| `recompute` | computed again from the history of its inputs; only the difference is written |
| `full_refresh` | dropped and rebuilt from its sources; a `breaking` decision needs `full_refresh=true` |
| `keep` | its rows and state stay; it takes in new data only |
| `check_only` | only checks that report changed (expectations with no `ON VIOLATION` clause): the rows and state stay, the table is not computed again, and the checks are measured over the stored rows (a `checks_run` event). An AUTO CDC table is computed again instead, because its checks read the change events |
| `remove` | the table left the pipeline; its stored data stays |

| `category` | Meaning |
| --- | --- |
| `directly_breaking` | the table's own definition changed, and its rows can change |
| `directly_non_breaking` | the table's own definition changed, but only by added columns or report-only checks: the rows of its other columns stay |
| `indirectly_breaking` | its own definition is the same; a table or source above it changed in a way that can change its rows |
| `indirectly_non_breaking` | its own definition is the same; what changed above it leaves the rows it reads as they were |

`category` is absent for a table that nothing changed and for a new one.
An `indirectly_non_breaking` table has the decision `keep`, except when
the reason says it is computed again all the same: when a table of the
pipeline has `refresh_policy = new_data_only`, when a table computed again
has a lookup join, or when its table gains columns through `SELECT *`.
A backfill's `changes` carry no action or category.

### Backfills

A backfill runs a SQL pipeline of `stream.yaml` once for each value of
one parameter, one value after the other (ADR-0031). Each value is a
recorded update of the pipeline with its own settings record, and its
reason names the value: `backfill 3: day=2026-12-01 (1 of 3)`.

A value reads its own input, and never moves the pipeline's own place in
its sources. A source whose path or table changes with the value is read
under a name of its own, `<source>__backfill_<12 hex digits of the
place>`, and keeps its progress under that name. The other sources and
every table stay as the pipeline has them. So a value adds the rows of
its input to the tables, as new data, and the next update of the
pipeline reads only what is new in its own sources. The same place always
gets the same name, so a value that runs again reads nothing new.

`POST /api/pipelines/{p}/backfills` starts one:

```json
{"parameter": "day", "values": ["2026-12-01", "2026-12-02"], "reason": "late files"}
{"parameter": "day", "from": "2026-12-01", "to": "2026-12-07", "step": "1", "dry_run": true}
```

Give `values`, or `from` and `to`, not both. A range takes a `date`
parameter (`step` is a number of days, such as `1` or `7d`; 1 when not
given), a `timestamp` parameter (`step` is a duration, such as `1h`), or
an `int` parameter (`step` is a whole number; 1 when not given). A
backfill has at most 1000 values. A value is checked against the
parameter's type, and cannot be a secret reference. The parameter must be
one that a SQL file of the pipeline uses, and not an identifier.
`reason` follows the rules of the settings reason.

The result has the plan of each value: the sources it reads under their
own names (`sources`: `source`, `reads`, `as`), the decision of each
table (`changes`: `new_data` for a table the backfill feeds, `unchanged`
for the others), and `refused` when the value cannot run:

```json
{"dry_run": false, "plan": [{"value": "2026-12-01",
   "sources": [{"source": "orders_files", "reads": "landing/2026-12-01/", "as": "orders_files__backfill_1a2b3c4d5e6f"}],
   "changes": [{"table": "orders", "decision": "new_data", "reason": "adds the rows of day=2026-12-01 as new data"}]}],
 "backfill": {"id": "3", "state": "running", "...": "as in GET"}}
```

A dry run returns 200 with the plan and starts nothing. A start returns
202 with the backfill. When a value is refused, the start returns 409
with the plan, and an `error` and a `message` that name each refused
value. A value is
refused when:

- with that value, every source reads the same place as the pipeline's
  own (the backfill would read nothing);
- with that value, the pipeline reads a source it does not have;
- a table would not stay as the pipeline defines it, for example a new
  column (`schema_grew`) or a `breaking` change: a backfill never changes
  a table's definition, and never fully refreshes one.

Other answers: 400 for a bad body; 409 for a Go pipeline, for a pipeline
that has not committed an update yet (run it first), for a settings
change that waits for the pipeline to be idle, and while another backfill
of the pipeline runs.

`GET /api/pipelines/{p}/backfills` lists the pipeline's backfills,
newest first (the last 50). `GET /api/pipelines/{p}/backfills/{id}`
returns one:

```json
{"id": "3", "pipeline": "shop", "parameter": "day", "state": "running",
 "actor": "alice", "reason": "late files", "created": "2026-12-19T10:00:00Z", "ended": null,
 "values": [{"value": "2026-12-01", "state": "completed", "update_id": "41", "rows": 1840,
             "rows_read": 1840, "duration_ms": 4200, "settings_hash": "559e4fc0..."},
            {"value": "2026-12-02", "state": "running", "update_id": "42", "rows": 0, "rows_read": 0, "duration_ms": 0},
            {"value": "2026-12-03", "state": "pending", "rows": 0, "rows_read": 0, "duration_ms": 0}]}
```

A backfill is `running`, `completed`, `failed`, `canceled` or
`interrupted`; a value is `pending`, `running`, `completed`, `failed`,
`canceled` or `interrupted`. A backfill stops at the first value that
does not complete. `POST .../backfills/{id}/cancel` cancels a running
backfill and its running update (409 when it is not running).
`POST .../backfills/{id}/resume` runs the values of a failed, canceled
or interrupted backfill that did not complete, and returns 202.

The backfills are saved in `<checkpoints>/_settings/backfills/<pipeline>.json`.
A backfill that was running when the server stopped is `interrupted`
when the server starts again; resume it to run the rest. A value that
had completed is not run again.

The trade-off: the rows of a backfill are in the tables, but not in the
history of the pipeline's own sources. A later recompute or full refresh
of a table computes it again from the pipeline's own sources only, so it
drops the rows of every backfill; run the backfill again after it.

### JSON Schemas

`GET /api/schema/stream.yaml` returns the JSON Schema (draft 2020-12) of
`stream.yaml`: every key the file takes, the values of each enumerated
key, and the two forms of a parameter. `GET /api/schema/settings`
returns the JSON Schema of the body of `PUT .../settings` and of a run
with its own settings. Both answer with `Content-Type:
application/schema+json`. Editors use them to complete and check the
file; for example, in VS Code with the YAML extension:

```yaml
# yaml-language-server: $schema=http://127.0.0.1:8081/api/schema/stream.yaml
```

The schemas are also in the repository, under `config/schema/`. Tests
keep them equal to the keys the parser takes and to the fields of the
settings body.

## Notifications

`stream serve` posts notices to the webhooks of `notifications:` in
`stream.yaml`. A rule picks the events each target gets, and may limit
them to some pipelines:

| Event | When | `details` |
|---|---|---|
| `update_failed` | an update failed | `failures_in_a_row`, and `retry_in_seconds` or `retries_stopped` |
| `freshness_warn`, `freshness_breach`, `freshness_recovered` | a table's freshness level changed | `measure`, `age_seconds`, `previous`, `bound_seconds`, `cause` |
| `settings_changed` | a pipeline's saved settings changed | `fields` (names, not values), `settings_hash`, `definition_changed`, `full_refresh`, `history_version`, `action` (`set`, `reset`, `rollback`), `actor`, `restores` (a rollback), `reason` |
| `budget_held` | a budget limit paused or failed a pipeline | `dimension`, `action`, `used`, `limit`, `window_end`, `auto_resume` |
| `maintenance_started`, `maintenance_ended` | a maintenance window opened or closed | `cron`, `duration_seconds`, `pipelines`, `reason`, `until` |

Each notice is one `POST` with this body (format `json`, the default):

```json
{"version": 1, "id": "5f1c0a9e2b7d4c3a8e6f0b1d", "service": "shop",
 "event": "update_failed", "level": "error", "pipeline": "orders",
 "message": "update 12 failed (source): read landing/2.json: ...; it is tried again in 1m0s",
 "time": "2026-12-19T10:42:00Z", "update_id": 12, "error_kind": "source",
 "details": {"failures_in_a_row": 2, "retry_in_seconds": 60}}
```

`version` changes only when a change would break a reader. `id`
identifies the delivery: a retry sends the same `id`, so a receiver can
drop a repeat. `level` is `info`, `warn` or `error`. `pipeline` is absent
for a window of a pool, which has `pool`; `update_id`, `error_kind`,
`table` and `details` are absent when they do not apply.

Headers: `X-Stream-Event` (the event), `X-Stream-Delivery` (the `id`), and
for a target with a `secret`, `X-Stream-Timestamp` (Unix seconds) and
`X-Stream-Signature`: `sha256=` and the hex HMAC-SHA256, keyed with the
secret, of the timestamp, a `.`, and the body. Compute the same, compare
with a constant-time compare, and refuse a timestamp far from your clock.

With `format: slack` the body is a Slack incoming-webhook message:
`{"text": "[shop] orders: update 12 failed (source): ..."}`.

Delivery never holds a pipeline up. Each target has a queue of 100
notices and its own worker; when the queue is full, the notice is
dropped. An attempt has `timeout` (default 5s). A network error, a 5xx
or a 429 is tried again up to `retries` times (default 3), after 1s, 2s,
4s and so on; any other answer fails at once. A failed or dropped
delivery is a `notification_failed` or `notification_dropped` event, and
every outcome counts in `stream_notifications_total`. When the server
stops, it sends what is queued for up to 10 seconds.

## Monitoring

`GET /metrics` (Prometheus text format):

| Metric | Type | Labels |
|---|---|---|
| `stream_updates_total` | counter | pipeline, cause, state |
| `stream_update_duration_seconds` | histogram | pipeline, cause |
| `stream_epochs_total` | counter | pipeline |
| `stream_epoch_retries_total` | counter | pipeline |
| `stream_flow_rows_written_total` | counter | pipeline, table, sign (`added`, `removed`) |
| `stream_flow_rows_read_total` | counter | pipeline, table |
| `stream_flow_bytes_written_total` | counter | pipeline, table |
| `stream_epoch_stage_seconds` | histogram | pipeline, stage (`plan`, `read`, `compute`, `write`, `checkpoint`) |
| `stream_expectation_passed_total` | counter | pipeline, table, expectation |
| `stream_expectation_failed_total` | counter | pipeline, table, expectation |
| `stream_expectation_dropped_total` | counter | pipeline, table, expectation |
| `stream_source_rows_read_total` | counter | pipeline, source |
| `stream_source_bytes_read_total` | counter | pipeline, source |
| `stream_source_read_seconds` | histogram | pipeline, source |
| `stream_state_rows` | gauge | pipeline, node |
| `stream_state_rows_updated_total`, `stream_state_rows_removed_total` | counter | pipeline, node |
| `stream_state_rows_expired_total` (entries a watermark dropped), `stream_late_rows_total` (rows a watermark dropped as late) | counter | pipeline, node |
| `stream_table_files_added_total`, `stream_table_files_removed_total` | counter | pipeline, table |
| `stream_failures_total` | counter | pipeline, kind (`source`, `compute`, `table`, `sink`, `state`, `checkpoint`, `expectation`, `gate`, `schema`, `contract`, `upstream`, `budget_exceeded`, `timeout`, `waiting`, `canceled`, `other`) |
| `stream_epoch_alloc_bytes_total` | counter | pipeline |
| `stream_epoch_gc_pause_seconds_total` | counter | pipeline |
| `stream_epoch_cpu_seconds_total` | counter | pipeline |
| `stream_epoch_heap_bytes` | gauge | pipeline |
| `stream_table_decisions_total` | counter | pipeline, table, decision |
| `stream_schema_changes_total` | counter | pipeline, table |
| `stream_source_backlog` | gauge | pipeline, source |
| `stream_source_poll_seconds` | histogram | pipeline |
| `stream_state_bytes` | gauge | pipeline, node (`"<id> <label>"`, such as `"4 aggregate"`; `""` for the whole pipeline) |
| `stream_pipeline_state` | gauge (1 for the current state) | pipeline, state |
| `stream_table_bytes`, `stream_table_files`, `stream_table_rows`, `stream_table_versions` | gauge | pipeline, table |
| `stream_table_last_commit_timestamp_seconds` | gauge | pipeline, table |
| `stream_event_log_dropped_lines_total` | counter | pipeline |
| `stream_pool_queue_seconds` | histogram | pool: how long each update waited for its slots (of the pool, then of the service) |
| `stream_pool_queued` | gauge | pool (`""`: the service's own limit): updates that wait for a slot now |
| `stream_pool_slots`, `stream_pool_slots_in_use` | gauge | pool: its `max_concurrent_updates` (0: no limit), and the slots in use |
| `stream_notifications_total` | counter | target, event, outcome (`delivered`, `failed`, `dropped`) |
| `process_cpu_seconds_total` | counter | |
| `go_memstats_heap_alloc_bytes`, `go_memory_total_bytes` | gauge | |
| `go_goroutines` | gauge | |
| `go_gc_cycles_total` | counter | |
| `go_gc_pause_seconds_total` | counter | |

The counters restart at 0 when the process does, and the registry lives in
one process. The durable record of the same numbers is the engine's event
log, under `<checkpoints>/<pipeline>/events/`: every number above except
the `go_*` and `process_*` families is in it, per epoch, so another process
can read a finished run long after it ended. See
[plans/development/2026-12-10-metrics-parity.md](../plans/development/2026-12-10-metrics-parity.md)
for the full map against what a Spark cluster reports, including what does
not apply here and why.

The run model the API returns is built from that log and not from the
engine's memory, so a server restarted on the same lake answers these
endpoints with what it answered before. `stream_event_log_dropped_lines_total`
counts the lines of the log that could not be read, such as the half
written line a crash leaves: while it is 0, the model holds everything
the engine wrote. What is not in the log, and so starts empty after a
restart, is listed in the package comment of `observe`.

# stream

A Go framework for declarative streaming data pipelines: streaming tables,
materialized views, AUTO CDC (SCD type 1 and 2), expectations, joins and
aggregates, and an engine that runs many pipelines at the same time. It is in
the style of Databricks Lakeflow / Spark Declarative Pipelines, written in Go
with no third-party modules so far.

Every dataset is a stream of changes (a Z-set: rows with +1/-1 weights), so
streaming tables, materialized views and CDC tables all run on one incremental
engine. Output is exactly-once: the engine works in micro-batch epochs with an
offset log and a commit log.

## Quick start

No Go structs and no declared types: columns are named by strings, and each
schema comes from the data and grows when new fields appear.

```go
import (
    "github.com/uhstray-io/stream"
    "github.com/uhstray-io/stream/engine"
)

// 1. A pipeline. Its tables are stored under the lake folder.
pipeline := stream.NewPipeline("shop", stream.Storage("s3://lake/shop"))

// 2. Bronze: read JSON files; the schema comes from the data.
viewFiles := pipeline.ReadFiles("page_view_files", "s3://landing/page_views/", stream.JSON)
raw := pipeline.StreamingTable("page_views_raw", viewFiles)

// 3. Silver: every column ("*" follows new columns), only rows with a user.
hasUser := stream.Expect("has_user", "user_id IS NOT NULL", stream.Drop)
views := pipeline.StreamingTable("page_views", raw.Select("*"), hasUser)

// 4. Gold: views per day, kept up to date incrementally.
pipeline.MaterializedView("views_per_day", views.GroupBy("day").Agg(stream.Count().As("views")))

// 5. Run it: process what is there, then stop.
pipelineEngine := engine.New(engine.Checkpoints("s3://lake/_checkpoints"))
pipelineEngine.Add(pipeline, engine.Triggered())
err := pipelineEngine.Run(ctx)
```

The same pipeline can be written in SQL, in `.sql` files that
`stream run DIR` runs:

```sql
CREATE OR REFRESH STREAMING TABLE page_views (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
) AS SELECT * FROM STREAM(page_views_raw);
```

## Data quality gates

A rule on a table is a declared boundary: the table may not publish an
epoch until its rules clear. The engine computes the epoch, measures the
rules on that output, and only then writes anything. A rule that refuses
the epoch leaves every table at the version it already had, writes no
commit record, and leaves the offsets where they were, so fixing the rule
or the data and running again reads the same input.

There are two kinds of rule.

**A row-level rule** (`stream.Expect`, SQL `CONSTRAINT name EXPECT (...)`)
is a condition on one row:

| Policy | A row that fails the rule | SQL |
|---|---|---|
| `stream.Warn` | is kept, and counted | `CONSTRAINT c EXPECT (...)` |
| `stream.Drop` | is left out, and counted | `... ON VIOLATION DROP ROW` |
| `stream.Quarantine` | is left out and written to the table's quarantine table | `... ON VIOLATION QUARANTINE` |
| `stream.Fail` | stops the update; nothing of it is written | `... ON VIOLATION FAIL UPDATE` |

**A table-level gate** (`stream.Gate`, SQL `CONSTRAINT name GATE (...)`) is
a rule about the table the epoch leaves behind, not about one row:

| Rule | Holds while |
|---|---|
| `unique(col, ...)` | no key is in the table twice (null keys are ignored, as in SQL) |
| `row_count() >= n` | the table has at least n rows; also `<=`, `<`, `>`, `=` |
| `row_count() BETWEEN a AND b` | the row count is inside the bounds |

A gate takes `stream.Warn` or `stream.Fail` only: one number about the
whole table names no row to drop or quarantine. In SQL, no `ON VIOLATION`
clause is the warn form.

```go
pipeline.StreamingTable("orders", orders,
    stream.Expect("has_customer", "customer_id IS NOT NULL", stream.Quarantine),
    stream.Gate("one_per_order", "unique(order_id)", stream.Fail))
```

```sql
CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION QUARANTINE,
  CONSTRAINT one_per_order GATE (unique(order_id)) ON VIOLATION FAIL UPDATE
) AS SELECT * FROM STREAM(orders_raw);
```

The **quarantine table** of a table is a sibling of it, at the table's
location with `_quarantine` after it
(`engine.QuarantineLocation(pipeline.TableLocation("orders"))`). Read it as
any other table. It is committed with the same epoch as the table, so a
reader never sees the rows that were let through without the rows that
were kept out, and it is exact after a crash and a replay. Each row keeps
`_rules`, the names of every rule it broke, then its own columns.

A gate never rescans the table: it keeps a running figure that the epoch's
delta updates, checkpointed with the table's state, restored after a
restart, rolled back when an epoch fails, and rebuilt from nothing by a
full refresh or a recompute by difference. A rule is part of the table's
definition, so changing one changes the fingerprint: the table is
recomputed and the new rule applies to the rows already stored.

Every epoch records, per rule, the rows that passed, failed, were dropped
and were quarantined, and for a gate the measured value and the rule it
was measured against. A refused epoch records them too, so a stopped
pipeline explains itself from the event log alone. `stream validate` binds
every rule before any data is read and prints them in the Explain tree.

See [examples/table-quality-gates](examples/table-quality-gates/) and
[examples/table-expectations](examples/table-expectations/).

## Command line

Install the `stream` command with `go install ./cmd/stream`. The commands
take a project folder (every folder with `.sql` files is a pipeline) or its
`stream.yaml` file:

```sh
stream validate DIR             # parse and bind every SQL file; print each table's schema and plan
stream run DIR                  # process what is there, then stop (--continuous keeps running)
stream show TABLE --dir DIR     # print a table's rows, schema, or version history
stream serve DIR                # run as a service, with a dashboard, an API and metrics
```

## Run it as a service

`stream serve` runs the pipelines until it is stopped. It checks the
sources for new input, runs an update when there is some, and serves a
dashboard, an HTTP API and Prometheus metrics. A `stream.yaml` in the
project folder sets the storage, the triggers and the server:

```yaml
name: shop
storage: s3://lake/shop             # or a local folder; default ./_lake
s3:                                 # optional; else the AWS_* environment variables
  region: eu-west-1
  access_key_id: ${S3_KEY_ID}
  secret_access_key: ${S3_SECRET}
pipelines:
  - name: ingest
    sql: pipelines/ingest           # every .sql file in the folder
    trigger: on_arrival             # run soon after a file lands
  - name: analytics
    sql: pipelines/analytics
    trigger: { cron: "@hourly" }
```

```sh
$ stream serve my-lake
stream serve shop: ingest (on_arrival 250ms settle 1s), analytics (cron "@hourly")
  dashboard    http://127.0.0.1:8081/
  metrics      http://127.0.0.1:8081/metrics
  ...
Ctrl-C to stop.
```

- **Dashboard:** open the printed URL. It shows every pipeline, its graph
  of tables, each update with its flows and timings, and each table's
  schema, versions and rows.
- **Catalog:** the Catalog Explorer lists every table of the lake as
  `catalog.schema.table`, in the style of Unity Catalog: the catalog is
  the lake, the schema is the pipeline that owns the table. A table page
  shows its columns, sample rows, version history, lineage and details.
  The catalog is kept in the lake itself, as readable JSON under
  `<storage>/_catalog/`, so another program can read it; tables already in
  a lake appear without any action. SQL can name a table in full:
  `SELECT * FROM main.ingest.orders`.
- **Metrics:** Prometheus text format at `/metrics`. `/healthz` and
  `/readyz` are for health checks.
- **Auth:** the default address, `127.0.0.1:8081`, is reachable from this
  machine only, and needs no token. To listen on another address
  (`--addr` or `server.address`), set a token in `STREAM_TOKEN`. The API
  and `/metrics` then need `Authorization: Bearer <token>`, and the
  dashboard asks for the token.
- **Stop:** Ctrl-C or SIGTERM stops cleanly. Running updates resume from
  their checkpoints at the next start.

### Triggers

A trigger says when the service looks at a pipeline's sources. It runs an
update when one of them has input the pipeline has not processed, or when
an upstream pipeline commits a table it reads.

| In `stream.yaml` | What it does |
|---|---|
| `{ every: 30s }` | Looks every 30 seconds. The default is `{ every: 10s }`. |
| `on_arrival` | Looks four times a second and runs soon after a file lands. |
| `{ on_arrival: 250ms, settle: 1s }` | The same, with how often it looks and how long new input must hold still. |
| `continuous` | Runs updates back to back. |
| `{ cron: "@hourly" }` | Looks at the times of a cron expression; add `timezone:` for a zone. |
| `manual` | Runs only when asked, or when an upstream pipeline commits. |

`on_arrival` is for a folder that files land in. Looking four times a
second is cheap: a file source asks its folder for a change token instead
of listing it, so a check of an unchanged folder of ten thousand files
costs about 68 µs instead of about 455 ms.

It waits for the new input to stop changing for the settle window before it
starts an epoch. That gathers a burst of files into few epochs, and it
keeps a file that is still being written out of one: a file's size is part
of what names it, so a growing file holds the epoch back. Write each file
under a temporary name and rename it into place, the way the file source
asks for (names starting with `_` or `.` are skipped), and it is whole the
moment the service sees it. The settle window is for a writer that cannot
do that, and must be longer than the gaps it leaves.

In Go the same triggers are `schedule.Every`, `schedule.OnArrival`,
`schedule.Continuous`, `schedule.CronTrigger`, `schedule.Manual` and
`schedule.Once`. See [examples/run-on-arrival](examples/run-on-arrival/).

The same server runs inside a Go program with `server.New` (Go pipelines)
or `server.FromConfig` (a loaded `stream.yaml`).

## Examples

[examples/](examples/README.md) has one standalone program per folder, each
showing one way to use stream: SQL and Go pipelines, AUTO CDC, rules,
schema evolution, incremental runs, edited definitions, full refresh,
checkpoints, continuous runs, file-arrival triggers, the dashboard and S3. A few to start with:

```sh
go run ./examples/sql-one-file            # one .sql file, one table
go run ./examples/go-one-table            # the same in Go
go run ./examples/sql-medallion           # bronze, silver and gold in SQL
go run ./examples/go-medallion            # the same pipeline in Go; same tables
go run ./examples/run-definition-change   # edit a query: only the rows that differ are written
go run ./examples/table-quality-gates     # a gate stops an epoch; held rows go to a quarantine table
go run ./examples/run-on-arrival          # an epoch soon after each file lands
go run ./examples/run-serve -wait         # a project with the dashboard on 127.0.0.1:8081
```

## What this combination makes possible

You can delete a pipeline's code entirely, rewrite it from scratch, point it at the same raw files, and get byte-identical output. That's not a feature of any single component — it only exists because replay, exactly-once, and source-as-truth all hold at once. You can run two versions of the same pipeline side by side on identical inputs and know any difference is in the logic, not the infrastructure. You can answer "what did this table contain on March third" without a time machine, because the version history plus the raw files give you that directly. You can take a pipeline that ran for a year, change one node's type, and the system tells you exactly which downstream rows moved and which didn't — without a full recompute unless you ask for one. None of those four things are possible if even one of those guarantees is missing.

## Status

A working single-process engine. Pipelines are written in Go or SQL with
no structs. The engine supports schema evolution, recompute by difference,
exactly-once output, local and S3 storage, and a service with a dashboard.
Everything above runs today and is covered by tests (`make check`).

Speed at 1M rows (median of 5 runs on a laptop):

| Step | Time |
|---|---:|
| Add 1 row to a running pipeline | 12 ms |
| Add 10k rows to a running pipeline | 28 ms |
| Initial load, bronze, silver and gold | 0.64 s |
| Recompute after a query edit | 0.65 s |

Not yet built: event-time windows, Parquet, state larger than memory,
Kafka and database CDC connectors, distributed execution. See
[the handoff](plans/development/2026-12-08-project-state-and-handoff.md)
for the full state and the open work.

Requires Go 1.27. No third-party modules so far; one is added only with an
explicit reason, the owner's sign-off on its full dependency list, and
no C code (ADR-0015).

## Where the code starts

The `.go` files at the root are the package users import,
`github.com/uhstray-io/stream`; Go puts a module's main package there.
Start with `doc.go` (the overview), then `pipeline.go` (`NewPipeline`, the
table kinds) and `frame.go` (the DataFrame API). Every other folder is a
package of its own; [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#package-map)
maps them, and [examples/](examples/) has one runnable program per feature.

## Conventions

- **[AGENTS.md](AGENTS.md)** — canonical operating instructions for AI agents.
- **[docs/KICKSTART.md](docs/KICKSTART.md)** — set up, run, and develop here.
- **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — current-state architecture.
- **[Project state and handoff](plans/development/2026-12-08-project-state-and-handoff.md)**
  — what is built, the artifacts, the open work. Start here to continue.
- **[plans/](plans/)** — development plans and architecture decision records.

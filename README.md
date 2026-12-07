# stream

A Go framework for declarative streaming data pipelines: streaming tables,
materialized views, AUTO CDC (SCD type 1 and 2), expectations, joins and
aggregates, and an engine that runs many pipelines at the same time. It is in
the style of Databricks Lakeflow / Spark Declarative Pipelines, written in Go
with the standard library only.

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
p := stream.NewPipeline("shop", stream.Storage("s3://lake/shop"))

// 2. Bronze: read JSON files; the schema comes from the data.
viewFiles := p.ReadFiles("page_view_files", "s3://landing/page_views/", stream.JSON)
raw := p.StreamingTable("page_views_raw", viewFiles)

// 3. Silver: every column ("*" follows new columns), only rows with a user.
hasUser := stream.Expect("has_user", "user_id IS NOT NULL", stream.Drop)
views := p.StreamingTable("page_views", raw.Select("*"), hasUser)

// 4. Gold: views per day, kept up to date incrementally.
p.MaterializedView("views_per_day", views.GroupBy("day").Agg(stream.Count().As("views")))

// 5. Run it: process what is there, then stop.
e := engine.New(engine.Checkpoints("s3://lake/_checkpoints"))
e.Add(p, engine.Triggered())
err := e.Run(ctx)
```

The same pipeline can be written in SQL, in `.sql` files that
`stream run DIR` runs:

```sql
CREATE OR REFRESH STREAMING TABLE page_views (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
) AS SELECT * FROM STREAM(page_views_raw);
```

## Examples

Runnable examples are in [examples/](examples/README.md), with a
step-by-step walkthrough:

```sh
go run ./examples/medallion       # bronze, silver and gold over four days, in Go
go run ./examples/medallion-sql   # the same pipeline as .sql files; same output
go run ./examples/local           # three pipelines in one engine, on the local disk
go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style   # the same on MinIO
go run ./examples/typed           # the optional API with Go structs
```

The medallion example shows schema evolution (a new field appears on day 2),
an edited table definition that is recomputed and writes only the rows that
differ (day 3), AUTO CDC with updates and deletes, and incremental days.

## Status

Early development. The first milestone is a single-process engine that is
correct, exactly-once and well tested. The API above is the target shape; the
packages are being written now. See the plan:
[plans/development/2026-12-07-stream-engine-foundation.md](plans/development/2026-12-07-stream-engine-foundation.md).

Requires Go 1.27. No third-party modules.

## Conventions

- **[AGENTS.md](AGENTS.md)** — canonical operating instructions for AI agents.
- **[KICKSTART.md](KICKSTART.md)** — set up, run, and develop here.
- **[ARCHITECTURE.md](ARCHITECTURE.md)** — current-state architecture.
- **[plans/](plans/)** — development plans and architecture decision records.

# sql-many-pipelines

Three SQL pipelines in one engine. Each pipeline is a folder of `.sql`
files. One pipeline reads the tables of another, and the engine works out
the order by itself.

```sh
go run ./examples/sql-many-pipelines              # from the repo root
go run .                                          # from this folder
go run ./examples/sql-many-pipelines -dir ./demo  # choose the folder (new or empty)
```

## Files

| Pipeline | File | Tables |
|---|---|---|
| `ingest` | [`pipelines/ingest/ingest.sql`](pipelines/ingest/ingest.sql) | `orders` (from JSON files, with a rule), `customers` (AUTO CDC from CSV files) |
| `reports` | [`pipelines/reports/reports.sql`](pipelines/reports/reports.sql) | `spend_per_customer`, `revenue_per_region`: they read `orders` and `customers` of `ingest` |
| `audit` | [`pipelines/audit/audit.sql`](pipelines/audit/audit.sql) | `large_orders`, `large_orders_per_customer`: from the order files, on its own |

The input is in [`landing/`](landing/). [`main.go`](main.go) copies
everything into a new project folder, loads each pipeline, runs the engine
once, and prints what it did and every table.

## What it shows

```
  pipeline  state      waited for
  reports   completed  ingest
  audit     completed  -
  ingest    completed  -
```

- `reports` reads tables of `ingest`, so the engine runs it after `ingest`.
  It was added to the engine first; the order of `Add` does not matter.
- `audit` reads the files itself and waits for nothing: it runs at the same
  time as `ingest`.
- All three pipelines store their tables in one lake, `_lake/<table>`, so
  a table name is unique across pipelines.

## Reading another pipeline's table by name

In `reports.sql`, `FROM orders` names a table of another pipeline. Before
loading the SQL, `main.go` names that table in the `reports` pipeline:

```go
reports := stream.NewPipeline("reports", stream.Storage(lake))
reports.View("orders", reports.ReadTable(stream.TableLocation(lake, "orders")))
```

`ReadTable` with a location reads the table's changes, so each run reads
only what is new. Read it in a materialized view, as `reports.sql` does:
the changes may include updates and deletes, which a materialized view
applies.

The `stream` command does this wiring by itself: it treats every folder
with `.sql` files as a pipeline, named after the folder, and lets any
pipeline read any other's tables by name. The project folder runs with it
as it is:

```sh
go run ./cmd/stream run --once <project folder>
```

The command reads the other pipelines' tables in a slightly different way.
So if you run it on a folder that this program has already run, the
`reports` tables are recomputed once ("definition changed"). Only the rows
that differ are written, and the result is the same.

# sql-many-pipelines

Three SQL pipelines in one engine. Each pipeline is a folder of `.sql`
files. One pipeline reads the tables of another, and the engine works out
the order by itself.

```sh
go run ./examples/sql-many-pipelines              # from the repo root
go run .                                          # from this folder
go run ./examples/sql-many-pipelines -keep        # keep that folder and say where it is
go run ./examples/sql-many-pipelines -dir ./demo  # choose the folder (new or empty)
```

## Files

| Pipeline | File | Tables |
|---|---|---|
| `ingest` | [`pipelines/ingest/ingest.sql`](pipelines/ingest/ingest.sql) | `orders` (from JSON files, with a rule), `customers` (AUTO CDC from CSV files) |
| `reports` | [`pipelines/reports/reports.sql`](pipelines/reports/reports.sql) | `spend_per_customer`, `revenue_per_region`: they read `orders` and `customers` of `ingest` |
| `audit` | [`pipelines/audit/audit.sql`](pipelines/audit/audit.sql) | `large_orders`, `large_orders_per_customer`: from the order files, on its own |

The input is in [`landing/`](landing/). [`main.go`](main.go) copies
everything into a new project folder, loads the pipelines with
`sqlproject.LoadDir`, runs the engine once, and prints what it did and
every table.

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

In `reports.sql`, `FROM orders` names a table of another pipeline. One call
loads all three pipelines and wires that up:

```go
pipelines, err := sqlproject.LoadDir(filepath.Join(dir, "pipelines"), stream.Storage(lake))
```

[`sqlproject.LoadDir`](../../sqlproject) treats every folder of `.sql`
files as one pipeline, named after the folder, and gives each pipeline a
view over the other pipelines' tables. A view reads the table's changes, so
each run reads only what is new. Read it in a materialized view, as
`reports.sql` does: the changes may include updates and deletes, which a
materialized view applies.

The `stream` command loads a project the same way, so the project folder
also runs with it as it is, and a folder this program has already run
continues from its checkpoints without recomputing anything:

```sh
go run ./cmd/stream run --once <project folder>
```

For one pipeline, `stream.NewPipeline` with `LoadSQLDir` is enough; for a
project with triggers and an HTTP API, use `stream serve` or
`server.FromConfig`.

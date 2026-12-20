# Examples

Each folder here is one complete, runnable example of one way to use
stream. It has its own `main.go`, its own input data and SQL files, a test,
and a README. No example uses code from another one, so you can read any
folder on its own, or copy it out as the start of your own program.

Run an example from the repo root, or with `go run .` from inside its
folder:

```sh
go run ./examples/go-one-table
```

Each program writes its input and its tables to a new temporary folder,
prints where it is, and removes that folder when it ends. Pass `-keep` to
keep it and look inside, or `-dir ./demo` to choose the folder yourself (it
must be new or empty); a folder you choose is yours and is never removed.
Most examples infer columns from the data. The typed example uses Go structs,
and contracts can declare column types in SQL.

## SQL front end

| Example | What it shows | Run it |
|---|---|---|
| [`guarantees`](guarantees/) | A contract, a quality gate, a budget pause, a freshness alert and file lineage in one SQL project | `go run ./examples/guarantees` |
| [`sql-one-file`](sql-one-file/) | One `.sql` file: one streaming table over JSON files, run once | `go run ./examples/sql-one-file` |
| [`sql-many-files`](sql-many-files/) | `bronze.sql`, `silver.sql` and `gold.sql` chained into one pipeline | `go run ./examples/sql-many-files` |
| [`sql-many-pipelines`](sql-many-pipelines/) | Three pipeline folders in one engine: one reads another's tables, one runs at the same time | `go run ./examples/sql-many-pipelines` |
| [`sql-medallion`](sql-medallion/) | The full medallion: JSON and CSV bronze, silver rules, AUTO CDC, gold aggregate and join | `go run ./examples/sql-medallion` |
| [`sql-nested-json`](sql-nested-json/) | `from_json` into structs and lists, field access, and `explode` into rows; an update replaces an order's item rows | `go run ./examples/sql-nested-json` |

## Go front end

| Example | What it shows | Run it |
|---|---|---|
| [`go-one-table`](go-one-table/) | One streaming table over JSON files, run once | `go run ./examples/go-one-table` |
| [`go-many-tables`](go-many-tables/) | Bronze, silver and gold chained, with the expression API (`Col`, `When`) | `go run ./examples/go-many-tables` |
| [`go-medallion`](go-medallion/) | The `sql-medallion` pipeline in the DataFrame API; the same tables | `go run ./examples/go-medallion` |
| [`go-with-sql`](go-with-sql/) | `pipeline.SQL(...)` and SQL fragments in `Where`, `SelectExpr` and `WithColumn` | `go run ./examples/go-with-sql` |
| [`go-many-pipelines`](go-many-pipelines/) | Three pipelines in one engine: one waits for another, one runs at the same time | `go run ./examples/go-many-pipelines` |
| [`go-typed`](go-typed/) | The optional struct API (package `typed`) | `go run ./examples/go-typed` |
| [`go-udf`](go-udf/) | Go functions called from Go and, once registered, from SQL text | `go run ./examples/go-udf` |

## Change data capture

| Example | What it shows | Run it |
|---|---|---|
| [`cdc-scd1`](cdc-scd1/) | AUTO CDC, SCD type 1: the latest row per key, deletes, an out-of-order change ignored | `go run ./examples/cdc-scd1` |
| [`cdc-scd2`](cdc-scd2/) | AUTO CDC, SCD type 2: every version with `__START_AT` and `__END_AT`, a late change put in its place | `go run ./examples/cdc-scd2` |
| [`cdc-merge-rules`](cdc-merge-rules/) | AUTO CDC with a merge rule per column (`ON UPDATE SET`): keep, highest, count, ignore NULLs; a late event gives the same table as a full refresh | `go run ./examples/cdc-merge-rules` |

## Tables

| Example | What it shows | Run it |
|---|---|---|
| [`table-expectations`](table-expectations/) | Rules that warn, drop or fail, and their counts | `go run ./examples/table-expectations` |
| [`table-quality-gates`](table-quality-gates/) | A gate stops an epoch before commit and a row rule sends held rows to quarantine | `go run ./examples/table-quality-gates` |
| [`table-materialized-views`](table-materialized-views/) | Aggregates and joins (inner, left, anti), kept up to date as files arrive | `go run ./examples/table-materialized-views` |
| [`table-schema-evolution`](table-schema-evolution/) | A new column arrives: `SELECT *` gains it, named columns do not, old rows read NULL | `go run ./examples/table-schema-evolution` |
| [`table-append-flow`](table-append-flow/) | Two sources appended into one streaming table | `go run ./examples/table-append-flow` |
| [`table-read-back`](table-read-back/) | Reading a stored table: its schema, rows and version history | `go run ./examples/table-read-back` |
| [`table-delta-copy`](table-delta-copy/) | A Delta copy beside each table (`'delta.copy' = 'true'`) that Spark, DuckDB and delta-rs read; updates, deletes and exact decimals reach it | `go run ./examples/table-delta-copy` |
| [`table-lineage`](table-lineage/) | Where each column comes from and which file reads were recorded for each version | `go run ./examples/table-lineage` |

## Running pipelines

| Example | What it shows | Run it |
|---|---|---|
| [`run-incremental`](run-incremental/) | Run, add files, run again: only what changed is read and written | `go run ./examples/run-incremental` |
| [`run-definition-change`](run-definition-change/) | Edit a query: recompute by difference, or `new_data_only` | `go run ./examples/run-definition-change` |
| [`run-full-refresh`](run-full-refresh/) | A breaking edit stops the run; a full refresh rebuilds the tables | `go run ./examples/run-full-refresh` |
| [`run-checkpoints`](run-checkpoints/) | Stop mid-way, start again: every row exactly once | `go run ./examples/run-checkpoints` |
| [`run-continuous`](run-continuous/) | A continuous run that picks up files as they arrive, for a bounded time | `go run ./examples/run-continuous` |
| [`run-on-arrival`](run-on-arrival/) | A pipeline that runs an epoch soon after a file lands, not at the next poll | `go run ./examples/run-on-arrival` |
| [`run-budgets`](run-budgets/) | A cost budget pausing a pipeline at an epoch boundary, surviving a restart, and resuming unchanged | `go run ./examples/run-budgets` |
| [`run-freshness`](run-freshness/) | A declared freshness bound: the table falls behind, the service says so, then it recovers | `go run ./examples/run-freshness` |
| [`run-serve`](run-serve/) | A `stream.yaml` project served with the dashboard on 127.0.0.1:8081 | `go run ./examples/run-serve -wait` |

## Storage

| Example | What it shows | Run it |
|---|---|---|
| [`storage-s3`](storage-s3/) | The input, tables and checkpoints on S3, MinIO or LocalStack | `go run ./examples/storage-s3 -bucket demo -endpoint http://localhost:9000 -path-style` |

## Kafka

| Example | What it shows | Run it |
|---|---|---|
| [`kafka-raw-first`](kafka-raw-first/) | A raw table of a Kafka topic first, then a parsed table and an aggregate; an edit computes again from the raw table, not Kafka | Start Redpanda (see its README), then `go run ./examples/kafka-raw-first` |

## Tests

`go test ./examples/...` runs every example at a small size and checks its
output; `storage-s3` runs against a fake S3 server in the test process.
`kafka-raw-first` needs Redpanda: without it, its test only builds the
pipeline, and `scripts/test-services.sh` runs it against Redpanda.
[`examples_test.go`](examples_test.go) checks that each folder stands
alone: it has a `main.go`, a `main_test.go` and a README, and it imports
only the standard library and the public packages of stream.

The end-to-end tests in [`e2e/`](../e2e/) run larger scenarios (in
`internal/scenario/`) and compare every table with rows worked out by
hand.

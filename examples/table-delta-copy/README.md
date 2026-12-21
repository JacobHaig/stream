# table-delta-copy

A SQL pipeline whose tables other tools can read. Each table sets
`'delta.copy' = 'true'`, so stream writes a Delta Lake table beside it in
every commit. DuckDB and delta-rs read that copy like any Delta table
(tested); Spark and Polars read Delta tables too, but are not tested yet. The program runs three days of order events
and, after each day, reads every copy back and checks it against its
table.

```sh
go run ./examples/table-delta-copy              # from the repo root
go run ./examples/table-delta-copy -keep        # keep the folder and say where it is
go run ./examples/table-delta-copy -dir ./demo  # choose the folder (new or empty)
```

## The tables

| Table | File | What it holds | In the copy |
|---|---|---|---|
| `order_events` | [`orders.sql`](orders.sql) | every order event, with a `DECIMAL`, a `TIMESTAMP`, a `DATE`, a `BOOLEAN`, a `DOUBLE` and a `BINARY` column | rows are only added |
| `orders` | [`orders.sql`](orders.sql) | the latest version of each order (AUTO CDC, SCD type 1); a cancelled order is deleted | an update or a delete removes a file and adds another; a Delta checkpoint every 2 versions (`'delta.copy.checkpointInterval' = '2'`) |
| `order_history` | [`orders.sql`](orders.sql) | every version of each order (AUTO CDC, SCD type 2) | a new version changes `__END_AT` of the one before |
| `revenue_per_day` | [`reports.sql`](reports.sql) | the exact `DECIMAL` revenue of each day | Delta `decimal(20,2)`, not a double |
| `statuses` | [`reports.sql`](reports.sql) | the status of each order, without its key, so a row can be there twice | a row that is there twice is two rows |
| `status_counts` | [`reports.sql`](reports.sql) | the same, with `'delta.copy.weights' = 'column'` | each row once, with its count in `_weight` |

The copy of `orders` is at `_lake/orders_delta`, beside the table at
`_lake/orders`. Give a location in place of `true` to put it elsewhere:
`'delta.copy' = 's3://lake/delta/orders'`.

## Read a copy with DuckDB

```sql
INSTALL delta; LOAD delta;
SELECT * FROM delta_scan('/path/to/shop/_lake/orders_delta');
```

With delta-rs: `deltalake.DeltaTable("/path/to/shop/_lake/orders_delta").to_pyarrow_table()`.

[`scripts/test-delta-readers.sh`](../../scripts/test-delta-readers.sh)
runs this pipeline with the `stream` command and checks every copy with
DuckDB and delta-rs after each day.

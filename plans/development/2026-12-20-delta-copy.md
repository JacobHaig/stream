# The Delta copy, 2026-12-20

Row E1 of the [MVP milestone](2026-12-20-mvp-milestone.md), and G1 and G2
of the roadmap (M10). Before this change only stream could read a stream
table: the Delta copy was a prototype in `internal/proto/deltamirror` that
the engine never called. Now a table property turns on a Delta Lake copy
of the table, and the engine writes it in every commit. The decision is
[ADR-0042](../architecture/2026/2026-12.md#adr-0042--write-a-delta-copy-of-a-table-with-each-commit-turned-on-by-a-table-property-with-our-own-parquet-writer).

## What the user writes

```sql
CREATE OR REFRESH STREAMING TABLE orders
TBLPROPERTIES ('delta.copy' = 'true');
```

| Property | Values | Default |
|---|---|---|
| `delta.copy` | `'true'`: a copy at the table's location with `_delta` added. A URL (`s3://…`, `file://…`) or an absolute path: a copy there. `'false'`: no copy | no copy |
| `delta.copy.weights` | `'rows'`: a row of weight n is n rows, so the copy looks like any table. `'column'`: each row once, its weight in `_weight` | `'rows'` |

Then any Delta reader reads the table:

```sql
-- DuckDB
INSTALL delta; LOAD delta;
SELECT * FROM delta_scan('/data/lake/orders_delta');
```

`stream validate` refuses a relative path, the table's own location, a
column name Delta does not allow (`sum(amount)`: name it with `AS`), two
names that differ only in case, a user column `_weight` in column mode,
and a column of a type with no Delta type.

## How it works

1. **A sink of the table.** `plan.TableSinks` adds the copy as the last
   sink of a table with the property. The engine commits sinks after the
   table and before the epoch's commit record, so the copy is part of the
   epoch. `engine` needed no change to commit it; it now also resets the
   copy on a full refresh.
2. **Read the table, not the batch.** The copy reads the table at the
   epoch it copies (`table.AtEpoch`), so it holds the table's rows.
3. **Buckets.** Rows are spread over buckets by an FNV hash of the row.
   Each bucket is one Parquet file named
   `part-<bucket>-<epoch>-<content hash>.parquet`. A commit rewrites only
   the buckets whose rows changed: a `remove` of the old file and an
   `add` of the new one. The bucket count doubles when a bucket holds more
   than 2^19 rows on average, and never shrinks.
4. **The Delta commit.** `_delta_log/<version>.json`, claimed with
   `PutIfAbsent`. It has a `txn` action (`appId` `stream:<pipeline>/<table>`,
   `version` the epoch), and `commitInfo` keeps the copy's state: epoch,
   table version, weights mode, schema hash, buckets and files. The copy
   needs no file of its own.
5. **Durability.** Data files go in the epoch's deferred sync group, the
   log entry in the ordered one (ADR-0011).
6. **Replays and crashes.** A replay of an epoch the copy holds writes
   nothing. A replay that finds its log entry already claimed accepts it
   when it names the same files. A crash leaves at most data files that no
   commit names, and the next attempt writes the same names with the same
   bytes.
7. **Full refresh.** A commit removes every file; the next epoch fills
   the copy again. The epoch numbers only grow, so the `txn` versions do
   too.
8. **Types.** BOOLEAN → boolean, BIGINT → long, DOUBLE → double, STRING →
   string, BINARY → binary, TIMESTAMP → timestamp (INT64 micros, UTC),
   DATE → date, DECIMAL(p, s) → decimal(p,s) (INT32, INT64 or
   FIXED_LEN_BYTE_ARRAY by precision, as Spark writes it). A column that
   is only NULL is a string column. Any other kind, such as an ARRAY,
   STRUCT or MAP column (ADR-0044), is refused when the plan is compiled,
   never written as text.

## Code

| Package | What |
|---|---|
| `internal/parquet` | The Parquet writer, moved from `internal/proto/parquet`. Standard library only |
| `internal/deltacopy` | The sink: buckets, the Delta log, state, `Latest` for the dashboard |
| `plan` | `delta.copy` and `delta.copy.weights`, `TableSinks`, the checks at compile time |
| `observe`, `server` | `delta_copy` in `GET /api/tables/{p}/{t}` |
| `server/internal/ui` | The Delta copy card on the table page |
| `examples/table-delta-copy` | Six tables with copies: appends, SCD 1 updates and deletes, SCD 2, an exact decimal sum, duplicate rows in both weights modes |
| `scripts/test-delta-readers.sh`, `scripts/delta-readers.py` | The outside readers |

`internal/proto/deltamirror` and `internal/proto/cmd/mirrordemo` are gone.

## Tests

- `internal/deltacopy`: the first commit, a change that rewrites only the
  files it touches, no commit when nothing changed, a replay that finds
  its own commit, reset, growing buckets, both weights modes, a schema
  change, a staged epoch, a copy of another table refused, files that do
  not depend on row order, a kind with no Delta type refused.
- `source/delta`: stream's own Delta reader reads every copy and compares
  rows and types with the table, for every type with three decimals, in
  both weights modes. `TestTheDeltaCopySurvivesACrashAtEveryWrite`
  crashes at each of the 5 writes of a commit, as a kill, a power loss
  and a power loss with a torn write (15 cases), checks the copy after the
  crash holds the old or the new rows, then replays and checks the new
  rows, one log entry per epoch and no file left over.
- `engine`: the ACID crash matrix has a `medallion_delta_copy` case where
  all four tables have copies. After each crash image, before and after
  recovery, every copy holds the rows of its table at the epoch before or
  after. 188 images pass; 66 of them had the epoch planned and not
  committed, 27 of those with some of its tables committed.
  `TestTheDeltaCopyFollowsEachUpdateAndAFullRefresh` covers updates and a
  full refresh.
- `plan`: the property values, the sink order, and a column name the copy
  refuses.
- `server`: `TestTheTablePageShowsTheDeltaCopy` runs a project on a real
  server and reads `delta_copy` from the API.
- Dashboard: `server/internal/ui/tests/delta-copy.html`.

## Outside readers

`bash scripts/test-delta-readers.sh` builds `stream`, runs the example
project for three days and a full refresh with the `stream` command, and
after each round reads every copy with DuckDB and with delta-rs and
compares the rows and types with `stream show --json`. Then it makes the
crash images of the `source/delta` test and checks each one the same way.
It runs in a throwaway venv under `/tmp` (with `uv`), or with `--podman`
in a `python:3.12-slim` container; it removes the container, and stops
the podman machine only if it started it.

Result on 2026-12-20, both ways, exit 0, 162 checks:

| Reader | Version | Checks |
|---|---|---|
| delta-rs, DataFusion engine | `deltalake` 1.7.0 | 6 tables × 4 rounds + 30 crash images |
| delta-rs, PyArrow engine | `deltalake` 1.7.0, `pyarrow` 26.0.1 | the same |
| DuckDB `delta_scan` | `duckdb` 2.0.1 | the same |

Every reader got an exact `Decimal` for each DECIMAL column, not a float.

## Not in this change

- Delta checkpoints: the log grows by one JSON file per commit that
  changes the table, and opening the copy lists the whole log.
- A vacuum: removed data files stay. Table maintenance should delete them.
- Each copy commit reads the whole table at that epoch into memory.
- No column statistics in the Parquet files or the `add` actions, only
  `numRecords`.
- No column mapping: a name Delta does not allow is refused.
- Nested types (ARRAY, STRUCT, MAP, ADR-0044): refused when the plan is
  compiled, with an error that names `to_json(column)` as the way to copy
  the value as JSON text. Delta has array, struct and map; the Parquet
  writer needs repetition levels and nested groups for them.
- Removing the property leaves the copy, stale. The dashboard stops
  showing it.
- Spark and Databricks have not been run against a copy. S3 has not been
  tested.

# stream

A Go framework for declarative streaming data pipelines: streaming tables,
materialized views, AUTO CDC (SCD type 1 and 2), expectations, joins and
aggregates, and an engine that runs many pipelines at the same time. It is in
the style of Databricks Lakeflow / Spark Declarative Pipelines, written in Go
with a standard-library core. Kafka and Parquet libraries are confined to
the source connectors.

Every dataset is a stream of changes (a Z-set: rows with +1/-1 weights), so
streaming tables, materialized views and CDC tables all run on one incremental
engine. Output is exactly-once: the engine works in micro-batch epochs with an
offset log and a commit log.

**Before 1.0**, public APIs, SQL, configuration and stored formats can
change. An upgrade can require a full refresh. Keep source history
available for a rebuild. See [ADR-0023](plans/architecture/2026/2026-12.md#adr-0023--make-no-compatibility-promise-before-10-break-apis-formats-and-checkpoints-when-the-cleaner-design-needs-it).

**Upgrading pipelines with SUM or AVG.** These aggregates now keep an
exact running total and round only the result. Old rounded state cannot
be converted. Preserve the full input history before rebuilding affected
pipelines with `--full-refresh`. An integer SUM outside BIGINT range
fails the epoch.

**Exact numbers.** Use `DECIMAL(p, s)` for money and other values that
must add up exactly: `CAST(amount AS DECIMAL(12, 2))`, or the Go
`Col("amount").CastDecimal(12, 2)`. A literal with a point, such as
`1.10`, is a decimal too. Decimals keep up to 38 digits and follow the
Spark type rules: `SUM` of a `DECIMAL(p, s)` is `DECIMAL(p + 10, s)`, and
`AVG` is `DECIMAL(p + 4, s + 4)`. The API and the dashboard show a
decimal as a string of its exact digits. A number that leaves the range
of its type fails the run with "number out of range"; it never wraps
around and never becomes NULL. This includes BIGINT `+`, `-`, `*`,
unary minus and `abs`. Write `DOUBLE` for an 8-byte float: bare `FLOAT`
and `REAL` are refused, because Spark reads them as 4-byte floats.
A file source reads a `DECIMAL` column from the digits in the file when
the table declares it and selects it unchanged, or when `schemaHints`
names it (see below), so 38 digits survive the read.
`var_pop`, `var_samp` (`variance`), `stddev_pop` and `stddev_samp`
(`stddev`, `std`) return a `DOUBLE`, as in Spark. They keep exact sums of
the values and of their squares, so an update or a delete gives what a
full recompute gives.

**Nested JSON.** `from_json(body, 'customer STRING, items
ARRAY<STRUCT<sku: STRING, qty: INT>>')` reads JSON text into a struct, an
array or a `MAP<STRING, T>` (ADR-0044). Text that is not JSON gives NULL.
Read a field with `doc.customer`, an array item with `doc.items[0]` (from
0; NULL when out of range) and a map entry with `m['key']`. `explode(xs)`,
`explode_outer`, `posexplode` and `posexplode_outer` make one row for each
item, as a whole item of the select list:
`SELECT id, explode(doc.items) AS item FROM parsed`. When an input row
changes, the rows it made are replaced. `to_json(x)` writes a nested
value as JSON text. Tables store nested values, `stream show` and the API
show them as JSON, and a schema names the full type, such as
`struct<sku:string,qty:int>`. A table with a nested column cannot yet be
copied to Delta, and a `CREATE TABLE` column list cannot yet declare a
nested type. See [`examples/sql-nested-json`](examples/sql-nested-json/).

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

## Choose a source

In the editor, select **Add source**. Pick a **Catalog table** to follow
changes from another pipeline. For a table in the current pipeline, connect
its output directly to the next step. Use a materialized view when inputs
can withdraw rows.

For a small lookup, select **Manual table** and paste spreadsheet cells
including a header. The CSV lives in the SQL file and is visible to project
readers. Keep it under 64 KiB and leave secrets out. Empty cells are NULL.
Duplicate rows are rejected. Identifiers with leading zeros stay text.

```sql
CREATE OR REFRESH MATERIALIZED VIEW regional_orders AS
SELECT * FROM `/lake/orders` AS left_rows
INNER JOIN read_manual('buyer_id,region
1,West
2,East
3,North') AS right_rows
ON left_rows.customer_id = right_rows.buyer_id;
```

Replace `/lake/orders` with the catalog location. Preview the join and save
the pipeline. Restart the service to discover a new pipeline. Deploy can
update a supported pipeline already loaded by the service.

| Source | SQL input | Configuration |
| --- | --- | --- |
| Local or S3 landing files | `read_files('landing/orders', format => 'json')` | Use a server path or an `s3://` URL. CSV is also supported. |
| Azure Data Lake Gen2 | `read_files('abfss://landing@mylake.dfs.core.windows.net/orders/', format => 'csv')` | [Read-only SAS or account key](storage/adls/README.md) on the server. |
| Kafka | `read_kafka('sales', 'orders')` | [Named profile](source/kafka/README.md) with TLS by default. Reads committed records with UTF-8 keys and values, including on compacted topics. See [Read a Kafka topic](#read-a-kafka-topic). |
| Delta Lake | `read_delta('lake/orders')` | Select the folder containing `_delta_log`. A Stream catalog table uses its own storage format. |

Delta reads start with a snapshot and track added and removed files.
Use a materialized view for this input. The reader starts from the newest
classic Delta checkpoint (one file or multi-part) and replays the JSON
commits after it, so a table whose old log entries have expired reads
fine; a pipeline must still run more often than the table's log
retention (30 days by default), or it needs a full refresh. Keep any files
needed by pending updates. The reader refuses V2 checkpoints, nested types,
deletion vectors and column mapping. A Delta `decimal(p,s)` column reads as an exact
`DECIMAL(p, s)`. A large overwrite with retractions
must fit in memory. See [the reader limitations](source/delta/delta.go).

Grant server credentials access only to data that pipeline authors may read.

### Read a Kafka topic

Read a topic into a raw table first, and point every other table at the
raw table. Kafka removes old records when retention passes. A table that
reads the topic directly cannot be computed again after that.

```sql
CREATE OR REFRESH STREAMING TABLE orders_raw AS
SELECT * FROM STREAM read_kafka('sales', 'orders',
  maxRecordsPerEpoch => 100000, maxBytesPerEpoch => '32MiB');

CREATE OR REFRESH STREAMING TABLE orders AS
SELECT CAST(get_json_object(value, '$.order_id') AS BIGINT) AS order_id,
       get_json_object(value, '$.customer') AS customer,
       timestamp AS ordered_at
FROM STREAM(orders_raw);
```

- Each record is one row: `topic`, `partition`, `offset`, `key`, `value`
  and the record `timestamp`. `includeHeaders => true` adds a `headers`
  column of JSON text.
- An epoch reads up to `maxRecordsPerEpoch` records (default 100,000) and
  about `maxBytesPerEpoch` bytes (default 32 MiB). A recompute reads the
  topic in pieces of that size and commits them as one epoch.
- Reads use `read_committed`. Open transactions hold back the partition.
  Aborted records and control markers never appear in the table.
- Compaction can leave gaps in offsets. Tombstones have a NULL value.
  [Use AUTO CDC to apply deletes](examples/kafka-raw-first/compacted.sql).
- Keep records long enough for crash recovery. A replay fails if retention
  or compaction removes a record it needs. Older Kafka checkpoints require
  a full refresh.

The settings, limits and measured throughput are in the
[Kafka source README](source/kafka/README.md).
[`examples/kafka-raw-first`](examples/kafka-raw-first/) runs this pattern
against Redpanda.

### Transform rows with SQL expressions

Connect **SQL expressions** to a source and enter a comma-separated list.
For example, keep a customer identifier and calculate two new columns.

```sql
customer_id, amount * 2 AS doubled, amount >= 100 AS large
```

Name each computed value with `AS`. Preview the step to check the types
and results. This field accepts scalar expressions over incoming columns.
Use a separate Filter, Join or Group and total step to change the input.
**Remove duplicates** keeps one copy of each distinct output row. To
deduplicate by a subset of columns, select just those columns first.

## Reading damaged or large files

By default, a failed file or piece gets two retries. If it still fails,
the epoch commits nothing. To keep the good records in a damaged JSON
Lines file, set `ingestMode` to `permissive` and `skipMode` to `record`.

```sql
CREATE STREAMING TABLE events AS
SELECT * FROM STREAM read_files('landing/', format => 'json',
  ingestMode => 'permissive', skipMode => 'record', chunkRetries => 1,
  schemaPolicy => 'growOnce', memoryBound => '64MiB');
```

The same read in Go uses these options.

```go
events := pipeline.ReadFiles("events_files", "landing/", stream.JSON,
    stream.IngestMode(stream.Permissive), stream.SkipBad(stream.SkipRecord),
    stream.ChunkRetries(1), stream.WithSchemaPolicy(stream.GrowSchemaOnce),
    stream.MemoryBound(64 << 20))
```

If you use the lower-level `source/files` package directly, pass both
settings to `files.Evolve(row.AddNewColumns, files.GrowSchemaOnce)`.
The default policy is `files.EvolveSchema`. To skip individual bad records,
use `files.IngestMode(files.Permissive)` with `files.SkipBad(files.SkipRecord)`.
Strict mode remains the default.

Use `files.ReportSkippedTo` to receive details of each skipped record,
segment or file. Schema sampling sends no reports. A reporting error
fails the read. Retries and replay can report the same input again, so
deduplicate by source, file, skip unit, line and offset when storing reports.

For both `stream run` and `stream serve`, put shared ingestion settings under
`defaults` in `stream.yaml`. Each pipeline can override individual keys
in its own `ingestion` block. An explicit `read_files` option wins.

```yaml
memory_limit: 256MiB
defaults:
  ingestion:
    mode: permissive
    skip_mode: record
    chunk_retries: 1
    schema_policy: growOnce
    memory_bound: 64MiB
```

- Top-level `memory_limit` sets a shared target for operator state and
  active epochs across all pipelines. It defaults to zero (off).
  Use `stream run DIR --memory-limit 1GiB` to override the file or
  `stream serve DIR --memory-limit 0` to disable it. Process memory can
  [exceed the target](docs/ARCHITECTURE.md#one-memory-limit-for-the-engine).
- `memory_bound` limits raw input bytes per read. A source with a smaller
  share of the engine target uses that share instead. Omit it for automatic
  sizing. A larger file runs in pieces and commits in one epoch.
- In `permissive` mode, `record` (the default) skips one malformed record,
  `segment` skips the piece containing it, and `file` skips that piece
  and the rest of the file. Earlier pieces still commit. A file read
  whole is one piece. Set `chunkRetries` to zero to disable retries.
  For `segment` and `file`, keep the same memory settings, pipeline count and
  concurrency when replaying damaged input. Changing the bound can move piece boundaries and change
  which good rows the source keeps.
- `schemaPolicy` controls when the schema may change. `evolve` (the
  default) allows changes permitted by `schemaEvolutionMode`, `growOnce`
  allows them only during the initial load, and `locked` keeps the
  schema inferred from the sample. A forbidden change fails the epoch
  even in permissive mode.
- `schemaHints => 'amount DECIMAL(12, 2), id BIGINT'` gives some columns
  a type instead of the inferred one, as in Spark. A `DECIMAL` column is
  read from the digits in the file (a JSON number, a JSON string or a CSV
  cell), so 38 digits stay exact; through a `DOUBLE` only about 15 do.
  A table that declares a `DECIMAL` column and selects it unchanged from
  `read_files` (`SELECT *` or `SELECT amount`) gets this hint without
  asking. A value with more digits than the type allows is a bad record.

The dashboard flags skipped input and read retries on the update page.
In `/metrics`, filter `stream_source_retries_total` and
`stream_source_skipped_total` by pipeline and source. Retries include
failed attempts. Skips count committed epochs only, grouped by unit.

## Data quality gates

A rule on a table is a declared boundary: the table may not publish an
epoch until its rules clear. A refusal leaves table versions and the
committed checkpoint unchanged. The engine has already recorded the
planned input and may have written lineage. A retry expects the original
files. If you correct one in place, the engine rejects the changed file.
Preserve the input history before a full refresh, which rebuilds from
the files that remain. See the [recovery example](examples/guarantees/README.md#recover).

There are two kinds of rule.

**A row-level rule** (`stream.Expect`, SQL `CONSTRAINT name EXPECT (...)`)
is a condition on one row:

| Policy | A row that fails the rule | SQL |
|---|---|---|
| `stream.Warn` | is kept, and counted | `CONSTRAINT c EXPECT (...)` |
| `stream.Drop` | is left out, and counted | `... ON VIOLATION DROP ROW` |
| `stream.Quarantine` | is left out and written to the table's quarantine table | `... ON VIOLATION QUARANTINE` |
| `stream.Fail` | stops the update before the epoch commits | `... ON VIOLATION FAIL UPDATE` |

**A table-level gate** (`stream.Gate`, SQL `CONSTRAINT name GATE (...)`) is
a check of the table the epoch leaves behind, not of one row:

| Rule | Fails for | Measured |
|---|---|---|
| `unique(col, ...)` | each key that is in the table more than once (null keys are ignored, as in SQL) | per epoch, from a running count |
| `row_count() >= n` | the table, when the count is out of bounds; also `<=`, `<`, `>`, `=`, `BETWEEN a AND b` | per epoch |
| `range(col, lo, hi)` | each row whose value is below `lo` or above `hi`; a `NULL` bound leaves that side open, a `NULL` value passes | per epoch |
| `outliers_iqr(col [, factor])` | each row more than `factor` (default 1.5) times the interquartile range outside the quartiles (Tukey's rule) | per epoch, from a running count of each value |
| `schema_matches(contract)` or `schema_matches('id BIGINT, ...')` | the table, when a listed column is missing or has a type that does not fit | per epoch, on the staged schema |
| `reconcile(sum(col), other_table, sum(col) [, tolerance => 0.01])` | the table, when its total and the other table's differ by more than the tolerance (a share of the larger); `count`, `avg`, `min` and `max` work too | after each commit, on both stored tables |

**Levels.** A gate grades its result. Each level has a threshold and an
action, and the highest level the result reaches decides what happens. A
whole-number threshold is a count of failing rows or keys; a threshold
between 0 and 1 is a share of them. A rule that passes or fails as a whole
(`row_count`, `schema_matches`, `reconcile`) has only `AT 1`.

| Action | What happens when the level is reached | SQL | Go |
|---|---|---|---|
| log (the default) | the level is recorded on the epoch, nothing else | `THEN LOG` | `stream.LogOnly` |
| fail update | the epoch does not commit; the update fails | `THEN FAIL UPDATE` | `stream.FailUpdate` |
| quarantine | the epoch's failing rows go to the quarantine table instead, with the gate's name in `_rules` (`range` and `outliers_iqr` on a streaming table without AUTO CDC) | `THEN QUARANTINE` | `stream.QuarantineRows` |
| pause pipeline | the epoch commits, then the pipeline is paused until someone resumes it | `THEN PAUSE PIPELINE` | `stream.PausePipeline` |

```sql
CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION QUARANTINE,
  CONSTRAINT one_per_order GATE (unique(order_id)) ON VIOLATION FAIL UPDATE,
  CONSTRAINT sane_amounts GATE (range(amount, 0, 10000))
    WARN AT 1 ERROR AT 0.01 THEN QUARANTINE CRITICAL AT 0.2 THEN FAIL UPDATE,
  CONSTRAINT matches_bronze GATE (reconcile(sum(amount), bronze_orders, sum(amount), tolerance => 0.001))
    ERROR AT 1 THEN PAUSE PIPELINE NON BLOCKING RETRIES 3
) AS SELECT * FROM STREAM(bronze_orders);
```

```go
pipeline.StreamingTable("orders", orders,
    stream.Expect("has_customer", "customer_id IS NOT NULL", stream.Quarantine),
    stream.Gate("one_per_order", "unique(order_id)", stream.FailUpdate),
    stream.Gate("sane_amounts", "range(amount, 0, 10000)",
        stream.WarnAt(1), stream.ErrorAt(0.01).Then(stream.QuarantineRows),
        stream.CriticalAt(0.2).Then(stream.FailUpdate)))
```

A gate with no levels is `WARN AT 1 THEN LOG`. `ON VIOLATION FAIL UPDATE`
is short for `ERROR AT 1 THEN FAIL UPDATE`, and an action given alone in Go
(`stream.FailUpdate`) means the same. Levels go from warn to critical, each
threshold above the last. A gate is blocking by default: the epoch waits for
it. `NON BLOCKING` (`stream.NonBlocking()`) lets the epoch commit first, so
it cannot fail the update or quarantine rows. `reconcile` reads another
table, so it must be `NON BLOCKING`; `RETRIES n` (`stream.Retries(n)`) reads
that table again when it is not there yet or cannot be read.
`stream validate` refuses a level that the rule cannot have.

The **quarantine table** of a table is a sibling of it, at the table's
location with `_quarantine` after it
(`engine.QuarantineLocation(pipeline.TableLocation("orders"))`). Read it as
any other table. It is committed with the same epoch as the table, so a
reader never sees the rows that were let through without the rows that
were kept out, and it is exact after a crash and a replay. Each row keeps
`_rules`, the names of every rule it broke, then `_source`, `_source_file`
and `_source_offset`, the source, the file and the byte its record starts
at, then its own columns. The three are NULL for a row that is not one
record of one file: the result of a join, an aggregate or a `DISTINCT`, or
a row read from another table. A quarantine table from before these columns
is refused, and a full refresh of its pipeline rebuilds it.

A gate normally keeps a running figure that the epoch's
delta updates, checkpointed with the table's state, restored after a
restart, rolled back when an epoch fails, and rebuilt from nothing by a
full refresh or a recompute by difference. A rule is part of the table's
definition, so changing one changes the fingerprint: the table is
recomputed and the new rule applies to the rows already stored. A table with
`refresh_policy = new_data_only` is not recomputed, so for it the engine reads
the stored rows once to measure the gates again.

Every epoch records, per rule, the rows that passed, failed, were dropped
and were quarantined, and for a gate the measured value, the failing count,
the level it reached and the action taken. A refused epoch records them too,
so a stopped pipeline explains itself from the event log alone. `stream
validate` binds every rule before any data is read and prints them in the
Explain tree. The dashboard shows the gates of each update on the update
page, the worst level in the update lists, and every check run of a table
on its Checks tab.

**Check without running.** `stream check DIR` measures every gate again
over the tables as they are stored: nothing is read from the sources,
nothing is recomputed and no action is taken. It uses the SQL as it is now,
so a stricter rule can be tried on the stored rows before the next run. It
exits 1 when a gate reaches `--fail-on` (`warn`, `error` (the default) or
`critical`). A running service does the same with
`POST /api/pipelines/{pipeline}/checks/run`, or the **Run checks now**
button on a table's Checks tab. `stream run --fail-on LEVEL` makes a run
exit 1 when any gate of the run reached that level, even in an update that
committed, for a CI job.

**Where an update failed.** A failed update names the table and the
operator that failed: the gate, the expectation, or the operator of the plan
(an overflow in an aggregate, for example). `stream run` prints it with the
table's SQL as it ran (parameters bound, secrets masked, as `stream render`
prints it) and its plan. The update page of the dashboard shows the same
side by side: the SQL, the plan with the failed operator marked, and the
error.

See [examples/table-quality-gates](examples/table-quality-gates/) and
[examples/table-expectations](examples/table-expectations/).

## Merge rules per column in AUTO CDC

By default an update event replaces the whole row of its key. `ON UPDATE
SET` gives a column another rule: an expression over `target.c`, the row
before the event, and `source.c`, any column of the event.

```sql
CREATE OR REFRESH STREAMING TABLE players;

CREATE FLOW players_cdc AS AUTO CDC INTO players
FROM STREAM read_files('landing/', format => 'json')
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, score)
ON UPDATE SET
  joined = target.joined,                         -- keep the first value
  best = GREATEST(target.best, source.score),     -- a high-water mark
  email = COALESCE(source.email, target.email);   -- ignore NULL
```

A column with no rule takes `source.c`, as before. `IGNORE NULL UPDATES`
gives every column with no rule the rule `COALESCE(source.c, target.c)`.
In Go, use `stream.OnUpdate("best", "GREATEST(target.best, source.score)")`
and `stream.IgnoreNullUpdates()`. The typed API takes one function for
the whole row: `typed.OnUpdate(func(target, source Player) Player { ... })`.
A watermark on the sequence (`WATERMARK FOR seq AS seq - 1000` in SQL,
`typed.SequenceWatermark(1000)` in the typed API, in the units of
`SequenceBy`) drops late events and bounds what the table keeps
(ADR-0051, ADR-0056, ADR-0061).

What a rule means:

- the first event of a key, and the first event after a delete, is
  stored as it is; no rule runs on it;
- each later event that is not a delete sets each column to its rule's
  value; a delete ends the row;
- the events are taken in the order of `SEQUENCE BY`, not in the order
  they arrive. A late event is put at its place, and the rows after it
  are computed again. So a run, a replay after a crash and a full refresh
  give the same table;
- with `STORED AS SCD TYPE 2`, each version holds the row after its
  event.

`stream validate` refuses a rule for a column that is not stored or is a
key, a column with two rules, a column that does not say `target.` or
`source.`, a function such as `current_timestamp()`, and a rule whose type
is not the column's type (add a `CAST`). It shows the rules in the plan,
and `stream render` shows them in the SQL.

The cost: to put a late event at its place, a table with rules keeps the
events of each key (for SCD type 1, from its last delete on), not only
its row. `stream validate` reports this state as growing with every input
row. One case is cheaper: an SCD type 1 table with no `APPLY AS DELETE
WHEN` and no `IGNORE NULL UPDATES`, whose rules are all `target.c`,
`GREATEST(target.c, source.c)` or `LEAST(target.c, source.c)` for their
own column, keeps only the row of each key and its first and last events
(ADR-0048). Its row does not depend on the order of the events, so a late
event needs nothing more. In such a table two different events of a key
with the same sequence both count, ordered by their content. A change of the rules is a change of the table's definition, so the
table is computed again. `pipelines.state.ttl` is not supported with rules
yet. See [ADR-0037](plans/architecture/2026/2026-12.md#adr-0037--give-auto-cdc-per-column-merge-rules-with-on-update-set-applied-in-sequence-order)
and [examples/cdc-merge-rules](examples/cdc-merge-rules/).

## Port SQL from Spark or Databricks

These forms work as they do in Spark. Each one runs incrementally, and
gives what a full recompute of the same input gives.

A temporary view is a named query. It is not stored. Each table that
reads it gets the view's query in its place. The SDP form
`CREATE TEMPORARY LIVE VIEW` works too.

```sql
CREATE TEMPORARY VIEW paid AS
SELECT * FROM STREAM(orders) WHERE status = 'paid';
```

`IN` and `EXISTS` with a subquery are conditions of WHERE. Join them to
the other conditions with AND. A subquery can read the outer query's
columns in its own WHERE. `x NOT IN (SELECT v ...)` follows the SQL rule
for NULL: if a `v` is NULL, or `x` is NULL, the row is not kept, unless
the subquery has no rows.

```sql
CREATE MATERIALIZED VIEW known_customers AS
SELECT * FROM paid WHERE customer_id IN (SELECT id FROM customers);

CREATE MATERIALIZED VIEW no_refund AS
SELECT * FROM paid AS o
WHERE NOT EXISTS (SELECT 1 FROM refunds AS r WHERE r.order_id = o.order_id);
```

To keep one row per key, number the rows with `row_number()` and keep
row 1. Write the filter in the query around it, or in QUALIFY. When two
rows tie on the ORDER BY keys, the row with the smaller values, column
by column, comes first, so the result does not depend on the order rows
arrive in. A row that sorts first replaces the kept row, and when the
kept row is deleted, the next row takes its place.

```sql
CREATE MATERIALIZED VIEW latest_order AS
SELECT * FROM paid
QUALIFY row_number() OVER (PARTITION BY customer_id ORDER BY ordered_at DESC) = 1;
```

`GROUP BY window(ts, '1 hour')` groups rows by tumbling windows of time.
Select `window.start` and `window.end`; the output columns are named
`window_start` and `window_end`. A row whose time is NULL is in no window.
A watermark on `ts` bounds the state of the aggregate.

```sql
CREATE MATERIALIZED VIEW orders_per_hour AS
SELECT window.start, window.end, count(*) AS orders
FROM paid GROUP BY window(ordered_at, '1 hour');
```

Still refused, each with a hint: window functions other than
`row_number()`, a filter that keeps more than row 1, sliding windows, a
subquery in the select list or under OR, and a `NOT IN` subquery that
reads the outer query (write `NOT EXISTS`). See ADR-0043.

## Read and maintain tables

`stream.ReadSnapshot` still returns a snapshot whose `Rows` field maps
dynamic rows to weights.
For a limited preview or a specific pipeline epoch, use the table package.

```go
writer := table.WriterID{Pipeline: "shop", Table: "orders"}
snapshot, err := table.Read(ctx, location, table.AtEpoch(writer, epoch), table.Limit(20))
```

The snapshot includes all writers at the last version this writer
committed through `epoch`. `snapshot.Total` counts all copies at that
version. Omit `Limit` for all rows. `Limit(0)` returns no rows.
Tables with retractions may require a full read even for a small preview.

Use `table.ReadTyped[T]` for a typed table. Each distinct row carries its
weight. Iterate `table.Changes[T]` after a version for signed changes,
using `row.Row` for dynamic tables. On a change feed, `AtEpoch` selects
only the named writer's changes through that epoch. Both historical
reads and change feeds can fail after log cleanup or vacuum.

In place of `table.Compact`, run `table.Optimize` to pack small files and
then `table.Checkpoint` to record the live file set. Each operation can
commit a separate version. Check the error after each call.

### Read an older version

Every commit makes a new version of a table. A materialized view can read
an older version of a table of another pipeline with `AT (...)` after the
table name, in the Snowflake form ([ADR-0033](plans/architecture/2026/2026-12.md)):

```sql
CREATE MATERIALIZED VIEW orders_at_release AS
SELECT * FROM shop.orders AT (TAG => 'release-2026-12');

SELECT * FROM shop.orders AT (VERSION => 12);
SELECT * FROM shop.orders AT (TIMESTAMP => '2026-12-19T10:00:00Z');
```

`TIMESTAMP` reads the newest version committed at or before that moment.
`table_changes` returns the row changes of a range of versions, with three
more columns: `_commit_version`, `_commit_timestamp` and `_change_type`
(`insert` or `delete`; an update is a delete and an insert):

```sql
CREATE MATERIALIZED VIEW order_changes AS
SELECT * FROM table_changes('shop.orders', 2, 5);
```

A streaming table cannot use either: it reads its input once, and an older
version does not change. Read the older version in a materialized view.
A table of the same pipeline cannot be read at an older version either.

Clean-up (`table.CleanLog` and `table.Vacuum`) deletes old versions. A tag
pins a version by name, so clean-up keeps its log entry and data files.
A tag is one small file under `_tags/` beside the table. A full refresh
drops the table and its tags.

```sh
stream tag create shop.orders release-2026-12 --version 12 --note "kept for the audit"
stream tag list shop.orders
stream tag delete shop.orders release-2026-12
stream show orders --dir . --tag release-2026-12   # or --version 12, or --at 2026-12-19T10:00:00Z
```

`stream diff` compares two versions by key and counts the keys that match,
changed, are missing (in `--from` only), are extra (in `--to` only), or
belong to more than one row. It prints a sample of each group:

```sh
stream diff shop.orders --from 12 --to 15              # by the table's key
stream diff shop.orders --from 12 --key order_id --json
```

Without `--key`, the diff uses the table's contract primary key, then the
keys of `AUTO CDC`, then the whole row. `--exit-code` exits with 1 when
the versions differ. The dashboard's Versions tab shows the same tags and
a **Compare two versions** form, and the API has the same calls
([server/API.md](server/API.md#tags-and-diffs)). Through the API and the
dashboard, reading tags and diffs needs the viewer role, and creating or
deleting a tag the editor role.

### Keep less history, and maintain a table on a schedule

By default clean-up keeps every version of the last week. A table can keep
less, or more, with two properties ([ADR-0036](plans/architecture/2026/2026-12.md)):

```sql
CREATE STREAMING TABLE events
TBLPROPERTIES (
  'pipelines.retention.versions' = '10',        -- the latest 10 versions
  'pipelines.retention.duration' = '2 days',    -- and every version of the last 2 days
  'pipelines.maintenance.compact_light' = '1 hour',
  'pipelines.maintenance.compact_full' = 'window',
  'pipelines.maintenance.remove_orphans' = '1 day'
)
AS ...
```

A version is kept when either retention rule keeps it, and a tag still
keeps its version. When a retention property is set, the engine drops the
older history after the table's writes, at most once a minute in a long
run. The duration must be at least an hour.

Maintenance is off until a table asks for it, one tier at a time:
`compact_light` packs small files and writes a checkpoint when the table
crosses the thresholds; `compact_full` packs every run of small files;
`expire_snapshots` deletes the log entries of versions the retention no
longer keeps; `remove_orphans` deletes the data files no kept version
reads. Each takes `off`, an interval such as `'6 hours'` (the service runs
it at the first moment the pipeline is idle once that long has passed), or
`'window'` (once in each [maintenance window](#maintenance-windows) that
holds the pipeline). A misspelt tier is an error. The table page's
**Maintenance** tab shows the settings and the last run of each tier.

A tag created while clean-up runs either is kept, or fails with a message
to try again when the clean-up ends; it never names data that is gone.

### Protect a table from a full refresh

A full refresh drops a table and rebuilds it from its sources. When the
sources no longer hold the whole history, for example an `AUTO CDC` type 2
table over a change feed that keeps one week, the rebuild loses rows that
cannot come back. Protect such a table with the property Databricks
pipelines use:

```sql
CREATE STREAMING TABLE customer_history
TBLPROPERTIES ('pipelines.reset.allowed' = 'false')
AS ...
```

A full refresh that would drop the table is then refused before anything
is dropped, whether it was asked for the table's pipeline or comes from a
pipeline upstream. The error names the table. Remove the property to allow
the refresh. A breaking change to the table needs a full refresh, so it is
refused too. Databricks keeps such a table and refreshes the others; stream
refuses the whole refresh, because keeping one table's state while its
sources start again is not supported yet. A full refresh that had already
started before the property was added still finishes.

### Read a table with other tools: the Delta copy

A stream table keeps rows with weights in its own format, so only stream
reads it. Give a table a Delta copy, and other tools read it as a Delta
Lake table. DuckDB and delta-rs are tested; Spark and Databricks are not
yet:

```sql
CREATE OR REFRESH STREAMING TABLE orders
TBLPROPERTIES ('delta.copy' = 'true');
```

The copy is at the table's location with `_delta` added, such as
`lake/orders_delta`. Give a location in place of `true` to put it
elsewhere: `'delta.copy' = 's3://lake/delta/orders'`. stream writes the
copy in every commit of the table, as part of the same epoch, so after a
crash the copy holds the same rows as the table once the epoch is
replayed. A full refresh empties the copy and fills it again.

```sql
-- DuckDB
INSTALL delta; LOAD delta;
SELECT * FROM delta_scan('lake/orders_delta');
```

A row with weight 3 is three rows in the copy. With
`'delta.copy.weights' = 'column'` each row is there once, with its weight
in a `_weight` column. A `DECIMAL(p, s)` column is a Delta `decimal(p,s)`,
a `TIMESTAMP` a Delta `timestamp` in UTC, a `DATE` a `date` and a
`BINARY` a `binary`. An `ARRAY`, `STRUCT` or `MAP` column cannot be
copied yet: validate refuses it, and `to_json(column)` copies it as JSON
text. Delta does not allow some characters in a column
name, so a column named by its expression, such as `sum(amount)`, needs a
name with `AS`; `stream validate` says so. The table page of the dashboard
shows the copy and the table version it holds.

Every 10 versions the copy writes a Delta checkpoint, so a reader opens
it from there and not from the first entry of its log. That commit also
deletes the data files that commits removed more than a week ago and the
log entries more than 30 days old, so the copy's folder stays bounded.
Delta's own names set them: `'delta.copy.checkpointInterval' = '10'`,
`'delta.copy.deletedFileRetentionDuration' = 'interval 7 days'` and
`'delta.copy.logRetentionDuration' = 'interval 30 days'` are the defaults,
and a retention below one hour is refused (ADR-0050). Removing the
property leaves the copy as it was.
[examples/table-delta-copy](examples/table-delta-copy/README.md) has a
pipeline with six copies, and `scripts/test-delta-readers.sh` checks them
with DuckDB and delta-rs (ADR-0042).

### State that grows

A join keeps every row of both its inputs, `SELECT DISTINCT` every distinct
row, and `min`, `max` and `count(DISTINCT ...)` every value of their group,
so that a deleted row can be taken out again. This state is held in memory
and grows while the inputs grow. In Go, `engine.StateOnDisk` keeps the
state of joins on disk. `stream validate` lists each operator that
keeps state and warns about state that grows with every input row.

### Bound state with a watermark

A streaming table of events can declare a watermark on its time column
(ADR-0029, proposed):

```sql
CREATE STREAMING TABLE clicks (
  WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) AS SELECT * FROM STREAM read_files('landing/clicks', format => 'json');
```

The watermark is the newest `event_time` the table has accepted, less the
delay. A row older than the watermark, or with no time, is late: the table
drops it and counts it. The watermark moves at the end of each epoch, is
saved with the checkpoint and goes on after a restart. A full refresh
starts without one.

Since no row older than the watermark can arrive, the operators downstream
drop the state that only such rows could change, and emit nothing when they
do:

- an aggregate grouped by the time, or by `date_trunc`, `to_date` or
  `CAST(... AS DATE)` of it, closes the groups the watermark has passed.
  The table keeps their last row.
- a join on a time condition in its `ON` clause drops a row once no row
  of the other side can match it. Both sides need a watermark. This holds
  for inner, left, right, full, semi and anti joins, and for a join whose
  state is on disk (`engine.StateOnDisk`), which looks for such rows every
  16 epochs. An outer join emits a row with no match at once, null-padded,
  and takes it back if a match comes; once the watermark rules out every
  later match, the row is final. An anti join does the same with the rows
  it lets through. A row that an unmatched row on the other side still
  depends on stays a little longer, until that row goes too. A `WHERE`
  over an outer join does not bound it, as it filters the null-padded rows
  too.
- `SELECT DISTINCT` over rows with the time column drops the rows the
  watermark has passed.

```sql
CREATE MATERIALIZED VIEW clicks_per_hour AS
SELECT date_trunc('hour', event_time) AS hour, page, count(*) AS clicks
FROM clicks GROUP BY 1, 2;

CREATE MATERIALIZED VIEW paid_orders AS
SELECT o.id, p.amount
FROM orders o JOIN payments p
  ON o.id = p.order_id
 AND p.paid_at BETWEEN o.ordered_at AND o.ordered_at + INTERVAL '1' HOUR;
```

`stream validate` shows which state a watermark bounds, for example
`aggregate GROUP BY hour, page: keeps one running value per aggregate in
each group (bounded by the watermark on clicks.event_time)`, and no longer
warns about it. `/metrics` counts the dropped entries in
`stream_state_rows_expired_total` and the late rows in
`stream_late_rows_total`.

A watermark also reaches a pipeline that reads the table from another
pipeline: each version of the table records its watermark, and the reader
uses the watermark of the version it read. Late rows of the feed are
dropped and counted the same way. `stream validate` names where each
watermark comes from, for example `watermark ingest.clicks.ts (declared on
clicks.ts by pipeline ingest; read with each version of that table (source
clicks))`.

A SQL project knows the watermarks of its other pipelines' tables. A Go
pipeline that reads a table by its location must say it:

```go
clicks := p.ReadTableFeed("clicks", "s3://lake/ingest/clicks",
	stream.WriterWatermark("ingest", "clicks", "ts"))
```

`INTERVAL '10' MINUTE`, `INTERVAL '10 minutes'` and `INTERVAL 10 MINUTES` are
fixed lengths from microseconds to weeks. A TIMESTAMP or DATE plus or minus
one is a TIMESTAMP. Months and years are refused: their length depends on
the date.

A late row is dropped by default. To keep it, send it to the table's
quarantine table with the rule name `watermark`, as an expectation with `ON
VIOLATION QUARANTINE` does:

```sql
CREATE STREAMING TABLE clicks (
  WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) TBLPROPERTIES ('pipelines.watermark.late' = 'quarantine')
AS SELECT * FROM STREAM read_files('landing/clicks', format => 'json');
```

The row stays out of the table and of every table downstream either way,
and is counted as late. It goes to the quarantine table before the table's
expectations see it, so a late row never fails an `ON VIOLATION FAIL
UPDATE` rule.

In the Go API the options are `stream.Watermark("event_time",
10*time.Minute)` and `stream.Property("pipelines.watermark.late",
"quarantine")`.

### Bound state with a time to live

Some state has no time in its key, so a watermark cannot bound it: a
`DISTINCT` over rows without the watermark column, and the tombstone an
AUTO CDC table keeps for each deleted key. The table property
`pipelines.state.ttl` gives that state a time to live: an entry that no
change has touched for that long is dropped.

```sql
CREATE MATERIALIZED VIEW visitors
TBLPROPERTIES ('pipelines.state.ttl' = '1 hour')
AS SELECT DISTINCT page, user_id FROM clicks;

CREATE OR REFRESH STREAMING TABLE users
TBLPROPERTIES ('pipelines.state.ttl' = '7 days');

CREATE FLOW users_cdc AS AUTO CDC INTO users
FROM STREAM changes
KEYS (id)
APPLY AS DELETE WHEN op = 'D'
SEQUENCE BY version
STORED AS SCD TYPE 1;
```

The time is event time, not the time on the wall: the watermark of the
streaming table the table reads (or its own), the least of them when there
are several. The table needs one, or validate fails. Each entry keeps the
watermark of the last epoch that touched it, saved with the checkpoint, so
a replay or a restart drops the same entries in the same epochs.

A time to live changes results on purpose, as in Spark's
`dropDuplicatesWithinWatermark` and Databricks'
`pipelines.cdc.tombstoneGCThresholdInSeconds`:

- a `DISTINCT` removes duplicates only within the time to live. A row
  that comes again after its entry expired passes again, so the view
  holds it twice;
- an AUTO CDC table forgets a deleted key after the time to live. An
  update older than the delete that comes after that is taken as a new
  row. Rows that are not deleted are the table itself and never expire.
  A table that keeps history (SCD type 2) refuses the property. With a
  `WATERMARK FOR` on its `SEQUENCE BY` column as well, the watermark
  drops late events first, and a deleted key goes when either bound
  passes it, whichever comes first (ADR-0061).

`stream validate` shows it, for example `distinct SELECT DISTINCT over
clicks: keeps every distinct row of its input (bounded by a time to live of
INTERVAL '1' HOUR of event time, on the watermark of clicks.event_time)`,
and no longer warns about that state. The entries it drops count in
`stream_state_rows_expired_total`.

Not bounded yet: aggregates without the time in their key (dropping a
group's state would emit its row again), joins without a time condition,
and a watermark from another pipeline.

When you know the inputs of unbounded state stay small, for example a join
with a list of a few thousand stores, say so and the warning goes:

```sql
CREATE MATERIALIZED VIEW sales_by_store
TBLPROPERTIES ('state.expected_rows' = '5000')
AS ...
```

The value is a promise you make, not a limit the engine enforces.

## Command line

Install the `stream` command with `go install ./cmd/stream`. The commands
take a project folder (every folder with `.sql` files is a pipeline) or its
`stream.yaml` file:

```sh
stream validate DIR             # parse and bind every SQL file; print each table's schema and plan
stream validate DIR --changes   # compare with the last committed pipeline, including removed tables
stream validate DIR --explain   # the same plan with each table's action, category and reason
stream render DIR               # print the SQL with its {{name}} parameters bound as literals
stream quarantine DIR orders    # show the first 20 retained changes, oldest first
stream run DIR                  # keep checking for new input until stopped
stream run DIR --once           # process available input and stop
stream check DIR                # measure every gate again over the stored tables, without a run
stream show TABLE --dir DIR     # print a table's rows, schema, or version history
stream tag create T NAME        # pin a version of a table so clean-up keeps it
stream diff T --from N --to M   # compare two versions of a table by key
stream contract diff OLD NEW    # what a contract change breaks for readers (exit 1 on a break)
stream contract quality DIR     # each table's completeness, uniqueness, timeliness and validity rules
stream serve DIR                # run as a service, with a dashboard, an API and metrics
stream lineage DIR              # where every column comes from, and the files behind a version
stream config show DIR          # the effective stream.yaml, every default filled in
```

Every command that loads a project takes `--target NAME` to apply a
target of `stream.yaml` (see [Environments](#environments-targets)).

A valid definition can still require a full refresh. Check the decisions
in `stream validate DIR --changes --json` before deploying. A checkpoint
read error fails the command. A breaking change appears in the report and
can still pass SQL validation.

`stream validate DIR --explain` prints the plan in full. For each table it
gives the action (create, recompute, full refresh, keep, check only or
remove), the category of its change and the reason. The output below is
shortened:

```
  plan since the last commit
    table   action     change                  reason
    orders  keep       -                       same definition and schema
    silver  recompute  direct, non-breaking    definition changed, but it only adds columns: the other columns keep their values
    totals  keep       indirect, non-breaking  an input changed (silver), but not the rows this table reads: it keeps its rows and is not computed again
```

A change is *direct* when the table's own definition changed and
*indirect* when only a table or source above it did. It is *breaking*
when the rows the table holds can change, and *non-breaking* when they
stay: the change only adds columns, or only changes checks that report
(an expectation with no `ON VIOLATION` clause). A table whose inputs
changed in a non-breaking way, and that reads none of their new columns,
is kept: it is not computed again, keeps its operator state and takes in
only the new data. It is computed again all the same when a table of the
pipeline has `refresh_policy = new_data_only`, when a table that is
computed again has a lookup join, or when it gains the new columns
through `SELECT *`; its reason then says so. `--json` gives each change
an `action` and a `category` (`directly_breaking`,
`directly_non_breaking`, `indirectly_breaking`,
`indirectly_non_breaking`).

For quarantine history, give the original table name. Positive weights
count rows held and negative weights count rows released. The command
reports each change’s commit epoch through the last pipeline checkpoint.
History can expire after cleanup. A full refresh starts a new history.
Use `--limit 0` only when all changes fit in memory.

### Build and run a pipeline in the editor

Start `stream serve DIR` in a project directory. An empty folder works
for a first pipeline. Open **Editor**, enter a name such as
`regional_sales` and choose **Open canvas**.

1. Choose **Add source**. To try this without credentials, use a manual
   table with the CSV below. Select the source to see its rows.
2. Click **Filter** and enter `amount >= 100`. Select the filter and check that
   only Oslo and Lima remain. Choose **SQL expressions** and enter
   `city, amount * 2 AS doubled`. Expect 240 and 300.
3. Connect a **Materialized view** named `sales_by_city`. Use a view
   when an answer can change, for example after a join or a correction.
   A streaming table is for an append-only result.
4. **Save as SQL** writes the project file. **Review & deploy** (Ctrl+Enter)
   compares the draft with committed tables. Check the affected outputs,
   then choose **Deploy** to install the definition and start an update.
   Open the numbered update for its result or **View pipeline** for the
   dashboard. A failed update leaves the deployed definition in place.
5. Choose **Edit pipeline** on the dashboard. Change the filter to
   `amount >= 140`, review and deploy again. After the update the view
   should contain only Lima.

```csv
city,amount
Oslo,120
Berlin,80
Lima,150
```

Use **Find steps** to search the palette. Open **Presets** to start from
an editable join, a missing-value check, text combination, rounding or
date arithmetic. Select the input first so the example can use its columns.
Check the suggested names and join keys before deploying. The preset
uses example names when the input lacks a matching type.

Use **Rename a column**, **Drop columns**, **Change type**, **Fill missing
values**, **Clean text** and **Date part** for common column edits. To prepare
a date stored as text, change its type to `date`, then use **Date part** to
add a year column. Invalid conversions stop the update. Renaming, casting,
filling or cleaning a column moves it to the end. For a particular output
order, finish with **Pick columns**.

The deployed pipeline uses the SQL planner. Consecutive filters can run
in one node, as can consecutive projections. A filter on unchanged input
columns can run before a calculation when that preserves its meaning and
errors. The planner keeps filters on computed values after the calculation.
This optimization takes place in the engine. It does not promise fewer
bytes read from Kafka or storage. Combining steps can change node numbers.
If an older checkpoint no longer matches, preserve the input history before
the requested full refresh.

Selecting a step shows ten rows by default. Choose 5, 10 or 100 in the
preview. **Step SQL** shows the query through that step. **Pipeline SQL**
shows all outputs. On desktop the arrows next to the tabs move through
the graph, including steps beyond the visible canvas. **Fit** shows the
whole graph.
Automatic samples use up to 100 input rows per source. **Read again**
uses the larger manual budget of up to 2,000 input rows per source.
File previews also use up to eight files and 8 MiB per source folder.
**Compare** shows input and output from the same sample. Sampling writes
nothing. Joins can produce more rows than they read. A sample can miss
matches and cannot establish the final result of a join or an aggregate.

Choose **Expand** beside a SQL field for a larger editor. Insert a column
or function and watch the sample change as you type. **Apply** puts the
edit on the canvas as one undo step. **Cancel** leaves the original field
alone. **Commands** (Ctrl+K) finds steps and actions. Edits invalidate the last
deployment review. Saving alone leaves the running definition unchanged.
On restart the service loads the saved SQL. Projects using folder discovery
can register a new single-file pipeline at deployment. Projects with an
explicit `pipelines` list must add the new file to that configuration and
restart. A live replacement requires a repeatable trigger and a supported
SQL file at `name/name.sql`. If the engine reserves memory shares at
startup, save and restart to add another pipeline. Deploy never requests
a destructive full refresh.

If another tab saved first, choose **Compare edits**. Independent step
edits combine automatically. For each conflicting step, choose **Keep
mine** or **Take saved**. **Apply to draft** resets undo history and
leaves the files untouched. Check the draft again before deploying.

Upgrade editor servers sharing a project together. They now lock the
project during writes and record the parent revision in the layout.
External text editors can bypass the lock. Avoid editing the SQL on
disk while a save or deployment is in progress.

The editor preserves unchanged text in supported single-file SQL. If an
edit would discard a comment, make that change in a text editor. If a
column is missing, select the problem count to jump to the affected step.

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
  dashboard asks for the token. To tell people apart, give each one a
  token with a name under `server.tokens` (`alice: ${ALICE_TOKEN}`); the
  `STREAM_TOKEN` token is named `default`. Each run, pause, resume,
  cancel, full refresh, deploy and settings change records the name of
  the token used, and the dashboard shows it in the event log and the
  settings history.
- **Roles:** each token has a role. A **viewer** reads everything (no
  role ever sees a secret's value). An **operator** also runs, pauses,
  resumes and cancels pipelines, and runs once on another compute pool.
  An **editor** also changes, resets and rolls back settings, asks for a
  full refresh, saves and deploys from the editor, runs once with
  other parameters, and starts, cancels and resumes backfills. An **admin** can do everything, and only an admin
  changes the identity a pipeline runs as (see "Run-as identities"). Give a role with the
  long form of a token, and optionally the pipelines it applies to (the
  token is a viewer on the others):

  ```yaml
  server:
    address: 0.0.0.0:8081
    tokens:
      alice: {token: ${ALICE_TOKEN}, role: editor}
      bob: {token: ${BOB_TOKEN}, role: operator, pipelines: [ingest, reports]}
      ci: ${CI_TOKEN}          # the short form: admin
  ```

  The short form, `ci: ${CI_TOKEN}`, and `STREAM_TOKEN` are **admin**, so
  a config written before roles keeps working. A request the role does
  not allow gets 403 with the role it needs; the dashboard turns those
  controls off and says why in their tooltip, and `stream settings` and
  `stream mcp` say which role to ask for. `server/API.md` ("Roles") lists
  every route with its role.
- **Stop:** Ctrl-C or SIGTERM stops cleanly. Each running update finishes
  the epoch it is in, saves it and starts no other, so the next start has
  nothing to do again. An epoch that is not done within the shutdown
  grace is cut, and the next start does it again. The grace is 10 seconds
  by default. Give a large backfill more time with
  `server.shutdown_grace` in `stream.yaml` or with `--shutdown-grace`,
  which wins over the file; `0` cuts at once:

  ```yaml
  server:
    shutdown_grace: 5m
  ```

  ```sh
  stream serve DIR --shutdown-grace 5m
  ```

  A second Ctrl-C quits at once; that is safe too. `stream run` stops the
  same way, with no time limit.
- **Restart after a crash:** a service or `stream run` holds the
  checkpoints while it runs. A process that was killed cannot let go, so
  its hold stays until it expires, about 35 seconds later. When the next
  start is on the same machine and the old process is gone, it takes the
  checkpoints at once. A start on another machine waits for the expiry.

### Change settings from the command line

The dashboard can change a pipeline's settings while the service runs: its
trigger, compute pool, parallelism, parameters and more. The server saves
them in `<checkpoints>/_settings/<pipeline>.json`, and they win over
`stream.yaml` until they are reset. `stream settings` does the same from a
terminal or a script:

```sh
stream settings show shop                       # every setting, where it comes from, and the value in stream.yaml
stream settings diff shop --exit-code           # only what the saved settings change; exit 1 if anything
stream settings set shop --param min_amount=100 --dry-run   # what each table would do; nothing is saved
stream settings set shop --compute large --trigger every --every 30s
stream settings set shop --unset parameters.region          # stream.yaml applies to that field again
stream settings reset shop                      # forget the saved settings
stream settings export shop                     # the saved settings that differ from stream.yaml, as stream.yaml keys
stream settings drift .                         # every pipeline whose saved settings differ from stream.yaml; exit 1 if any
stream settings history shop                    # every saved version: who, when, why
stream settings diff shop --from 3 --to 5       # what changed between two versions
stream settings rollback shop --version 3 --reason "bad parameter"   # save version 3 again
```

The server keeps every saved version of a pipeline's settings (the last
100; `history.settings_versions` changes this), with the name of the token
that saved it, the time, the reason given with `--reason`, and the
content hash of the settings it put in effect. `rollback` saves an old
version again as a new one, with the same checks as `set`. The settings
page of the dashboard has the same history, with the changes of each
version and a Roll back button.

`set`, `reset`, `history`, `rollback` and `diff --from --to` need a running server: give `--server 127.0.0.1:8081`
or set `STREAM_SERVER`, and the token in `STREAM_TOKEN` when the server
has one. `set` keeps the saved settings it does not change. `set`, `reset`
and `rollback` send the version they read, so a change that someone else
saved in between is refused, not overwritten: run the command again. A change that
a table cannot take without a full refresh is refused until you add
`--full-refresh`. Without a server, `show`, `diff` and `export` read
`stream.yaml` and the saved file. To make saved settings permanent, merge
the output of `export` (the settings that differ from `stream.yaml`) into
`stream.yaml`, then run `reset`. `stream validate` checks the saved file too: a compute pool that
is gone is an error, and a saved parameter that no SQL file uses is a
warning.

### Environments (targets)

One `stream.yaml` can describe the same project in several environments.
Each target changes some keys of the file, and a command chooses one with
`--target NAME` or the `STREAM_TARGET` environment variable. Without
both, the file applies as written.

```yaml
storage: ./_lake
compute:
  large: { parallelism: 8, max_concurrent_updates: 1 }
defaults:
  trigger: { every: 10s }
  parameters: { region: us }
pipelines:
  - name: ingest
    sql: pipelines/ingest
    compute: large
targets:
  dev:
    storage: ./_dev                  # its own lake and checkpoints
  prod:
    storage: s3://lake/shop
    saved_settings: refuse           # only this file counts in prod
    server: { address: 0.0.0.0:8081, auth_token: ${PROD_TOKEN} }
    compute:
      large: { max_concurrent_updates: 4 }   # parallelism stays 8
    defaults:
      trigger: { cron: "@hourly" }
    pipelines:
      ingest:
        parameters: { region: eu }
```

```sh
stream serve . --target prod
STREAM_TARGET=dev stream run . --once
stream config show --target prod      # the file as prod sees it
stream config targets                 # the targets, and the one that applies
```

The rules:

- A target may set every key of the file except `name` (every target
  runs the same project) and `targets`. Its `pipelines` key is a mapping
  of the file's pipeline names to settings: a target changes the settings
  of the pipelines the file has, and cannot add, remove, rename or
  re-point one (no `name` or `sql`).
- A target's keys go over the same keys of the file. Two mappings merge
  key by key (a pool or a notification target of the file keeps the keys
  the target does not set). Any other value, and every list (such as
  `maintenance`), replaces the file's. `server.tokens` replaces the file's
  whole, so that a target never keeps a token of another environment.
- Under `defaults` and `pipelines`, the target's settings go over the
  file's as a pipeline's settings go over the defaults: `trigger`,
  `retries` and each budget dimension replace whole, parameters merge
  name by name, and a short value (`region: eu`) keeps the type the file
  declares. A pipeline's own value in the file wins over the target's
  `defaults`; the target's `pipelines` entry wins over both.
- `checkpoints` defaults to `<storage>/_checkpoints`, so a target with its
  own storage also has its own checkpoints and its own saved settings.
- An unknown key is an error in every target, also in one that is not
  chosen. The values of a target that is not chosen are not read, so it
  may use `${VARIABLES}` that only its own environment sets. `stream
  validate --target NAME` checks them.

**Production: only the file.** With `saved_settings: refuse` (in a target
or at the top of the file), the server refuses to save settings: the
dashboard shows the settings without a Save button and says why, and
`stream settings set` and `rollback` fail. A saved file found under the
checkpoints does not apply. A run with its own settings (`Run with…`) is
still allowed, because it saves nothing. The default is `allow`.

**Drift and promotion.** `stream.yaml` stays the source of truth.
When saved settings differ from the file for the current target, the
pipeline's settings page lists the differences and shows the
`stream.yaml` keys to commit, and the Overview counts the pipelines with
drift. From a terminal or CI:

```sh
stream settings drift --target prod            # exit 1 when a pipeline drifts
stream settings export ingest --target prod    # the keys to commit, under targets.prod.pipelines.ingest
```

Commit the keys, deploy, then `stream settings reset ingest`. With
`--server`, both ask the running server, and `--target` checks that the
server runs that target.

### Parameters and secrets

A pipeline's SQL can use `{{name}}` for a value set in `stream.yaml`, in the
saved settings, for one run, or with `--param name=value`. Each parameter
has a type, and its value goes into the SQL as one literal of that type, so
a value can never change the shape of a query:

```yaml
pipelines:
  - name: analytics
    sql: pipelines/analytics
    parameters:
      region: eu                                  # short form: a string
      min_amount: { type: decimal, default: "10.50" }
      since: { type: date, default: 2026-12-01 }
      source_table: { type: identifier, default: orders }
      api_token: "{{secret:shop_api}}"
```

```sql
SELECT * FROM {{source_table}}
WHERE region = {{region}} AND amount > {{min_amount}} AND day >= {{since}}
```

binds to `SELECT * FROM orders WHERE region = 'eu' AND amount > 10.50BD
AND day >= DATE '2026-12-01'`. The types are `string`, `int`, `decimal`,
`double`, `date`, `timestamp`, `bool` and `identifier`. A string value
`O'Brien` becomes `'O''Brien'`. An `identifier` (a table or column name)
must be letters, digits and `_`, joined by dots, and not a reserved word.
Inside quotes in the SQL, `'{{region}}'`, the value becomes part of the
string. A value that does not fit its type is an error from `stream
validate`, the settings API and `--param`; `stream render` prints the SQL
with the bound literals.

**Moving an existing project.** Before, `{{name}}` pasted its value as
text. Now the short form is a string, so:

- a number used in a comparison or `LIMIT` must declare its type:
  `min_amount: { type: int, default: 10 }`. Without it, the plan says
  `cannot compare amount (int) with '10' (string)`;
- a table or column name must be `{ type: identifier }`;
- a value already inside quotes, `'{{region}}'`, works as before;
- a piece of SQL (`WHERE {{filter}}`) is no longer possible. Write it in
  the SQL file.

**Secrets.** `{{secret:name}}`, in the SQL or as a parameter's value, is
read when the pipeline is built from the environment variable
`STREAM_SECRET_<NAME>` (`STREAM_SECRET_SHOP_API` above), or else from a
file of `name=value` lines that `stream.yaml` names:

```yaml
secrets:
  file: ./secrets.env      # relative to the project folder; # starts a comment
```

A secret value must be at least 8 characters. The value never shows: the
dashboard, every API answer, the server's log, the CLI's output, `stream
render`, the settings records and the support bundle show
`<secret:name>` instead. The saved settings refuse a secret's value and
take the reference `{{secret:name}}`. A secret is a string; a new value is
not a change to a table's definition. `stream validate` and `stream
render` work when a secret is not set, and `validate` warns that a run
needs it. No file that stream writes holds a secret's value either: the
engine's event log, the saved updates and the lineage records keep
`<secret:name>`. Only a table can hold one, when its SQL selects it into
a column. The editor opens, checks and deploys SQL with
`{{secret:name}}`: it shows the reference and the server binds the value.

### Run-as identities

A pipeline runs as a service identity, not as the person who started the
update. The identity decides which secrets the SQL may read and which
storage locations its sources may open. Declare identities in
`stream.yaml` and give each pipeline one with `run_as`:

```yaml
identities:
  ingest-bot:
    description: Reads the landing bucket
    secrets: [shop_api, "warehouse_*"]   # names; * stands for any text
    storage: [s3://landing/, ./imports]  # a location and all under it
  reporter:
    secrets: []                          # no secret
defaults:
  run_as: reporter
pipelines:
  - name: orders
    sql: pipelines/orders
    run_as: ingest-bot
```

- A pipeline without `run_as` runs as `default`. When `stream.yaml`
  declares no `default` identity, `default` may read every secret and
  every location, as before identities existed. Declare `default` to
  limit it too.
- `storage` lists the locations an identity may read outside the
  project's own storage: `read_files` folders, Delta tables and tables
  read by their path. A relative path is relative to the project folder.
  The project's own tables and checkpoints are always allowed. `*` alone
  allows every location or every secret.
- A secret outside the identity's list fails the load with a message
  that names the identity and the secret, never the value. A location
  outside the list fails the source that opens it.
- Each update records who asked for it (`actor`, the name of the token)
  and the identity it ran as (`run_as`). The update page, the events
  page and `GET /api/pipelines/{p}/updates/{id}` show both.
- Only an **admin** changes the identity a pipeline runs as: in its
  settings (`run_as`), on the settings page, or with `PUT
  /api/pipelines/{p}/run-as`. A one-off run cannot set another identity.
  `GET /api/identities` lists the identities, what each allows (secret
  names, never values) and the pipelines that run as it.

The decision is ADR-0039 (Proposed).

**JSON Schemas.** `GET /api/schema/stream.yaml` and `GET
/api/schema/settings` serve JSON Schemas (draft 2020-12) of `stream.yaml`
and of the body of a settings change, for editors and checks in CI. A
YAML editor can use the first with
`# yaml-language-server: $schema=http://127.0.0.1:8081/api/schema/stream.yaml`.
The decision is ADR-0027 for the types and ADR-0028 for secrets, both
Proposed.

### Backfills

A backfill runs a pipeline once for each value of one parameter, one
value after the other: for example once per day, to read folders of
files that came late. Each value is an update of the pipeline, with the
value in its reason and its settings record:

```yaml
pipelines:
  - name: shop
    sql: pipelines/shop
    parameters:
      day: { type: date, default: 2026-12-19 }
```

```sql
CREATE STREAMING TABLE orders AS
SELECT * FROM STREAM read_files('landing/{{day}}/', format => 'json');
```

```sh
stream backfill start shop --param day --from 2026-12-01 --to 2026-12-03 --dry-run
stream backfill start shop --param day --values 2026-12-01,2026-12-05 --reason "late files" --wait
stream backfill list shop
stream backfill show shop 2       # one row per value: state, update, rows read, rows, duration
stream backfill cancel shop 2
stream backfill resume shop 2     # run the values that did not complete
```

A value reads its own input and adds its rows to the tables as new data.
The pipeline's own place in its sources does not move: the source whose
path changes with the value is read under a name of its own, and the
next update of the pipeline reads only what is new in `landing/2026-12-19/`.
A folder that a backfill read once is not read again, so running a value
twice adds nothing twice. The dry run lists, for each value, the folder
it reads and what each table does. A value is refused when it reads
nothing of its own, or when it would change a table's schema; a
backfill never changes a table's definition and never fully refreshes
one. A backfill that was running when the server stopped shows as
interrupted; resume it to run the rest. The pipeline page of the
dashboard has a Backfills tab with the same view, and a form with a dry
run.

The rows of a backfill are not in the history of the pipeline's own
sources, so a later recompute or full refresh of a table drops them: run
the backfill again after it. The values run one at a time, not in
parallel. The design is ADR-0031, Proposed; the API is in
[`server/API.md`](server/API.md#backfills).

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

### Cost budgets

A pipeline can declare what it may spend. The budget is part of the
pipeline's definition, not a setting of the machine it runs on, so it
travels with the code and is reviewed with it.

```yaml
defaults:
  budget:
    cpu: 2h                         # per day by default
    memory: 8GiB                    # the live heap at the end of an epoch
pipelines:
  - name: ingest
    sql: pipelines/ingest
    budget:
      storage: { limit: 1TiB, window: day, action: pause, warn_at: 80%, auto_resume: true }
      epoch_duration: { limit: 45s, action: throttle }
      s3_requests: { limit: 500000, window: month, action: fail }
```

A limit is a dimension, a number in that dimension's unit, a window and
what to do when it is passed:

| Dimension | Unit | Measured |
|---|---|---|
| `cpu` | a duration (`30s`, `2h`) | an estimate: process-wide CPU time, shared out |
| `memory` | bytes (`4GiB`) | an estimate: the process heap at the end of an epoch |
| `storage` | bytes | exactly: every byte the pipeline's tables and checkpoints hold |
| `epoch_duration` | a duration | exactly |
| `rows_per_epoch` | a count | exactly: the changes an epoch read from its sources, each once |
| `s3_requests` | a count | exactly, charged to the pipeline that made the call |
| `egress_bytes` | bytes | exactly |

`window` is `epoch`, `hour`, `day` or `month` and resets on the UTC
boundary; the default is `day` for the dimensions that add up and `epoch`
for the rest. `action` is `warn` (the default), `throttle`, `pause` or
`fail`. `warn_at` is the share of the limit that records a warning, 80% by
default.

Three things are worth knowing before you declare one.

**A limit is passed by at most one epoch.** The epoch that crosses the line
commits whole, and the action takes effect before the next epoch starts.
Nothing stops a pipeline in the middle of an epoch, because that is what
keeps the output exactly-once (ADR-0003, ADR-0020). If you want a tighter
bound, make the epochs smaller with `epoch_duration` or `rows_per_epoch`.

**`throttle` does not change the output.** It lengthens the trigger and
asks the source for a smaller batch. The same changes are committed, over
more epochs and more time.

**`pause` survives a restart.** The breach and the window totals are
written to the pipeline's event log, so a service that starts again finds
the pipeline still paused, for the same reason and with the same figures.
Resume it from the dashboard, with the API, or by raising the limit in
`stream.yaml`. `auto_resume: true` starts it again by itself when the
window resets, which the `epoch` window cannot do.

`stream run` enforces the same budget as `stream serve`. It has no resume
of its own: it names each pipeline that a budget holds when it starts, and
raising the limit is what lets that pipeline run again.

In Go the same declaration is a pipeline option:

```go
p := stream.NewPipeline("ingest", stream.Storage(lake),
    stream.Budget(
        budget.StorageLimit(1<<40, budget.Pause, budget.In(budget.Day), budget.AutoResume()),
        budget.EpochDurationLimit(45*time.Second, budget.Throttle),
    ))
```

The dashboard shows each pipeline's budget, and `/metrics` carries
`stream_budget_limit`, `stream_budget_usage`, `stream_budget_usage_ratio`,
`stream_budget_state` and `stream_budget_breaches_total`. The usage series
of `cpu` and `memory` carry `estimated="true"`: this process runs every
pipeline, so those two are attributed, not measured. An update a budget
fails carries the error kind `budget_exceeded`. A pipeline that declares no
budget is measured for nothing and behaves exactly as it did before.
See [examples/run-budgets](examples/run-budgets/).

The same server runs inside a Go program with `server.New` (Go pipelines)
or `server.FromConfig` (a loaded `stream.yaml`).

### Timeouts, retries and priority

Each pipeline says how long one update may run, how a failed update is
tried again, and which updates go first when its compute pool is full.
They are settings like the others: in `defaults:`, a pipeline's entry, or
the saved settings (`stream settings set`, the dashboard).

```yaml
defaults:
  timeout: 30m                      # 0 (the default): no limit
  retries:
    count: 3                        # default: no limit; 0: never by itself
    backoff: 30s                    # the first delay; it doubles after each failure
    max_backoff: 10m
    on: [source, timeout]           # failure kinds to try again; default: every kind
pipelines:
  - name: billing
    sql: pipelines/billing
    priority: 10                    # higher goes first in a full pool
```

An update that runs past its timeout stops and fails with the error kind
`timeout`, in `stream serve` and in `stream run --once`. Its epochs are
safe: the next update resumes from the last checkpoint. Retries and
priority are the service's: `stream run` tries nothing again. When a pipeline has used its retries, or fails with a kind
that is not in `on`, it stops trying by itself. The dashboard and the API
(`retries_stopped`) say why. A run you start, a full refresh, a resume or
a settings change starts it again. A pipeline's own `retries` block
replaces the one of `defaults:` whole.

When a pool is full, the waiting updates go by `priority`, then in the
order they arrived. A queued update says why it waits, such as `waiting
for a slot in pool large (1 of 1 in use, 2 waiting before it)`, and
`/metrics` has `stream_pool_queue_seconds`, `stream_pool_queued`,
`stream_pool_slots` and `stream_pool_slots_in_use` for each pool.

### Notifications

`stream serve` can post what happens to webhooks: a failed update, a
freshness level change, a settings change, a pipeline held by its budget,
and a maintenance window that opens or closes.

```yaml
notifications:
  targets:
    ops:
      url: "{{secret:ops_webhook}}" # or ${OPS_WEBHOOK}, or url_file: /run/secrets/ops_webhook
      secret: ${OPS_HMAC}           # optional; or secret_file, or {{secret:name}}; signs each request
      timeout: 5s
      retries: 3                    # on no answer, a 5xx or a 429
    chat:
      url: ${SLACK_WEBHOOK}
      format: slack                 # a Slack incoming webhook; no Slack app needed
  rules:
    - on: [update_failed, freshness_breach, budget_held]
      targets: [ops, chat]
    - on: [settings_changed]
      targets: [ops]
      pipelines: [billing]          # default: every pipeline
```

The events are `update_failed`, `freshness_warn`, `freshness_breach`,
`freshness_recovered`, `settings_changed`, `budget_held`,
`maintenance_started` and `maintenance_ended`. Each target has its own
queue, so a slow webhook never holds a pipeline up. When a queue is full,
a notice is dropped. A delivery that fails or is dropped is an event in
the event log and a count in `stream_notifications_total`. A webhook URL
is never printed: a Slack URL is itself a secret. A `{{secret:name}}`
reference takes its value from the secrets of the project, as in the SQL,
and the value is masked in the logs. The body and the
signature are in [server/API.md](server/API.md#notifications).

### Maintenance windows

A maintenance window holds a compute pool or one pipeline on a
schedule, for example while a database is backed up:

```yaml
maintenance:
  - pool: large                     # or pipeline: billing
    cron: "0 2 * * SUN"             # when each window opens
    timezone: Europe/Berlin         # default: the local zone
    duration: 2h
    reason: database backup         # optional
```

While a window is open, the pipelines it holds start no update by
themselves. New input and upstream commits wait, and run when the window
closes. An update that already runs finishes. A run you start, or a full
refresh, still runs. The compute page of the dashboard lists the windows,
and a held pipeline says until when. The API has them in `GET
/api/compute`, and on the pool and the pipeline that an open window holds.

### Collect a support bundle

`stream support-bundle` puts the state of a running server into one
archive that you can attach to a bug report:

```sh
stream support-bundle my-lake --server 127.0.0.1:8081 --log serve.log
stream support-bundle --no-sql --no-graph --output bundle.tar.gz
```

The archive holds the server's info, its compute and pools, every
pipeline with its recent updates, settings and tables, the event log, a
snapshot of `/metrics` with the metric series of the last hour, and the
lineage. With a project folder it also holds the effective `stream.yaml`
and the SQL files. `--log` adds a log file, such as the captured output of
`stream serve`. `manifest.json` lists each file and what it holds, and says
what was left out and why.

Secrets are redacted everywhere: the values of keys such as tokens,
passwords, access keys and connection strings, the user and password of a
URL, signatures in a URL query, bearer tokens, AWS key ids, the token the
command used, and the secrets of `stream.yaml`. `--no-sql` leaves out the
SQL files and the SQL and plan text of the API, and `--no-graph` leaves out
the pipeline graphs and the lineage. Look at the bundle before you share
it. The file is readable by its owner only.

## Data contracts

A table can state what it promises on its output, and what it needs from
its inputs. The engine checks both, so a change that breaks a promise
fails at the node that caused it rather than showing up as wrong numbers
downstream.

```sql
CREATE OR REFRESH STREAMING TABLE orders
CONTRACT (
  order_id BIGINT NOT NULL,
  customer STRING,
  amount   BIGINT,
  VERSION '1.0',
  KEYS (order_id),
  ON VIOLATION FAIL
)
AS SELECT * FROM STREAM read_files('landing', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW per_customer
CONTRACT (
  customer STRING,
  spent    BIGINT,
  REQUIRES orders (order_id BIGINT NOT NULL, amount BIGINT)
)
AS SELECT customer, sum(amount) AS spent FROM orders GROUP BY customer;
```

The same in Go:

```go
pipeline.StreamingTable("orders", pipeline.ReadFiles("order_files", landing, stream.JSON),
    stream.Contract(
        stream.Column("order_id", stream.Int).NotNull(),
        stream.Column("customer", stream.String),
        stream.Column("amount", stream.Int),
    ),
    stream.ContractKeys("order_id"),
    stream.ContractVersion("1.0"))
```

A contract is checked in three places:

- **When the pipeline is planned**, by `stream validate` and `stream run`:
  the table's output must carry the columns it promises, and every
  producer's promise must meet every consumer's `REQUIRES`. Nothing is
  written if it does not.
- **As a source is read**, against the shape of the data: a missing
  required column, a type that does not fit, or a column the contract does
  not declare.
- **Before each epoch commits**, on the rows themselves: a NULL in a
  `NOT NULL` column, a value whose type does not fit, a duplicate of a
  declared key, and rescued data the contract does not allow. The key is
  checked against the rows the table holds already. The first epoch of a
  run checks all of them.

A refused epoch leaves committed offsets, checkpoints and table versions
unchanged. `ON VIOLATION DROP` drops the
violating rows and commits the rest instead, and `ON VIOLATION QUARANTINE`
writes them to the table's quarantine table in the same epoch, each row
naming the part of the promise it broke. Either way the row never enters the
table, so the tables that read it, its gates and its sinks do not see it. A
new contract of either kind is applied to the rows already stored too. A new
contract that fails the epoch is held to them as well: the run is refused
while a stored row breaks it or shares a declared key. With `refresh_policy
= new_data_only` the stored rows are left alone and only new ones are
checked. In the history of an `AUTO CDC` table, ending a version writes it
again, so a stored version that breaks the contract is refused then.

Earlier versions left such rows in the tables below a contracted one, and a
new `DROP` contract left them in the table itself. The first run of this
version corrects that: it recomputes each table with a `DROP` or `QUARANTINE`
contract, and the tables below it, once. Two cases need your attention:

- A table with `refresh_policy = new_data_only` is not recomputed. Rows that
  were wrong before stay in it, and only new rows are judged. Run a full
  refresh to correct them.
- A recompute reads the whole history of the sources. If an old source file
  is gone, the run stops with `cannot replay its history` and changes
  nothing. `refresh_policy = new_data_only` lets the pipeline go on, with the
  wrong rows still there. A full refresh rebuilds the tables from the files
  that are left, so it loses the rows of those that are gone.

`refresh_policy = new_data_only` keeps what a table holds when its
definition changes. Know these limits before you use it on a view whose
rows change:

- Rows of the earlier definition stay. A view that groups can show an old
  row of a group beside the new one. A full refresh removes them.
- The gates of the table measure the rows it holds, the old ones included.
  After a change of its definition the engine reads the table once to
  measure them again. So a new gate can refuse the run because of old rows.
  You can add gates and remove them without a full refresh. A changed gate
  acts from the next epoch, which needs new data. Do not change the query in
  the same run when the number of gates changes: the engine refuses that and
  writes nothing. Change the gates first, let an epoch commit, and then change
  the query.
  Earlier versions could leave a gate with wrong figures. They are corrected
  by the next change of the table's definition, or by a full refresh.
- If a view can withdraw rows, a change that might admit previously
  excluded rows can leave a grouping operation with inconsistent
  state. The engine refuses these changes before committing. It cannot
  prove every query edit safe, so even a change to `HAVING` alone can
  trigger the check. Undo the edit, allow the affected tables to
  recompute, or run a full refresh.
- Later, a new or changed view that groups the rows of such a table is
  refused too, until a full refresh.

This version writes checkpoints that earlier versions refuse. To go back to
an earlier version, run a full refresh with it.

A table that started under a failing contract in an earlier version, over
rows that broke it, is not checked again until it is next recomputed.

**Declared keys and stored rows.** Adding `KEYS` to an existing contract
checks the stored rows without recomputing the table. Earlier versions
could accept duplicate keys. After an upgrade, the first epoch stops
before committing if duplicates remain. The error identifies the table
and a duplicate key. Choose how to resolve the conflict.

- Correct the source and run a full refresh. If later data takes the rows
  back, an epoch that leaves one row for each key goes through without it.
- Remove `KEYS` from the contract.
- Set `refresh_policy = new_data_only` on the table. The stored rows that share
  a key then stay. Such a row can leave or be replaced, but no epoch can add
  one more row to a key that has a row. If you remove the policy later, the
  stored rows are checked again.

A run with no new data checks a contract with keys once, until the catalog
has recorded that contract.

A fault of the batch rather than of one row - a duplicated declared key -
fails the epoch whatever the mode, because no single row is the one at
fault.

Changing a promised column or the failure mode recomputes the table, the
way an edited query does, because those decide which rows it keeps.
Changing the version, the declared keys or an input requirement alone
does not recompute the table. Checking new keys reads the stored rows
and can refuse the epoch.

Changing a contract is classified with the same widening-versus-breaking
rule the engine uses for a schema change. A compatible change bumps the
minor version and recomputes the table by difference; a drop, rename,
narrowing or nullability change bumps the major version and needs a full
refresh. Every version is recorded in the catalog beside the table, and
`stream validate` prints how the contract in the code compares with it.

A contract may also carry a **service level**: how late the table's data
may be, written with the same keys as the `freshness.*` table properties.

```sql
CONTRACT (
  order_id BIGINT NOT NULL,
  FRESHNESS (warn_after = '2m', error_after = '5m')
)
```

A bound in the contract is what the table promises its consumers, so it
wins over a `freshness.*` table property, which is the operator's setting
for one deployment, and over the pipeline's own block. A level that states
any bound keeps all of its own, so a contract's `warn_after` is never
paired with a pipeline's longer `error_after`.

Unlike the structural promise a service level is never failed: late data
is still correct data, so a breach is reported and the table keeps
committing. Tightening a bound costs no recompute either, because nothing
in it can change a row.

**Changes that break readers.** `stream validate` also compares each
contract with the newest version in the catalog from the side of the
tables and people that read the table. Removing a column, key, freshness
bound or enforced rule, narrowing or changing a type, letting a column be
NULL, or removing a value from an `x IN (...)` expectation that drops or
fails breaks a reader. Adding a column, widening a type, making a column
NOT NULL and adding a rule do not. A breaking change fails validate, and a
deploy from the editor, unless the contract declares a new major version
(`VERSION '2.0'` after 1.x); then it is announced and goes through.

```sh
stream contract diff old/orders.sql orders.sql   # two files or folders; exit 1 on an unannounced break
stream contract diff . --json                    # the code against the versions the catalog recorded
stream contract quality .                        # completeness, uniqueness, timeliness, validity per table
stream contract quality shop --server http://127.0.0.1:8081   # with the status of the last update
```

In CI, compare the file before and after the change, for example with
`git show origin/main:shop/orders.sql > /tmp/orders.sql`. A single file
must stand on its own; when it reads a table of another file, compare the
folders. The quality report sorts what a table declares into four
dimensions: completeness (`NOT NULL` columns, `x IS NOT NULL`
expectations, `row_count()` and `reconcile()` gates), uniqueness (`KEYS`,
`unique()` gates), timeliness (the freshness bound) and validity (column
types, `range()`, `outliers_iqr()` and `schema_matches()` gates, and every
other rule). The server adds a status from the last update and the
freshness reading. See
[ADR-0038](plans/architecture/2026/2026-12.md#adr-0038--compare-contracts-from-the-readers-side-refuse-an-unannounced-break-and-sort-declared-rules-into-four-quality-dimensions).

A table that declares no contract behaves exactly as it did before
contracts existed. See [examples/contracts](examples/contracts/README.md)
and [ADR-0019](plans/architecture/2026/2026-12.md#adr-0019--declare-a-nodes-schema-as-a-contract-checked-at-plan-time-and-before-every-commit).
### Freshness

A pipeline or table can say how far behind its sources it may fall. Where
the service controls the timing it schedules updates to meet the bound,
and where it cannot — input stopped arriving, a source failed, the process
was down — it says so instead of calling a stale table fresh.

```yaml
pipelines:
  - name: ingest
    sql: pipelines/ingest
    trigger: { every: 30s }
    freshness:
      measure: backlog_age   # the default; or processing
      warn_after: 2m
      error_after: 5m
```

The same bound in SQL, per table, and in Go:

```sql
CREATE OR REFRESH STREAMING TABLE views
TBLPROPERTIES ('freshness.warn_after' = '2m', 'freshness.error_after' = '5m')
AS SELECT * FROM STREAM read_files('landing/', format => 'json');
```

```go
pipeline.StreamingTable("views", raw,
    stream.Freshness(freshness.Declaration{WarnAfter: 2 * time.Minute, ErrorAfter: 5 * time.Minute}))
```

**What is measured.** `backlog_age`, the default, is now minus the landing
time of the oldest input that is available and not yet committed, and 0
when nothing waits — so a quiet source never looks stale. `processing` is
now minus the time of the table's last commit, which is a liveness signal
rather than a backlog one.

**Freshness checks before startup.** `stream validate`, `stream serve`
and `server.FromConfig` check whether the effective schedule can meet
each bound and whether downstream tables promise faster updates than
their inputs. An hourly schedule cannot guarantee a two-second bound.
By default the service refuses to start before writing any data.
Set `unachievable: warn` to log a warning and allow startup instead.
Declarations still need a supported measure and a `warn_after` earlier
than `error_after`. `stream run` does not make this check, with or
without `--once`.

When you deploy an edit, the configured service checks the proposed
pipeline and downstream tables before swapping definitions. If the
check fails, the editor restores the saved SQL and layout and the
previous definition stays live.

**What the service does.** A wall-clock checker measures every declared
table on its own timer, whether or not updates run, so a stalled, paused
or failing pipeline is still checked. Each level change writes exactly one
event — `freshness_warn`, `freshness_breach` or `freshness_recovered` —
names the upstream table or source that is late, and shows up in
`stream_table_freshness_seconds`, `stream_table_freshness_state`, the API
and the dashboard. Add a rule on those events under `notifications:` (see
"Notifications") for one webhook POST per level change, or route them
through Prometheus and Alertmanager.
The lag is rebuilt from the commit log and the committed offsets, so a
restart neither clears an open breach nor raises it twice. While a source
cannot be listed, or has input waiting that it cannot date, a table can
still go into breach but does not recover.

A declaration can also hand the triggering to the engine:

| `mode` | What it does |
|---|---|
| `eager` | Runs an update as soon as upstream input lands. As current as it gets, one update per change. |
| `deferred` with `every: 24h` | Collects upstream changes and runs them in one pass on that interval. |

Deferred output is what eager would have produced for the same input —
every update is incremental and exactly once, so only the timing differs.
A pipeline that declares no freshness keeps the trigger it was given, gets
no checker, no extra trigger and no new metric series.

See [examples/run-freshness](examples/run-freshness/).

## Lineage

Column lineage comes from the pipeline definition. File lineage is
optional and records reads during an epoch. Neither changes the rows
a pipeline commits.

```sh
stream lineage DIR                         # every table: its columns, and the columns they depend on
stream lineage DIR sales.total             # trace one column back to the source columns it rests on
stream lineage DIR orders.amount --impact  # every column that depends on it, across pipelines
stream lineage DIR sales --version 7       # the contract version 7 was written under, its epochs, and the files each read
stream lineage DIR orders.amount --version 1  # current column trace and recorded reads for version 1
stream lineage DIR --write                 # write a snapshot per table under <storage>/_catalog/_lineage/

stream run DIR --lineage                   # record what each epoch reads, for --version above
stream serve DIR --lineage                 # the same for the service
```

**From the plan.** Column lineage is built when a pipeline is compiled, so
a project that has never run already has it, and it changes the moment a
definition does. Each edge says how: `identity`, `transform` or
`aggregation` when the value flows, and `filter`, `join`, `group_by`,
`sort` or `conditional` when the column only chose which rows are here.
A column with no edge is not unexplained — it is a declared constant, a
generated column such as an AUTO CDC `__START_AT`, or a live `*`. The
graph follows a table read by another pipeline into that pipeline's
sources.

**From the run.** With capture on, the engine tries to record each table's
direct reads, including files that arrived late, below the watermark.
With `TABLE.COLUMN --version N`, the column trace comes from today's SQL.
The file list covers the whole table version. Direct inputs match by
source name, so the report cannot establish an individual row’s origin.

`stream lineage DIR TABLE --version N` uses the project to locate the
table and joins its recorded reads with contract history from the catalog.
It needs no running service or checkpoints. The engine orders the write
before the table commit in the same sync group. If the write fails,
the engine logs a warning and can still commit the data. A report of
`no recorded reads` can therefore mean the record is missing. The gap
is permanent. If cleanup of a refused epoch fails, or an older build
left stale records, a version can also list extra files.

Capture is off by default. Each record costs one object per table per epoch.
Records expire with the table's own log cleanup, so their retention is the
table's — seven days by default. Turn it on in `stream.yaml`, for every
pipeline or for one:

```yaml
defaults:
  lineage: { capture: true }
pipelines:
  - name: ingest
    sql: pipelines/ingest
  - name: scratch
    sql: pipelines/scratch
    lineage: { capture: false }     # a pipeline's own setting wins
```

`--lineage` on `stream run` and `stream serve` (`engine.CaptureLineage()` in
Go) is the default for pipelines whose `stream.yaml` says nothing, so a
`capture: false` there still holds. **Turn it on before you need it.** It
covers the epochs that run from then on. A version that was already written
cannot be given its files later, because nothing else records them.

**With the contract.** `--version N` also names the [data
contract](#data-contracts) the version was written under. That needs no
capture. A table's definition and its contract change separately, so each has
its own fingerprint in the output.

The service answers the same questions at `/api/lineage` (see
[server/API.md](server/API.md)).

The catalog's `upstream` and `downstream` lists are the same graph
projected onto tables, and the service writes a snapshot per table and
definition fingerprint under `<storage>/_catalog/_lineage/`, readable with
no service running. See `go doc ./lineage` and
[examples/table-lineage](examples/table-lineage/).

## Use the API from an agent (MCP)

`stream mcp` lets an AI agent, such as Claude Code, read the state of a
running server. It speaks the Model Context Protocol on stdin and stdout,
and each tool calls the server's HTTP API and returns its JSON. Add it to
the agent's MCP config:

```json
{"mcpServers": {"stream": {"command": "stream", "args": ["mcp"],
  "env": {"STREAM_SERVER": "http://127.0.0.1:8081"}}}}
```

The tools read: `server_info`, `list_pipelines`, `get_pipeline`,
`recent_updates`, `get_update`, `table_info`, `event_log`,
`get_settings`, and `dry_run_settings`, which says what a settings change
would do to each table and saves nothing. Give `dry_run_settings` the
`version` that `get_settings` showed: when the settings changed since,
it reports the dry run as stale, as the HTTP API answers 412 to an
`If-Match` that does not match. Its answer names the version it planned
against. The tools that change the
service, `run_pipeline`, `pause_pipeline` and `resume_pipeline`, are
offered only when you start it with `stream mcp --allow-writes`. Put the
server's token in `STREAM_TOKEN` when it has one. The tools also follow
the token's role: a viewer gets no tool that changes things, and
`dry_run_settings` needs an editor, because the server takes it as a
settings change.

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
go run ./examples/contracts               # declared schemas, checked at plan time and before each commit
go run ./examples/table-lineage           # where each column comes from, and the files behind each version
go run ./examples/table-delta-copy        # a Delta copy of each table that DuckDB and Spark read
```

## What this combination makes possible

Replay, exactly-once output and the raw files as the source of truth work
together. Four things follow from that:

- You can delete a pipeline's code, write it again, point it at the same
  raw files, and get the same rows. Sums and averages are exact, so the
  order of the input does not change them. The raw files must still be
  there.
- You can run two versions of a pipeline side by side on the same input.
  Any difference in their tables comes from the logic.
- You can read a table as it was at an earlier time with
  `AT (TIMESTAMP => ...)` or `stream show --at`, while clean-up still
  keeps that version. By default clean-up keeps every version of the
  last week. A tag keeps a version for longer. For an older date, run
  the old definition on the raw files again.
- When you edit a definition, stream recomputes the tables it changes
  and writes only the rows that differ. `stream validate --changes` shows
  which tables change before you run it.

## Status

A working single-process engine. Pipelines are written in Go or SQL with
no structs. The engine supports schema evolution, recompute by difference,
exactly-once output, local and S3 storage, reads from Azure Data Lake
Gen2, and a service with a dashboard.
Everything above runs today and is covered by tests (`make check`).

Speed at 1M rows: the median of 5 alternating runs with `bench/ab.py` on
an Apple M5 laptop with 8 cores, on 2026-12-20, while other work loaded
the machine (see the
[release-candidate results](plans/development/2026-12-20-release-candidate.md)):

| Step | Time |
|---|---:|
| Add 1 row to a running pipeline | 12 ms |
| Add 10k rows to a running pipeline | 25 ms |
| Initial load, bronze, silver and gold (SQL) | 0.60 s |
| Recompute after a query edit | 0.46 s |

Not yet built: window functions other than `row_number() = 1` and
tumbling `window()` buckets, Parquet as a `read_files` format, state larger than memory
for operators other than joins, database CDC connectors, and distributed
execution. Kafka (`read_kafka`) and Delta Lake (`read_delta`) sources are
built. See [the MVP milestone](plans/development/2026-12-20-mvp-milestone.md)
for the full state and the open work.

Requires Go 1.27. The Kafka reader and the Delta reader (which reads
Parquet data files) use the [approved connector modules](plans/development/2026-12-17-source-modules.txt). The core uses the standard library and the build needs no C code (ADR-0015).

### Test on Linux, Windows and real services

`make check` (`scripts/check.sh`) runs every test on your own machine. It
also builds and vets the code for Windows and Linux, but that does not run
anything there. Two scripts run the rest. Both need podman or docker.

```sh
bash scripts/test-linux.sh            # the checks and go test -race ./... in a golang Linux container
bash scripts/test-linux.sh ./engine/  # the checks, then some packages only
bash scripts/test-services.sh         # the connector tests against MinIO, Azurite and Redpanda
```

`test-linux.sh` mounts the repository read-only, runs the tests as a user
that is not root, and keeps the Go caches in the volumes
`stream-linux-gomod` and `stream-linux-gocache`. The whole run takes about
15 minutes on a laptop.

`test-services.sh` starts MinIO (S3), Azurite (Azure Blob storage) and
Redpanda (the Kafka API) in containers on `127.0.0.1`, runs the
`TestService*` tests (build tag `integration`), and removes the containers.
Choose services with `STREAM_SERVICES=minio,redpanda`. The tests check the
storage contract, conditional writes and a lost answer to a commit write on
MinIO; reads, ranges and errors of the ADLS client on Azurite; epochs cut
by records and bytes, replays, reads in pieces, a replaced topic and the
`kafka-raw-first` example on Redpanda; and the engine's crash and restart
cases with tables and checkpoints in MinIO and input from Redpanda.
`STREAM_KAFKA_THROUGHPUT=1000000` also measures how many Kafka records a
second the source and the engine read. Azurite has no Data Lake (DFS) endpoint, so the ADLS listing is
not tested on it. Without the containers, `go test -tags integration`
skips these tests.

No script runs the tests on Windows yet. A Windows run needs a Windows
machine or virtual machine with Go 1.27 and Git for Windows (for `bash` and
the Unix tools of `make`), then `go test -race ./...`, which needs a C
compiler for the race detector (for example `scoop install mingw`).
Without one, run `go test ./...`. The tests that send a stop signal use a
Ctrl-Break event there (`e2e/stop_windows_test.go`).

`make check` also runs the dashboard's test pages
(`go run ./internal/tools/uipages`) and the editor walkthroughs in `e2e`
in a headless Chromium. It uses `STREAM_CHROMIUM` if you set it, else the
newest Playwright headless shell (`npx playwright install
chromium-headless-shell`), else a `chromium` on `PATH`. Without a browser
it prints `SKIPPED` and the other checks still run. The walkthroughs also
need `node`.

### Run the tests every night

`scripts/nightly.sh` runs `test-linux.sh` and then `test-services.sh` on
the latest `origin/main`, in a git worktree of its own, so your work in
progress is not tested. Each run writes one log and prints one line:

```text
stream nightly 2026-12-20T030000 3afb572: PASS (linux pass 21m40s, services pass 3m10s) /Users/you/Library/Caches/stream/nightly/2026-12-20T030000-3afb572-pass.log
```

The logs are in `~/Library/Caches/stream/nightly` on macOS and
`~/.cache/stream/nightly` on Linux (`STREAM_NIGHTLY_DIR` changes it), with
every summary line in `history.txt`. The log of a failed run is kept; the
log of a passed run is deleted after 30 days (`STREAM_NIGHTLY_KEEP_DAYS`).
`STREAM_NIGHTLY_REF=.` tests the files of the clone as they are, and
`STREAM_NIGHTLY_STEPS=services` runs one step. The script's header lists
every setting.

Run it every night on a machine that has podman or docker, Go and git.
Use a clone that nobody works in. The units run it at 03:00.

On macOS, with launchd:

```sh
repo="$(pwd)"   # the clone to test from
sed -e "s#@REPO@#$repo#g" -e "s#@HOME@#$HOME#g" deploy/launchd/io.uhstray.stream.nightly.plist \
  > ~/Library/LaunchAgents/io.uhstray.stream.nightly.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/io.uhstray.stream.nightly.plist
launchctl kickstart gui/$(id -u)/io.uhstray.stream.nightly   # one run now, to try it
# to remove it:
launchctl bootout gui/$(id -u)/io.uhstray.stream.nightly
```

If podman's machine is stopped, the script starts it. Check that the `PATH`
in the plist finds `go`, `git` and `podman`.

On Linux, with systemd (a user unit):

```sh
repo="$(pwd)"
mkdir -p ~/.config/systemd/user
for unit in stream-nightly.service stream-nightly.timer; do
  sed "s#@REPO@#$repo#g" deploy/systemd/$unit > ~/.config/systemd/user/$unit
done
systemctl --user daemon-reload
systemctl --user enable --now stream-nightly.timer
loginctl enable-linger "$USER"   # run when you are not logged in
systemctl --user start stream-nightly.service   # one run now, to try it
journalctl --user -u stream-nightly             # the summary lines
```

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
- **[MVP milestone](plans/development/2026-12-20-mvp-milestone.md)**: the current state, the
  open work and the owner's decisions. Start here to continue.
- **[plans/](plans/)** — development plans and architecture decision records.

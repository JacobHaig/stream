# Dynamic rows, schema evolution and SQL pipelines

- **Date:** 2026-12-07
- **Status:** Done (merged to `main` on 2026-12-08)
- **Branch:** `feat/engine-foundation`
- **Builds on:** `2026-12-07-stream-engine-foundation.md` (the engine, table
  format, storage and exactly-once protocol stay; this plan adds a dynamic layer)

## 1. Why

The user's requirement (2026-12-07): pipelines must not need Go structs or
declared data types. The schema is discovered from the data and **evolves on its
own**. Pipelines are **incremental** and **reasonably fast**. Compile-time
type checks may be given up for this. If this cannot be done, the framework is
not viable for the user.

There are two front ends, and both compile to one logical plan (§4.5):

1. **A dynamic Go API (primary):** DataFrame-style, like PySpark. Columns are
   named by strings, there are no structs, and the schema comes from the data.
2. **SQL (optional):** the same plans written as SQL text or `.sql` files, in
   the Databricks pipeline syntax.

The typed struct API stays as a third, optional layer over the same engine.

## 2. What the user writes

### 2.1 Go, with no structs (primary)

```go
p := stream.NewPipeline("shop", stream.Storage("s3://lake/shop"))

raw := p.StreamingTable("page_views_raw",
    p.ReadFiles("page_view_files", "s3://landing/page_views/", stream.JSON,
        stream.Evolve(stream.AddNewColumns)))

views := p.StreamingTable("page_views",
    raw.Select("user_id", "page", "day"),          // or raw.Select("*") to follow new columns
    stream.Expect("has_user", stream.Col("user_id").IsNotNull(), stream.Drop))

p.MaterializedView("views_per_day",
    views.GroupBy("day").Agg(stream.Count().As("views")))

users := p.AutoCDC("users", p.ReadFiles("user_files", "s3://landing/users/", stream.CSV),
    stream.Keys("id"), stream.SequenceBy("seq"),
    stream.DeleteWhen(stream.Col("op").Eq("delete")), stream.Except("op", "seq"))

perCountry := views.Join(users, stream.Col("user_id").Eq(stream.Col("id"))).
    GroupBy("country").Agg(stream.Count().As("views"))

isVIP := stream.Func("is_vip", func(country string, views int64) bool { return views > 100 })
vips := perCountry.Where(isVIP.Call(stream.Col("country"), stream.Col("views")))

clean := raw.Where("user_id IS NOT NULL").SelectExpr("lower(page) AS page", "day") // SQL snippets inside Go
```

- **The dynamic table type is not generic.** So `Join` and every other
  operator is a normal method, rows need not be comparable structs, and the
  generic-method rule of the foundation plan (§2.3) does not apply here.
- **Generics appear only where they help.** `stream.Func` maps typed Go
  function arguments to dynamic column values, with conversion checked at
  build time.
- **Mistakes are caught at build time.** A misspelled column or a type
  mismatch is reported when the pipeline is built, before any data is read.
- **Names may change in this release.** The working names above (`Table`,
  `Col`, `Agg`, `ReadFiles`) are the target shape; final names are settled in
  wave B, and the API may live in a new package if that keeps `stream`
  clean.

### 2.2 SQL (optional)

A folder of `.sql` files, run by one binary: `stream run ./pipelines`. The
same queries can be embedded in Go with `p.SQL(name, query)`.

```sql
-- bronze.sql
CREATE OR REFRESH STREAMING TABLE page_views_raw AS
SELECT * FROM STREAM read_files('s3://landing/page_views/', format => 'json');

-- silver.sql
CREATE OR REFRESH STREAMING TABLE page_views (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
) AS
SELECT * FROM STREAM(page_views_raw);

-- gold.sql
CREATE OR REFRESH MATERIALIZED VIEW views_per_day AS
SELECT day, count(*) AS views FROM page_views GROUP BY day;

-- cdc.sql
CREATE OR REFRESH STREAMING TABLE users;
CREATE FLOW users_cdc AS AUTO CDC INTO users
FROM STREAM read_files('s3://landing/users/', format => 'csv')
KEYS (id) APPLY AS DELETE WHEN op = 'delete' SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq) STORED AS SCD TYPE 1;
```

Go stays available for custom functions and sources:
`stream.RegisterFunc("is_vip", fn)` and `p.SQL(name, query)`.

## 3. The rule for schema changes: recompute, compare, write only the difference

Every table has a **definition fingerprint**: its normalized query plus the
fingerprints of its inputs. Every table also has a **schema**. On each run the
engine compares both with what is stored.

| Change | What happens |
|---|---|
| A new field appears in the source data | Under `AddNewColumns`, the table's schema gains the column. Old rows read null, which is correct because their data never had it. No recompute is needed. |
| An upstream table gains a column, and this table uses `SELECT *` | This table's schema gains the column too. Its stored rows stay valid (null). New rows carry the value. |
| An upstream table gains a column, and this table selects explicit columns | Nothing changes. |
| A table's query is edited, or a column's type widens (int → double) | **Recompute by difference.** The table is recomputed from its inputs' current snapshots and compared with what is stored, and only the difference is committed as a normal epoch. If nothing differs, nothing is written. Downstream tables then update incrementally from that difference. |
| A streaming table's query is edited | It is recomputed by difference from its upstream *tables* when its input is a table. When its input is a raw source (files), it replays the source's still-available history, or, with `refresh_policy = 'new_data_only'`, applies the new query to new data only. |
| A column is renamed or removed, or its type narrows | Reported as a breaking change. The table and everything downstream of it need a full refresh (`stream run --full-refresh <table>`). |

This works because row identity is position-based and columns are only ever
appended (§4.2): an old row and the same row with an extra null column are the
same Z-set element.

## 4. Design

### 4.1 Values (`row` package)

```go
type Kind uint8 // Null, Bool, Int (int64), Float (float64), String, Bytes,
                // Timestamp (µs UTC), Date (days), Decimal (later), List and Struct (phase 2: v1 keeps nested JSON as a String)
type Value struct { /* scalar kinds without allocation; String/Bytes hold a string */ }
func Null() Value; Bool(bool) Value; Int(int64) Value; Float(float64) Value
func String(string) Value; Bytes([]byte) Value; Timestamp(time.Time) Value; Date(...) Value
func (v Value) Kind() Kind; (v Value) Int() int64 ... ; Compare(a, b Value) int (SQL ordering, NULLS FIRST)
```

### 4.2 Rows

```go
// Row is comparable: values are encoded into a string with an offset table,
// so reading column i is O(1). Trailing nulls are not encoded, so adding a
// column never changes an existing row's identity.
type Row struct{ enc string }
func Make(vals ...Value) Row; (r Row) Len() int; (r Row) Get(i int) Value; (r Row) All() iter.Seq2[int, Value]
type Builder struct{ ... } // reusable, no allocation per value
```

Numbers in a column are encoded canonically for that column's kind. A widened
column (int → double) changes the encoding, which is why widening triggers a
recompute by difference (§3).

### 4.3 Schemas

```go
type Column struct { ID int; Name string; Kind Kind; Nullable bool }
type Schema struct { /* immutable; columns in position order; IDs never reused */ }
func (s *Schema) Len() int; Column(i int) Column; Index(name string) (int, bool)
func (s *Schema) Fingerprint() string
func (s *Schema) Evolve(observed *Schema, mode Evolution) (*Schema, []Change, error)
type Evolution int // AddNewColumns (default), Rescue, FailOnNewColumns, None
```

- **Widening rules:** Null → any kind. Int → Float. Anything → String only in
  `Rescue` mode, where conflicting values go to `_rescued_data` as JSON.
- **Name matching:** case-sensitive by default; there is an option for
  case-insensitive matching, which is what Spark does.

### 4.4 Inference and parsing (`format`)

- **JSON:** a streaming parser on `encoding/json/jsontext` (stdlib in Go 1.27)
  that writes straight into a `row.Builder` positioned by the schema. There is
  no `map[string]any` per row.
- **CSV:** the header gives the columns; types are inferred from a sample, with
  an option to read every column as a string.
- **Inferring:** a sample of N rows or files is read when a source starts, and
  the schema is extended as new data arrives.

### 4.5 SQL (`sql` package): our own lexer, parser, binder and planner

The supported subset (Databricks syntax):

- **DDL:** `CREATE [OR REFRESH] STREAMING TABLE` / `MATERIALIZED VIEW`, with an
  optional schema, `CONSTRAINT ... EXPECT (...) ON VIOLATION [DROP ROW | FAIL UPDATE]`,
  and `TBLPROPERTIES`. `CREATE FLOW ... AS AUTO CDC INTO ...` with `KEYS`,
  `SEQUENCE BY`, `APPLY AS DELETE WHEN`, `COLUMNS * EXCEPT (...)` and
  `STORED AS SCD TYPE 1|2`. `CREATE FLOW ... AS INSERT INTO` (append flows).
- **Queries:**
  - `SELECT` with `*`, `* EXCEPT (...)`, expressions and aliases, `DISTINCT`;
  - `FROM` a table, `STREAM(table)`, `read_files(...)` or a subquery;
  - `WHERE`, `GROUP BY` and `HAVING`;
  - aggregates: `count`, `count(DISTINCT)`, `sum`, `min`, `max`, `avg`;
  - joins: `[INNER|LEFT|RIGHT|FULL] JOIN ... ON` with equality conjunctions plus
    a residual filter, `LEFT SEMI` and `LEFT ANTI`;
  - `UNION ALL` and `WITH` (CTEs).
- **Expressions:**
  - arithmetic, comparison, `AND`/`OR`/`NOT`, `IS [NOT] NULL`, `IN`, `BETWEEN`,
    `LIKE`, `CASE`, `CAST`, `COALESCE`;
  - string functions: `lower`, `upper`, `trim`, `substring`, `concat`, `length`;
  - date functions: `date_trunc`, `to_date`, `to_timestamp`, `current_timestamp`;
  - JSON: `get_json_object`.
- **Binding:** names are resolved against the schemas **when the pipeline is
  built**, so a typo or a type mismatch fails before any data is processed.
  Expressions compile to closures over column positions; there is no AST
  walking per row.
- **Planning:** SQL is **bound into the shared logical plan** (package
  `plan`), the same IR that the Go API builds. The plan is optimized (pushdown
  of projections and filters) and compiled to the existing incremental
  operators over `row.Row`. Every operator also derives its output schema.
- **Expressions:** `stream.Col("x").Eq(...)` in Go, a SQL fragment string, and
  full SQL all produce the same plan expression nodes.

### 4.6 Runtime changes

- **Dynamic sources:** `files.Rows(name, url, format, opts...)` infers and
  evolves the schema (§4.3 modes).
- **Schema metadata travels with each batch**, so sinks see the schema that
  goes with each delta.
- **Table format:**
  - schema-carrying commits, with the schema stored in the log whenever it
    changes;
  - dynamic tables store rows positionally, `{"w":1,"r":[...]}`, with column
    IDs taken from the commit's schema;
  - typed tables keep their current encoding.
- **Engine:**
  - stores each table's definition fingerprint and schema in the checkpoint;
  - on start, diffs them against the stored values and applies §3: no-op,
    schema grow, recompute by difference, or a breaking change;
  - recompute by difference runs as a normal exactly-once epoch.
- **CLI (`cmd/stream`):**
  - `stream run DIR`, with `--once` or `--continuous=10s`, `--full-refresh T`,
    `--storage URL` and `--checkpoints URL`;
  - `stream validate DIR`, which binds every query and prints the schemas;
  - `stream show TABLE` (with `--limit`).
- **Pipeline graph:** one `.sql` folder is one pipeline; subfolders or a
  `pipeline.yaml` make several. Table references across pipelines are found by
  name.

### 4.7 Speed targets

These are measured by benchmarks, not promised.

| Path | Target (one core, Apple M-series) |
|---|---|
| JSON parse plus schema evolution into Rows | ≥ 300k rows/s for rows of about 10 fields |
| Filter and project over Rows | ≥ 3M rows/s |
| `GROUP BY` count/sum (incremental) | ≥ 1M rows/s |
| Equi-join (incremental) | ≥ 500k rows/s |

If any target is missed by a wide margin, the next step is batch-at-a-time
(columnar) expression evaluation, not a redesign.

#### Measured results (2026-12-07)

- **Machine:** Apple M5, 10 cores, 24 GB, GOMAXPROCS=10, go1.27.4, local
  disk. Other agents were running, with a load average of 1.5 to 2.9. Use
  CPU time and allocations to compare runs, because they depend less on
  this load than wall time does.
- **Data set:** 1M page views (about 10 fields with a nested object; 212 MiB
  of JSON Lines in 100 files), 100k users, and 152k user change events
  (CSV, 10 files; inserts, updates, deletes, out of order).
- **Pipeline:** bronze `read_files` JSON → silver filter, projection and
  `has_user` expectation → gold `GROUP BY page, device`, plus AUTO CDC
  users and a join `GROUP BY country, tier`. It runs end to end through the
  engine with a Triggered run, unless the table says otherwise.
- **Before and after:** "Before" is one run before the hot-spot fixes.
  "After" is the median of 3 runs after the fixes: per-node delta state in
  a binary encoding, partial recompute, a row-line decoder for stored
  tables, streaming table writes, and a cap on each epoch.

| Step | Wall before → after | Rows/s after | CPU before → after | Allocated before → after | Peak heap before → after |
|---|---:|---:|---:|---:|---:|
| Initial load, bronze only | 1.30 → 1.23 s | 811k | 1.31 → 1.20 s | 1.21 GiB → 587 MiB | 535 → 184 MiB |
| Initial load, + silver | 1.49 → 1.43 s | 698k | 1.74 → 1.53 s | 1.59 GiB → 791 MiB | 823 → 256 MiB |
| Initial load, + gold `GROUP BY` | 1.52 → 1.57 s | 637k | 1.77 → 1.58 s | 1.61 GiB → 811 MiB | 764 → 240 MiB |
| Initial load, full medallion (Go API) | 2.05 → 2.17 s | 461k | 2.62 → 2.35 s | 2.41 → 1.41 GiB | 1.06 GiB → 646 MiB |
| Initial load, full medallion (SQL) | 2.08 → 2.18 s | 458k | 2.66 → 2.46 s | 2.41 → 1.41 GiB | 1.16 GiB → 545 MiB |
| +10k rows, a new engine per update | 430 → 353 ms | 28k | 517 → 324 ms | 774 → 265 MiB | 346 → 187 MiB |
| +10k rows, a running engine | 259 → 158 ms | 63k | 210 → 39 ms | 336 → 13 MiB | 396 → 138 MiB |
| +10k rows with a new field | 424 → 388 ms | 26k | 486 → 365 ms | 793 → 285 MiB | 314 → 198 MiB |
| Silver filter edited: recompute by difference | 5.22 → 1.46 s | 761k | 6.26 → 1.73 s | 4.76 → 1.31 GiB | 1.37 GiB → 905 MiB |
| The same edit, from scratch (for comparison) | 2.17 → 2.33 s | 476k | 2.76 → 2.62 s | 2.47 → 1.49 GiB | 1.07 GiB → 519 MiB |
| AUTO CDC only: 1M users, 1.52M events | 1.79 → 1.77 s | 858k | 2.41 → 2.33 s | 2.68 → 2.30 GiB | 1.0 GiB → 974 MiB |

The medallion's operator state is 23 MiB after the initial load (27 MiB
before). For 1M users, the CDC state is 53 MiB and the stored table is
45 MiB. All checks pass, before and after:

- the gold tables equal values computed from the generator;
- Go and SQL give the same plan and the same tables;
- a schema change rewrites no old rows;
- recompute by difference equals a from-scratch run.

Every target above is met end to end.

**Fixed:**

1. **A full snapshot of the operator state in every epoch.** This made 96%
   of the bytes allocated in a running-engine update. Now only the nodes
   whose state changed are written, as deltas in a binary encoding. A
   10k-row update to a running engine now uses 39 ms of CPU (was 210 ms)
   and allocates 13 MiB (was 336 MiB).
2. **Slow recompute.** A reflective JSON decode of stored tables, and an
   unneeded recompute of the unchanged bronze table, made recompute by
   difference 2.4× slower than from scratch. Now it is 1.6× faster than from
   scratch (1.46 s against 2.33 s), with 5.6× fewer objects allocated.
3. **Memory churn in the initial load.** Growing write buffers, whole-file
   reads and unbounded epochs caused this. Now the full load allocates 42%
   less, and its peak heap is 40% lower (646 MiB, was 1.06 GiB). Bronze alone
   peaks at 184 MiB (was 535 MiB).

**Still open:**

- **A latency floor for each epoch.** A running-engine update takes 158 ms
  of wall time but only 39 ms of CPU. A 1k-row update also takes about
  140 ms. The rest is waiting, probably for the file syncs of each epoch
  (data files, logs, state, commit). This is not confirmed. This floor,
  not computation, now sets small-update latency.
- **Parallelism.** End-to-end runs use 1.0 to 1.3 of 10 cores. Throughput
  per core is good, but the epochs run mostly on one core.
- **Starting a new engine.** An update with a new engine (`--once`) uses
  324 ms of CPU, against 39 ms in a running engine. Most of the difference
  is restoring the operator state (rebuilding the join and CDC indexes) and
  the garbage collection that follows.
- **Peak heap of the CDC and recompute steps.** AUTO CDC over 1M users
  peaks at 974 MiB, and recompute at 905 MiB. Neither changed much.

**How to run the benchmarks:**

- `go run ./bench/cmd/report` prints this table at full size. Add
  `-repeat 3` for the median of 3 runs (use it on a busy machine), and
  `-size small` for a quick run.
- To profile one step, add `-profile load|warm|cold|recompute|...` with
  `-cpuprofile FILE` and `-memprofile FILE`.
- `go test ./bench/...` runs the suite at a small size and checks the results.
- `go test -bench . ./bench/` runs the benchmarks at 1M rows. Set
  `BENCH_SIZE=small` for a quick run.

## 5. Work breakdown

| Wave | Workstream | Owns |
|---|---|---|
| A | **Rows**: `row` (values, rows, schemas, evolution) plus format inference and the JSON/CSV row parsers | `row/`, `format/` (row parsers in new files) |
| A | **SQL front end**: lexer, parser, AST, normalized printer (for fingerprints), and the function catalog with signatures | `sql/` (parser and AST subpackages) |
| B | **Logical plan and compiler**: plan IR, expressions, schema propagation, optimizer, compile to dataflow over Rows, fingerprints | `plan/` (new), plus additions to `internal/dataflow` agreed with core |
| B | **Dynamic Go API (primary)**: the §2.1 API, `stream.Func`, SQL fragments in Go | `stream/` (new files) or a new package |
| B | **SQL binder**: SQL AST → logical plan | `sql/` (binder) |
| B | **Dynamic storage**: schema in the table log, positional rows, `files.Rows` with evolution modes and `_rescued_data` | `table/`, `source/files/` |
| B | **Engine**: fingerprints, schema diff, recompute by difference, breaking-change reports | `engine/` |
| C | **CLI and examples**: `cmd/stream`, a bronze/silver/gold example that runs the user's exact `seq`-column scenario, end-to-end tests | `cmd/`, `examples/`, `e2e/` |
| C | **Benchmarks and review**: §4.7 benchmarks, plus an independent correctness review | `bench/` (read-only elsewhere) |

## 6. Done criteria

- [x] The user's scenario passes end to end with no Go structs, **written once in the Go API and once in SQL, with identical results**. Bronze ingests
      JSON. A new `seq` field appears on day 2. Bronze gains the column.
      `SELECT *` silver gains it with no rewrite of old rows. Explicit-column
      silver writes nothing extra. Editing silver's query recomputes it and
      commits only the difference. Gold updates incrementally.
- [x] Every SQL construct in §4.5 is tested against a from-scratch reference
      evaluation.
- [x] Every evolution mode in §4.3 is tested, including `_rescued_data` and
      widening.
- [x] Exactly-once still holds: the existing crash tests are repeated for
      dynamic pipelines and for recompute by difference.
- [x] The §4.7 benchmarks exist and their results are recorded in this plan.
- [x] `stream run ./examples/medallion` works locally and against fake S3.

Evidence (checked 2026-12-08, `make check` green): `e2e/medallion_test.go`
(`TestMedallionDays` on a local folder and fake S3,
`TestMedallionGoAndSQLAgree`, `TestMedallionRecomputeWritesOnlyTheDifference`,
`TestMedallionRestart`); `equivalence_test.go`; `plan/ref_test.go`
(`TestOperatorsMatchReference`) with `sql/bind/bind_test.go` for the SQL to
plan mapping; `row/schema_test.go`, `format/rows_test.go`,
`source/files/rows_test.go` and `engine/dynamic_test.go` for evolution
modes, `_rescued_data` and widening; `engine/dynamic_test.go`
(`TestDynamicRecomputeCrash`) and `engine/durability_test.go` for crashes;
§4.7 "Measured results" and `bench/`.

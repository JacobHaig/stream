# Dynamic rows, schema evolution and SQL pipelines

- **Date:** 2026-12-07
- **Status:** In progress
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

- [ ] The user's scenario passes end to end with no Go structs, **written once in the Go API and once in SQL, with identical results**. Bronze ingests
      JSON. A new `seq` field appears on day 2. Bronze gains the column.
      `SELECT *` silver gains it with no rewrite of old rows. Explicit-column
      silver writes nothing extra. Editing silver's query recomputes it and
      commits only the difference. Gold updates incrementally.
- [ ] Every SQL construct in §4.5 is tested against a from-scratch reference
      evaluation.
- [ ] Every evolution mode in §4.3 is tested, including `_rescued_data` and
      widening.
- [ ] Exactly-once still holds: the existing crash tests are repeated for
      dynamic pipelines and for recompute by difference.
- [ ] The §4.7 benchmarks exist and their results are recorded in this plan.
- [ ] `stream run ./examples/medallion` works locally and against fake S3.

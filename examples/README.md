# Examples

None of these examples declares a Go struct or a column type, except
`typed`, which shows the optional struct API. Columns are named by strings,
and every schema comes from the data and grows when new fields appear.

| Example | What it shows | Run it |
|---|---|---|
| [`medallion`](medallion/main.go) | Bronze, silver and gold tables over four days: schema evolution, an edited definition, AUTO CDC | `go run ./examples/medallion` |
| [`medallion-sql`](medallion-sql/) | The same pipeline as `.sql` files; the same output | `go run ./examples/medallion-sql` |
| [`local`](local/main.go) | Three pipelines in one engine: a dependency between two of them, and one that runs at the same time | `go run ./examples/local` |
| [`s3`](s3/main.go) | The same three pipelines on S3, MinIO or LocalStack | `go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style` |
| [`typed`](typed/main.go) | The optional API with Go structs | `go run ./examples/typed` |

Each program uses a new temporary folder and prints where it is. Use
`-dir ./demo` to choose the folder (it must be new or empty), and `-v` to see
the engine's event log.

## The medallion example

Page views arrive as JSON files and user changes as CSV files. The pipeline
turns them into tables, from raw to refined:

| Layer | Table | What it holds |
|---|---|---|
| bronze | `page_views_raw` | every page view, as it arrived |
| silver | `page_views` | page views with a user, **every** column (`SELECT *`) |
| silver | `page_views_slim` | page views with a user, three **named** columns |
| | `users` | the latest version of each user (AUTO CDC, SCD type 1) |
| gold | `views_per_day` | the number of views per day |
| gold | `views_per_country` | the number of views per country (views joined with users) |

Where to read it:

| File | What it has |
|---|---|
| [`pageviews/pipeline.go`](pageviews/pipeline.go) | The pipeline in Go, in eight numbered steps. **Start here.** |
| [`medallion-sql/*.sql`](medallion-sql/) | The same pipeline in SQL. [`_edits/silver.sql`](medallion-sql/_edits/silver.sql) is the day 3 edit. |
| [`pageviews/days.go`](pageviews/days.go) | The input files of each day, with what they are meant to show. |
| [`pageviews/walk.go`](pageviews/walk.go) | What happens each day: write the files, define the pipeline, run it once, print what changed. |
| [`pageviews/report.go`](pageviews/report.go) | What is printed. |

### Day by day

**Day 1: the first files arrive.** The engine reads the files and works out
their schema: `user_id int, page string, day string`. Every table is `new`. One
page view has no user: the rule `has_user` drops it from both silver tables,
and the program prints `has_user on page_views: 3 passed, 1 dropped`.

**Day 2: the page view files gain a `seq` field.** Nothing in the pipeline
changes, but the data does:

```
Schema changes:
  source page_views_raw_files: append: add column "seq" int at 3
  table page_views_raw: append: add column "seq" int at 3
  table page_views: append: add column "seq" int at 3

Rows:
  page_views: +3
    + user_id=1 page=/pay day=2026-12-02 seq=1
    ...
  page_views_slim: +3
    + user_id=1 page=/pay day=2026-12-02
    ...
```

- Bronze gains the column, because the file source adds new fields as columns
  (`stream.Evolve(stream.AddNewColumns)`, the default).
- `page_views` selects `*`, so it gains the column too.
- `page_views_slim` names its columns, so it keeps three and gets no `seq`.
- The old rows are **not rewritten**. They read `seq` as `NULL`, which is
  right: their data never had it.
- The engine decides when the pipeline starts, before it reads the day's
  files, and the definitions did not change, so every table starts as
  `unchanged`. The new column arrives with the data, while the files are
  read. Then `page_views_raw` and `page_views` change to `schema_grew`, with
  the reason `column seq added upstream`.

**Day 3: the silver table is edited.** No new files arrive, but `page_views`
now leaves out the `/health` page (in Go, a `Where`; in SQL,
`WHERE page <> '/health'`). The engine compares each table's definition with
the one it stored, and decides:

```
Decisions (what the engine did with each table, and why):
  page_views_raw     unchanged  same definition and schema
  page_views         recompute  definition changed
  page_views_slim    unchanged  same definition and schema
  users              unchanged  same definition and schema
  views_per_day      recompute  an input changed (page_views)
  views_per_country  recompute  an input changed (page_views)

Rows:
  page_views: -2 (recomputed: 4 rows, only the difference was written)
    - user_id=3 page=/health day=2026-12-01 seq=NULL
    - user_id=3 page=/health day=2026-12-02 seq=3
  views_per_day: +2 -2 (recomputed: 2 rows, only the difference was written)
    - day=2026-12-01 views=3
    - day=2026-12-02 views=3
    + day=2026-12-01 views=2
    + day=2026-12-02 views=2
  views_per_country: -1 (recomputed: 2 rows, only the difference was written)
    - country=us views=2
```

"Recompute by difference" means that the engine computes the table again from
its inputs, compares the result with what is stored, and writes only the rows
that differ. `page_views` has 4 rows after the edit, but only the 2 removed
rows are written. The gold tables follow in the same way. The unchanged
tables write nothing.

**Day 4: a normal day.** New files are read incrementally. The new `/health`
view goes to bronze and to `page_views_slim`, but not to `page_views` (the
edit stays). Bob is deleted, so his views no longer count for `de`.

### What the decisions mean

| Decision | When | What happens |
|---|---|---|
| `new` | the table has never been written | it is built from the data |
| `unchanged` | same definition and schema | only new data is processed |
| `schema_grew` | an input gained columns that a `*` selects | the column is added; stored rows read it as NULL |
| `recompute` | the definition changed, an input was recomputed, or a column widened (int to double) | recompute by difference: only rows that differ are written |
| `new_data_only` | the definition changed, and the table has `refresh_policy = 'new_data_only'` | stored rows are kept; the new definition applies to new data |
| `breaking` | a column was dropped, renamed or narrowed | the run stops and asks for a full refresh |

### The SQL version

`go run ./examples/medallion-sql` runs the same four days from the `.sql` files
and prints the same output. It copies the `.sql` files into the data folder,
and on day 3 it replaces `silver.sql` with `_edits/silver.sql`, as if you had
edited the file.

The `.sql` files name the landing folders with relative paths
(`read_files('landing/page_views/', ...)`), so the data folder is a complete
project for the `stream` command line tool:

```
<folder>/bronze.sql, silver.sql, users.sql, gold.sql   the pipeline
<folder>/landing/page_views/, landing/users/           the input files
<folder>/_lake/<table>                                 the tables
<folder>/_lake/_checkpoints/                           the engine's progress
```

After the example, you can keep going with the command line tool. It
continues from the same checkpoints:

```sh
go build -o stream ./cmd/stream
./stream show views_per_country --dir <folder>
echo '{"user_id":3,"page":"/home","day":"2026-12-05","seq":6}' > <folder>/landing/page_views/day5.jsonl
./stream run --once <folder>      # reads only day5.jsonl
```

## The three-pipeline example (`local` and `s3`)

Orders arrive as JSON files, and customer changes as CSV files (created, moved
to another region, deleted). Three pipelines run in one engine. They are in
[`sales/pipelines.go`](sales/pipelines.go); the input is in
[`sales/data.go`](sales/data.go), and the steps are in
[`sales/walkthrough.go`](sales/walkthrough.go).

**Pipeline 1, `ingest`,** reads the files and stores three tables:

1. `orders`, a streaming table. The rule `amount_is_positive` (`amount > 0`)
   drops bad orders.
2. `customers`, AUTO CDC SCD type 1: the newest version of each customer.
   `Keys("id")` says which changes are about the same customer,
   `SequenceBy("seq")` which change is newer, and `DeleteWhen("op = 'delete'")`
   which changes delete the customer. `Except("op", "seq")` leaves those
   columns out. A change that arrives out of order is ignored when a newer one
   is already stored.
3. `customer_history`, the same with `SCD2()`: every version, with the
   columns `__START_AT` and `__END_AT`. A late change is put in its place in
   the history.

**Pipeline 2, `analytics`,** reads the tables of `ingest` with `ReadTable`.
Because of that, the engine runs it after `ingest`, without being told. It
stores four materialized views:

1. `spend_per_customer`: `GroupBy("customer_id")` with `Sum("amount")`.
2. `revenue_per_region`: orders `Join` customers on `customer_id = id`, then
   the sum per region.
3. `customers_without_orders`: customers with no order (`stream.Anti`).
4. `orders_per_region`: a left join (`stream.Left`) keeps orders without a
   customer; `coalesce(region, 'unknown')` names their region.

**Pipeline 3, `audit`,** reads the order files itself. It depends on no other
pipeline, so the engine runs it **at the same time** as `ingest`. It keeps
orders of 100 or more, and counts them per customer.

The program writes the first batch, runs the pipelines and prints every table.
Then it writes the second batch, runs again with a new engine (as if the
program had restarted), and prints what changed:

```
== 5. Run the pipelines again ==

  pipeline   state      epochs  changes written  waited for
  ingest     completed  1       9                -
  analytics  completed  1       7                ingest
  audit      completed  1       2                -
  rule amount_is_positive on ingest.orders: 1 passed, 1 dropped

== 6. What the second run changed (+ added, - removed) ==

ingest.customers
    - id=3 name=Cy region=apac
    + id=3 name=Cy region=us
    + id=5 name=Eve region=apac
analytics.revenue_per_region
    - region=us revenue=80
    + region=us revenue=230
```

### Run the S3 example with MinIO

1. Start MinIO:

   ```sh
   docker run --rm -p 9000:9000 -p 9001:9001 \
     -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
     minio/minio server /data --console-address :9001
   ```

2. Create a bucket named `demo` in the console at <http://localhost:9001>
   (user `minioadmin`, password `minioadmin`), or with the MinIO client:
   `mc alias set local http://localhost:9000 minioadmin minioadmin && mc mb local/demo`.

3. Run the example. The credentials come from the standard AWS variables:

   ```sh
   export AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin
   go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style
   ```

Each run uses a new folder in the bucket (`stream-example/run-<time>`), or the
one you give with `-prefix`. For Amazon S3, leave out `-endpoint` and
`-path-style` and give the region: `-region eu-west-1`. For LocalStack, use
`-endpoint http://localhost:4566 -path-style`.

| Flag | Default | Meaning |
|---|---|---|
| `-bucket` | `$STREAM_S3_BUCKET` | The bucket. It must exist. |
| `-prefix` | `stream-example/run-<time>` | The folder in the bucket. |
| `-endpoint` | Amazon S3, or `$AWS_ENDPOINT_URL_S3` | The S3 service URL. |
| `-region` | `$AWS_REGION`, or `us-east-1` | The region. |
| `-path-style` | off | Put the bucket in the URL path. MinIO and LocalStack need it. |
| `-v` | off | Print the engine's event log. |

## The typed example

[`typed/main.go`](typed/main.go) is a small pipeline written with Go structs
(package `typed`): an `Order` struct, a streaming table with a rule, and the
spend per customer. Use this API when you want the compiler to check row
types. You do not need it otherwise.

## Tests

- `go test ./examples/...` runs every program (the S3 one against a fake S3
  server in the test process).
- `go test -race ./e2e/...` runs the pipelines end to end and compares every
  table with rows worked out by hand
  ([`e2e/sales_expected_test.go`](../e2e/sales_expected_test.go),
  [`e2e/medallion_expected_test.go`](../e2e/medallion_expected_test.go)):
  - the three pipelines, on a local folder and on a fake S3 server: two
    batches; a second run reads only the new files; a restart with no new
    files writes nothing; a full refresh gives the same tables;
  - the medallion days, on a local folder and on a fake S3 server, with the
    expected decision of every table on every day;
  - day 3 writes only the two rows that differ;
  - the Go and the SQL versions give the same tables after every day.

# Examples

Two runnable programs show the same three pipelines on two kinds of storage:

| Example | Storage | Run it |
|---|---|---|
| [`local`](local/main.go) | a folder on your disk | `go run ./examples/local` |
| [`s3`](s3/main.go) | Amazon S3, MinIO, LocalStack, or another S3-compatible store | `go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style` |

Both programs are short. The shared code is in [`sales/`](sales/):

| File | What it has |
|---|---|
| [`rows.go`](sales/rows.go) | The row types: `Order`, `CustomerChange` (an event) and `Customer` (what the customers tables store). |
| [`rules.go`](sales/rules.go) | The small functions the pipelines use, such as `amountIsPositive`, `orderCustomer` and `customerDetails`. |
| [`pipelines.go`](sales/pipelines.go) | The three pipelines: `Ingest`, `Analytics` and `Audit`. **Start here.** |
| [`data.go`](sales/data.go) | The sample input files (two batches). |
| [`engine.go`](sales/engine.go) | `NewEngine`: puts the three pipelines in one engine. |
| [`walkthrough.go`](sales/walkthrough.go) | The steps both programs take. |
| [`report.go`](sales/report.go) | Printing tables, changes, the engine status and the rule counts. |
| [`locations.go`](sales/locations.go) | Where the files, tables and checkpoints go. |

## Run the local example

```sh
go run ./examples/local              # uses a new temporary folder and prints its path
go run ./examples/local -dir ./demo  # uses ./demo; it must be new or empty
go run ./examples/local -v           # also prints the engine's event log to stderr
```

The folder keeps everything after the program ends, so you can look at it:

```
<folder>/landing/orders/batch-1.jsonl      the input files
<folder>/landing/customers/batch-1.csv
<folder>/lake/ingest/orders/_log/...       each table: a commit log ...
<folder>/lake/ingest/orders/data/...       ... and data files
<folder>/checkpoints/ingest/...            what each pipeline has done
```

## Run the S3 example with MinIO

1. Start MinIO:

   ```sh
   docker run --rm -p 9000:9000 -p 9001:9001 \
     -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
     minio/minio server /data --console-address :9001
   ```

2. Create a bucket named `demo`. Open the console at <http://localhost:9001>
   (user `minioadmin`, password `minioadmin`), or use the MinIO client:
   `mc alias set local http://localhost:9000 minioadmin minioadmin && mc mb local/demo`.

3. Run the example. The credentials come from the standard AWS variables:

   ```sh
   export AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin
   go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style
   ```

Each run uses a new folder in the bucket (`stream-example/run-<time>`), or the
one you give with `-prefix`.

For Amazon S3, leave out `-endpoint` and `-path-style` and give the region:
`go run ./examples/s3 -bucket my-bucket -region eu-west-1`. For LocalStack, use
`-endpoint http://localhost:4566 -path-style`.

| Flag | Default | Meaning |
|---|---|---|
| `-bucket` | `$STREAM_S3_BUCKET` | The bucket. It must exist. |
| `-prefix` | `stream-example/run-<time>` | The folder in the bucket. |
| `-endpoint` | Amazon S3, or `$AWS_ENDPOINT_URL_S3` | The S3 service URL. |
| `-region` | `$AWS_REGION`, or `us-east-1` | The region. |
| `-path-style` | off | Put the bucket in the URL path. MinIO and LocalStack need it. |
| `-v` | off | Print the engine's event log. |

## What the example does, step by step

The story is a small shop. Orders arrive as JSON Lines files. Changes to
customers arrive as CSV files: a customer is created, moves to another region,
or is deleted.

### The input

The **first batch** ([`data.go`](sales/data.go)) has five orders and seven
customer changes:

- Order 104 is from customer 9, who does not exist.
- Order 105 has a negative amount. It breaks a rule, so it is dropped.
- Customer Bo changes region three times (seq 1, 2 and 3), but the seq 2
  change arrives last: it is **out of order**.
- Customer Di is **deleted**.

The **second batch** has two orders and three customer changes:

- Order 106 is the first order of customer Cy. Order 107 has amount 0 and is
  dropped.
- A **late** change for Ada (seq 1) arrives after her seq 2 change.
- Cy moves from `apac` to `us`. A new customer, Eve, has no orders.

### Pipeline 1: `ingest`

[`Ingest`](sales/pipelines.go) reads the files and stores three tables.

1. **Read the order files.** `files.Source` lists the folder and reads each
   new file once. Its name, `order_files`, is how the checkpoints remember
   which files were read; keep it the same if the folder moves.
2. **`orders`: a streaming table.** Every new order is appended once. The
   expectation `amount_is_positive` is a rule. With `stream.Drop`, an order
   that breaks it is left out. The engine counts the dropped orders, and the
   example prints the count after each run.
3. **Read the customer change files** (CSV).
4. **`customers`: AUTO CDC, SCD type 1** (`AutoCDCAs`). One row per
   customer: the newest version only. `Key` says which changes are about the
   same customer. `SequenceBy` says which change is newer. `DeleteWhen` says
   which changes delete the customer. `customerDetails` says what to store:
   the customer without the `seq` and `op` columns. A change that is older
   than the stored one is ignored, so Bo's out-of-order seq 2 change does not
   overwrite seq 3.
5. **`customer_history`: AUTO CDC, SCD type 2** (`AutoCDCHistoryAs`). Every
   version of every customer, each valid from one seq to the next. A late
   change is put in its place in the history, so Bo's seq 2 version sits
   between seq 1 and seq 3.

### Pipeline 2: `analytics`

[`Analytics`](sales/pipelines.go) reads two tables of `ingest` with
`table.Source`. Because of this, the engine runs it after `ingest`, without
being told. It stores four **materialized views**. A materialized view stores
the result of a query and keeps it up to date when its input changes.

1. **Read `ingest.orders`** and **`ingest.customers`.** `table.Source` reads a
   table's changes, so a second run reads only what is new. The table's
   location comes from `Locations.Table`, which uses `stream.TableLocation`:
   the same rule `stream.Storage` uses to place the tables of `ingest`.
2. **`spend_per_customer`:** group the orders by customer, then sum the
   amounts.
3. **`revenue_per_region`:** join each order with its customer (`stream.Join`),
   group by the customer's region, then sum. An order whose customer does not
   exist has no match, so it is not counted.
4. **`customers_without_orders`:** keep the customers that match no order
   (`AntiJoin`).
5. **`orders_per_region`:** a left join (`stream.LeftJoin`) keeps every order,
   also those without a customer. Group by region (`unknown` when there is no
   customer), then count.

### Pipeline 3: `audit`

[`Audit`](sales/pipelines.go) reads the order files itself. It does not
depend on another pipeline, so the engine runs it **at the same time** as
`ingest`.

1. **Read the order files.** Each pipeline keeps track of its own progress.
2. **`large_orders`:** keep orders of 100 or more (`Filter`), and append them
   to a streaming table.
3. **`large_orders_per_customer`:** count the large orders of each customer.

### The run

[`Walkthrough`](sales/walkthrough.go) does this:

1. Write the first batch of files.
2. Run the three pipelines with `engine.Triggered()`: each one processes the
   files that are there now, then stops.
3. Print every table.
4. Write the second batch of files.
5. Run the pipelines again with a new engine, as if the program had been
   restarted. The checkpoints say which files were already read, so only the
   new files are read.
6. Print what changed in each table: `+` for an added row and `-` for a
   removed row. An update is one of each.

Part of the output:

```
== 2. Run the pipelines ==

  pipeline   state      epochs  changes written  waited for
  ingest     completed  1       13               -
  analytics  completed  1       9                ingest
  audit      completed  1       2                -
  rule amount_is_positive on ingest.orders: 4 passed, 1 dropped

== 3. The tables after the first run ==

ingest.customers (3 rows)
    customer 1 Ada, region eu
    customer 2 Bo, region us
    customer 3 Cy, region apac
ingest.customer_history (6 rows)
    customer 1 Ada, region eu: from seq 2, current
    customer 2 Bo, region apac: from seq 2 to seq 3
    customer 2 Bo, region us: from seq 1 to seq 2
    customer 2 Bo, region us: from seq 3, current
    customer 3 Cy, region apac: from seq 1, current
    customer 4 Di, region eu: from seq 1 to seq 2
...

== 6. What the second run changed (+ added, - removed) ==

ingest.orders
    + order 106: customer 3, amount 150
ingest.customers
    - customer 3 Cy, region apac
    + customer 3 Cy, region us
    + customer 5 Eve, region apac
...
analytics.revenue_per_region
    - region us: revenue 80
    + region us: revenue 230
analytics.customers_without_orders
    - customer 3 Cy, region apac
    + customer 5 Eve, region apac
```

## Tests

- `go test ./examples/...` runs both programs (the S3 one against a fake S3
  server in the test process).
- `go test -race ./e2e/...` runs the pipelines end to end, on a local folder
  and on a fake S3 server, and compares every table with results worked out
  by hand ([`e2e/expected_test.go`](../e2e/expected_test.go)). It also checks
  that a second run reads only new files, that a restart with no new files
  changes nothing, that a full refresh gives the same tables, and the rule
  counts in the engine status.

# go-medallion

A full medallion pipeline in Go, with the DataFrame API: bronze tables from
JSON and CSV files, silver tables with rules and AUTO CDC, and gold
materialized views with an aggregate and a join. The program writes the
input, runs the pipeline once, and prints the rule counts and every table.

[`sql-medallion`](../sql-medallion/) is the same pipeline in SQL. The input
is the same, and the two programs print the same tables.

```sh
go run ./examples/go-medallion              # from the repo root
go run .                                    # from this folder
go run ./examples/go-medallion -keep        # keep that folder and say where it is
go run ./examples/go-medallion -dir ./demo  # choose the folder (new or empty)
```

## The tables

| Layer | Table | What it holds |
|---|---|---|
| bronze | `orders_raw` | every order, as it arrived (JSON) |
| bronze | `customer_changes` | every customer change, as it arrived (CSV) |
| silver | `orders` | the orders, checked by two rules |
| silver | `customers` | the latest version of each customer (AUTO CDC, SCD type 1) |
| gold | `spend_per_customer` | total and number of orders per customer (an aggregate) |
| gold | `revenue_per_region` | total per region (orders joined with customers) |

## What it shows

- **Rules (expectations).** `stream.Expect(name, condition, policy)` on a
  table. `stream.Drop` counts the rows that fail and drops them
  (`amount_is_positive` drops order 105). `stream.Warn` counts them and
  keeps them (`has_customer` keeps order 104). The counts are in the
  engine's status (`pipelineEngine.Status()`).
- **AUTO CDC.** `pipeline.AutoCDC` applies change rows to one row per key:
  `stream.Keys("id")`, `stream.SequenceBy("seq")` (which change is newer),
  `stream.DeleteWhen("op = 'delete'")` and `stream.Except("op", "seq")`.
  Bo moved from `us` to `apac`, so only his newest row is kept. Cy was
  deleted, so she is gone.
- **Join.** `orders.Join(customers, "customer_id = id")` is an inner join:
  order 104 has no customer and Cy was deleted, so neither order is in
  `revenue_per_region`.

# go-many-tables

Three tables in a chain, written in Go: bronze keeps the raw orders, silver
cleans them, and gold keeps totals. Each table reads the one before it. The
program writes the input, runs the pipeline once, and prints every table.

```sh
go run ./examples/go-many-tables              # from the repo root
go run .                                      # from this folder
go run ./examples/go-many-tables -keep        # keep that folder and say where it is
go run ./examples/go-many-tables -dir ./demo  # choose the folder (new or empty)
```

## What it shows

- `pipeline.StreamingTable` returns a DataFrame, so the next table can
  read it:
  `silver := pipeline.StreamingTable("orders", raw.Where(...))`.
- The expression API builds conditions and columns in Go:
  - `stream.Col("amount").Gt(0)` is `amount > 0`;
  - `stream.When(amount.Ge(100), "large").Else("small").As("size")` is
    `CASE WHEN amount >= 100 THEN 'large' ELSE 'small' END AS size`.

  A Go value given to these methods, such as `0` or `"large"`, is a
  constant.
- `GroupBy(...).Agg(stream.Sum("amount").As("revenue"), stream.Count().As("orders"))`
  and `GroupBy("size").Count()` are aggregates, kept in materialized views.
- The engine works out the order of the tables from what they read.

| Table | Layer | What it holds |
|---|---|---|
| `orders_raw` | bronze | every order, as it arrived |
| `orders` | silver | orders with a positive amount, with a `size` column |
| `revenue_per_customer` | gold | the revenue and number of orders of each customer |
| `orders_per_size` | gold | the number of large and small orders |

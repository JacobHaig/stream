# run-definition-change

Edit a table's query between two runs. The engine notices, computes the
table again from its inputs, and writes only the rows that differ from what
is stored: "recompute by difference".

```sh
go run ./examples/run-definition-change              # from the repo root
go run .                                             # from this folder
go run ./examples/run-definition-change -keep        # keep that folder and say where it is
go run ./examples/run-definition-change -dir ./demo  # choose the folder (new or empty)
```

## What it does

The pipeline has four tables:

| Table | What it holds |
|---|---|
| `orders` | every order (a streaming table) |
| `big_orders` | the orders with a large amount |
| `big_orders_kept` | the same query, with `stream.RefreshPolicy(stream.RefreshNewDataOnly)` |
| `big_order_count` | the number of big orders (a materialized view over `big_orders`) |

1. **Run 1.** A big order is 50 or more. Every table is `new`.
2. **Run 2.** The query is edited: a big order is now 100 or more. No new
   file arrives. The engine compares each definition with the stored one:

   ```
   Decisions:
     orders           unchanged      same definition and schema
     big_orders       recompute      definition changed
     big_orders_kept  new_data_only  definition changed; refresh_policy = new_data_only: ...
     big_order_count  recompute      an input changed (big_orders)
   ```

   `big_orders` is computed again. Its new contents have one row (the order
   of 120), and that row is already stored, so only the two removed orders
   are written. `big_orders_kept` keeps its stored rows.
3. **Run 3.** A new file arrives. Both big order tables use the new query
   for it: the order of 150 goes in, the order of 70 does not.

## What it shows

- Each run compares every table's definition with the one it stored, and
  prints its decision with `engine.Status`.
- A recompute writes only the difference. The `epoch_committed` events say
  how many rows a recompute produced (`RowsComputed`) and how many it wrote
  (`Rows`); the program collects them with `engine.OnEvent`.
- `refresh_policy = new_data_only` keeps what is stored and applies the new
  query to new data only.
- A table that reads a recomputed table is recomputed too.

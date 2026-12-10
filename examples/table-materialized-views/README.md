# table-materialized-views

Materialized views with aggregates and joins, kept up to date
incrementally. The program runs once and prints every view, then adds two
orders, runs again, and prints only what changed.

```sh
go run ./examples/table-materialized-views              # from the repo root
go run .                                                # from this folder
go run ./examples/table-materialized-views -keep        # keep that folder and say where it is
go run ./examples/table-materialized-views -dir ./demo  # choose the folder (new or empty)
```

## What it shows

A materialized view always equals the result of its query. When its input
changes, the engine applies only the change: it does not read every order
again.

| View | Query |
|---|---|
| `order_stats` | `GroupBy()` (one group) with `Count`, `CountDistinct`, `Sum`, `Avg`, `Min`, `Max` |
| `spend_per_customer` | `GroupBy("customer_id")` with `Count` and `Sum` |
| `revenue_per_region` | inner `Join` of orders and customers, then `Sum` per region |
| `orders_per_region` | `Join(..., stream.Left)` keeps orders with no customer; `coalesce(region, 'unknown')` names their region |
| `customers_without_orders` | `Join(..., stream.Anti)`: the customers that match no order |

After the second run, a group that changed shows its old row removed (`-`)
and its new row added (`+`). Customer 2 had no new order, so its row is
not touched. Cy placed her first order, so she leaves
`customers_without_orders`.

# sql-medallion

A full medallion pipeline in SQL, from raw files to reports. The program
runs it once and prints every table.

```sh
go run ./examples/sql-medallion              # from the repo root
go run .                                     # from this folder
go run ./examples/sql-medallion -keep        # keep that folder and say where it is
go run ./examples/sql-medallion -dir ./demo  # choose the folder (new or empty)
```

[`go-medallion`](../go-medallion/) is the same pipeline, over the same
data, written in Go.

## The tables

| Layer | Table | File | What it holds |
|---|---|---|---|
| bronze | `orders_raw` | [`bronze.sql`](bronze.sql) | every order, from JSON files |
| bronze | `customer_changes` | [`bronze.sql`](bronze.sql) | every customer change, from CSV files |
| silver | `orders` | [`silver.sql`](silver.sql) | the orders, checked by two rules |
| silver | `customers` | [`customers.sql`](customers.sql) | the latest version of each customer (AUTO CDC, SCD type 1) |
| gold | `spend_per_customer` | [`gold.sql`](gold.sql) | total and number of orders per customer (an aggregate) |
| gold | `revenue_per_region` | [`gold.sql`](gold.sql) | total per region (orders joined with customers) |

## The data

[`landing/orders/1.jsonl`](landing/orders/1.jsonl):

```json
{"order_id":101,"customer_id":1,"amount":120}
{"order_id":102,"customer_id":2,"amount":80}
{"order_id":103,"customer_id":1,"amount":30}
{"order_id":104,"customer_id":null,"amount":50}
{"order_id":105,"customer_id":2,"amount":-10}
{"order_id":106,"customer_id":3,"amount":40}
```

[`landing/customers/1.csv`](landing/customers/1.csv):

```csv
id,name,region,seq,op
1,Ada,eu,1,upsert
2,Bo,us,1,upsert
3,Cy,apac,1,upsert
2,Bo,apac,2,upsert
3,Cy,apac,2,delete
```

## What it shows

- **Rules.** `amount_is_positive` has `ON VIOLATION DROP ROW`: order 105
  (amount -10) is dropped. `has_customer` has no `ON VIOLATION` clause, so
  it only counts: order 104 (no customer) is kept, and counted as failed.
- **AUTO CDC.** `customers` applies the changes in `seq` order: Bo moves
  from `us` to `apac`, and Cy is deleted. `op` and `seq` are not stored.
- **Aggregate.** `spend_per_customer` groups the orders by customer. Order
  104 forms its own group, with `customer_id=NULL`.
- **Join.** `revenue_per_region` joins orders with customers. Order 104 has
  no customer, and Cy (order 106) was deleted, so neither is counted. Bo's
  order counts for `apac`, his region now.

The project folder works with the `stream` command too:
`go run ./cmd/stream run --once <project folder>`.

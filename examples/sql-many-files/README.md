# sql-many-files

One pipeline written in three `.sql` files, one per layer. Each file reads
the tables of the one before it by name. The program runs the pipeline once
and prints every table.

```sh
go run ./examples/sql-many-files              # from the repo root
go run .                                      # from this folder
go run ./examples/sql-many-files -keep        # keep that folder and say where it is
go run ./examples/sql-many-files -dir ./demo  # choose the folder (new or empty)
```

## Files

- [`bronze.sql`](bronze.sql): `orders_raw`, every order as it arrived.
- [`silver.sql`](silver.sql): `orders`, the orders with an amount above
  zero. The rule `amount_is_positive` drops the others and counts them.
- [`gold.sql`](gold.sql): `spend_per_customer`, a materialized view with the
  total and the number of orders of each customer.
- [`landing/orders/1.jsonl`](landing/orders/1.jsonl): the input, four
  orders. Order 104 has a negative amount.
- [`main.go`](main.go): copies the files into a new project folder, loads
  every `.sql` file as one pipeline, runs it once, and prints the tables.

## What it shows

- `pipeline.LoadSQLDir(dir)` adds every `.sql` file of a folder to one pipeline.
  The files may come in any order: a table reads another by name, and the
  pipeline works out the order from the names.
- `STREAM(orders_raw)` reads a streaming table of the same pipeline as a
  stream: each run reads only its new rows.
- `CONSTRAINT ... EXPECT (...) ON VIOLATION DROP ROW` is a rule. The
  engine's status counts the rows it passed and dropped.
- The gold table reads `orders` without `STREAM`: a materialized view
  always equals the result of its query.

The project folder works with the `stream` command too:
`go run ./cmd/stream run --once <project folder>`.

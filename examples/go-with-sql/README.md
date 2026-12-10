# go-with-sql

A Go pipeline that uses SQL where SQL is shorter: SQL fragments in Go
methods, and whole queries with `pipeline.SQL`. Go and SQL build the same
plan, so they mix freely. The program writes the input, runs the pipeline
once, and prints every table.

```sh
go run ./examples/go-with-sql              # from the repo root
go run .                                   # from this folder
go run ./examples/go-with-sql -keep        # keep that folder and say where it is
go run ./examples/go-with-sql -dir ./demo  # choose the folder (new or empty)
```

## What it shows

- **SQL fragments.** Where a whole condition or expression is expected, a
  string is SQL text:

  ```go
  raw.Where("customer_id IS NOT NULL AND amount > 0").
      SelectExpr("order_id", "customer_id", "lower(country) AS country", "amount").
      WithColumn("large", "amount >= 100")
  ```

  Where a column is expected (`Select`, `GroupBy`, `Sum`, ...), a string is
  a column name.
- **Whole queries.** `pipeline.SQL(name, query)` returns a DataFrame. The
  query reads the pipeline's tables by name: `FROM orders` reads the
  `orders` table defined in Go.
- **Both ways.** `perCountry.Where(stream.Col("revenue").Gt(200))` uses a
  Go method on the result of a SQL query.

| Table | What it holds |
|---|---|
| `orders` | orders with a customer and a positive amount, country in lower case, and a `large` flag |
| `revenue_per_country` | the revenue and number of orders of each country (from `pipeline.SQL`) |
| `big_countries` | the countries with a revenue above 200 |

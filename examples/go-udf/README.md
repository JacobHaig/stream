# go-udf

Go functions inside a pipeline (user functions). One is called from Go,
the other is registered by name and called from SQL text. The program
writes the input, runs the pipeline once, and prints every table.

```sh
go run ./examples/go-udf              # from the repo root
go run .                              # from this folder
go run ./examples/go-udf -keep        # keep that folder and say where it is
go run ./examples/go-udf -dir ./demo  # choose the folder (new or empty)
```

## What it shows

- **Wrap a Go function.** `stream.Func1("normalize_country", normalizeCountry)`
  and `stream.Func2("is_vip", isVIP)` wrap plain Go functions. Their
  argument and result types are checked when the program is compiled.
  `stream.Func` takes a function of any of these shapes and checks the types
  when the pipeline is built.
- **Call it from Go.** `normalize.Call(stream.Col("country"))` is an
  expression, used here in `WithColumn` to replace the country column.
- **Call it from SQL.** `pipeline.Register(vip)` makes `is_vip` callable
  by name in SQL text: `spend.Where("is_vip(country, spent)")`. The same
  works in `pipeline.SQL` queries and in `.sql` files loaded into the
  pipeline.
- **Rules for user functions.** A function must be pure: the same arguments
  always give the same result, because an update takes back an old row by
  calling the function on it again. It must also be safe to call from
  several goroutines at once.

| Table | What it holds |
|---|---|
| `orders` | the orders, with the country cleaned by `normalize_country` |
| `spend_per_customer` | what each customer spent, per country |
| `vips` | the customers that `is_vip` accepts: 150 or more, 200 or more in DE |

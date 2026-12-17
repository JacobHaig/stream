# go-typed

The optional typed API (package `typed`): rows are Go structs, and the
compiler checks the row types. The main API (package `stream`) needs no
structs at all. Use this one only when you want that check.

```sh
go run ./examples/go-typed              # from the repo root
go run .                                # from this folder
go run ./examples/go-typed -keep        # keep that folder and say where it is
go run ./examples/go-typed -dir ./demo  # choose the folder (new or empty)
```

## What it shows

- `type Order struct { ... }` with `json` tags is the row type of the input.
  `files.Source(name, folder, format.JSONLines[Order]())` reads the files as
  `Order` values.
- `typed.NewPipeline` and `pipeline.Read(source)` give a stream of
  `Order`. Rules, keys and sums are Go functions on `Order`, such as
  `func amountIsPositive(order Order) bool`.
- `valid.GroupBy(orderCustomer).Sum(orderAmount)` gives a stream of
  `typed.KV[int64, int64]`: a customer and the sum of their orders.
- The engine runs a typed pipeline as it runs the others.
- `table.ReadTyped[Order]` returns each distinct `Order` with its number of copies.

The input has four orders. The order with a negative amount is dropped by
the rule `amount_is_positive`.

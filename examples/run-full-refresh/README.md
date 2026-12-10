# run-full-refresh

A full refresh drops a pipeline's tables and checkpoints, and builds
everything again from the beginning of its input. This example needs one
because of a breaking edit: a renamed column.

```sh
go run ./examples/run-full-refresh              # from the repo root
go run .                                        # from this folder
go run ./examples/run-full-refresh -keep        # keep that folder and say where it is
go run ./examples/run-full-refresh -dir ./demo  # choose the folder (new or empty)
```

## What it does

1. **Run 1.** `spend_per_customer` sums the orders of each customer in a
   column named `spent`.
2. **Run 2.** The query is edited to name the column `total`. The stored
   rows have a column `spent`, and the engine does not rename stored data.
   A dropped, renamed or narrower column is a breaking change, so the run
   writes nothing and stops:

   ```
   pipeline shop: full refresh needed: table spend_per_customer: breaking: rename column "spent" to "total" at 1
   ```

3. **Run 3.** The same pipeline, added with `engine.FullRefresh()`. Every
   table is decided `full_refresh`: it is dropped and built again from every
   input file, and now has the column `total`.

## What it shows

- Which edits the engine applies by itself (new columns, edited queries:
  see `run-definition-change`) and which need a full refresh.
- `engine.FullRefresh()` as a pipeline option of `Engine.Add`. A full
  refresh also refreshes every pipeline of the engine that reads this one.
- The input files must still be there: a full refresh reads them again.

With the `stream` command, the same is `stream run --full-refresh all DIR`,
or the full refresh button of the dashboard.

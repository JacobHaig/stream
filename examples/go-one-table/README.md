# go-one-table

The smallest Go pipeline: one streaming table over JSON files. The program
writes the input, runs the pipeline once, and prints the table.

```sh
go run ./examples/go-one-table              # from the repo root
go run .                                    # from this folder
go run ./examples/go-one-table -keep        # keep that folder and say where it is
go run ./examples/go-one-table -dir ./demo  # choose the folder (new or empty)
```

## What it shows

- `stream.NewPipeline("shop", stream.Storage(lake))` makes a pipeline whose
  tables are stored under `lake`.
- `pipeline.ReadFiles(name, folder, stream.JSON)` reads every file in the
  folder.
  There is no Go struct and no declared column: the schema comes from the
  data. `name` keys the source's progress in the checkpoints.
- `pipeline.StreamingTable("orders", ...)` appends each new row once.
- `engine.New` with `engine.Triggered()` runs the pipeline over the files
  that are there, then stops.
- `stream.ReadSnapshot` reads the table back, and `Lines` prints its rows.

The data folder holds `landing/` (the input), `lake/<table>` (the tables)
and `lake/_checkpoints/` (what the engine has done so far).

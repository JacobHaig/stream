# table-append-flow

Two sources appended into one streaming table: web orders that arrive as
JSON files, and shop orders that arrive as CSV files. The program writes
one file of each, runs once, and prints the table.

```sh
go run ./examples/table-append-flow              # from the repo root
go run .                                         # from this folder
go run ./examples/table-append-flow -keep        # keep that folder and say where it is
go run ./examples/table-append-flow -dir ./demo  # choose the folder (new or empty)
```

## What it shows

```go
web := pipeline.ReadFiles("web_order_files", webFolder, stream.JSON).WithColumn("channel", "'web'")
pipeline.StreamingTable("orders", web)       // the first flow defines the table

shop := pipeline.ReadFiles("shop_order_files", shopFolder, stream.CSV).WithColumn("channel", "'shop'")
pipeline.AppendFlow("orders", shop)          // the second flow appends to it
```

- Each flow reads its own files and keeps its own progress, so a new file
  in either folder is read once.
- `WithColumn("channel", "'web'")` adds a constant column, so each row says
  where it came from. A flow's columns are matched to the table's by name.
- In SQL, the second flow is
  `CREATE FLOW shop_orders AS INSERT INTO orders BY NAME SELECT ...`.

Use this to merge sources of the same rows, or to backfill a table from a
second folder, without a union in one query.

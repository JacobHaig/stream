# sql-one-file

The smallest SQL pipeline: one `.sql` file that defines one streaming table
over JSON files. The program runs it once and prints the table.

```sh
go run ./examples/sql-one-file              # from the repo root
go run .                                    # from this folder
go run ./examples/sql-one-file -keep        # keep that folder and say where it is
go run ./examples/sql-one-file -dir ./demo  # choose the folder (new or empty)
```

## Files

- [`orders.sql`](orders.sql): the pipeline.
- [`landing/orders/1.jsonl`](landing/orders/1.jsonl): the input, three orders.
- [`main.go`](main.go): copies both into a new project folder, runs the
  pipeline once, and prints the table.

## What it shows

- `read_files('landing/orders/', format => 'json')` reads every file in the
  folder. The schema comes from the data: no column is declared.
- `CREATE OR REFRESH STREAMING TABLE` appends each new row once.
- The path in the SQL is relative to the project folder, as with the
  `stream` command. After the example, the folder is a project the command
  can keep using:

  ```sh
  go run ./cmd/stream show orders --dir <project folder>
  go run ./cmd/stream run --once <project folder>   # reads only new files
  ```

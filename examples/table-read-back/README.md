# table-read-back

Read a stored table back from any Go program: its rows, its schema, a
preview, its version history, its schema history and its change feed. The
program first builds a small table in two runs, so there is some history
to read.

```sh
go run ./examples/table-read-back              # from the repo root
go run .                                       # from this folder
go run ./examples/table-read-back -keep        # keep that folder and say where it is
go run ./examples/table-read-back -dir ./demo  # choose the folder (new or empty)
```

## What it shows

Each function takes only the table's location (a folder or an `s3://`
URL), so any program can read a table, not only the pipeline that writes
it.

| Call | What it returns |
|---|---|
| `stream.ReadSnapshot(ctx, loc)` | the rows and schema now; `Lines()` prints them |
| `table.Read(ctx, loc, table.Limit(n))` | the first `n` rows, the total, and the version they were read at |
| `table.Log(ctx, loc)` | one commit per version: rows added and removed, rows in all, the pipeline and epoch that wrote it |
| `table.SchemaHistory(ctx, loc)` | each schema, the version it started at, and how it changed |
| `table.Rows(name, loc)` | the change feed: `Latest` gives an offset, `Read(from, to)` the changes in between |

The change feed is what another pipeline reads with `p.ReadTable(loc)`.
The example remembers the feed's offset after the first run, and later
reads only what the second run changed: Bo's update, as one row removed
and one row added.

The `stream` command prints the same from a terminal:
`stream show customers --storage DIR/lake` (rows), with `--schema`, or
with `--history`.

# table-schema-evolution

The input files gain a new field, and nothing in the pipeline changes. The
program runs once on day 1 and once on day 2, and prints the schema and
rows of each table after each day, then the schema history.

```sh
go run ./examples/table-schema-evolution              # from the repo root
go run .                                              # from this folder
go run ./examples/table-schema-evolution -keep        # keep that folder and say where it is
go run ./examples/table-schema-evolution -dir ./demo  # choose the folder (new or empty)
```

## What it shows

On day 2 the page view files gain a `seq` field:

| Table | Query | Day 2 schema |
|---|---|---|
| `page_views_raw` | the files, with `stream.Evolve(stream.AddNewColumns)` | gains `seq` |
| `page_views` | `raw.Select("*")` | gains `seq`: `*` follows the input |
| `page_views_slim` | `raw.Select("user_id", "page", "day")` | keeps its three columns |

- The day 1 rows are **not rewritten**. They read `seq` as `NULL`, which is
  right: their data never had it.
- `table.SchemaHistory` lists each schema of a table, the table version
  where it started, and the change, such as
  `append: add column "seq" int at 3`.
- `AddNewColumns` is the default. The other modes: `stream.Rescue` keeps
  the schema and puts new fields in `_rescued_data`; `stream.FailOnNewColumns`
  stops with an error; `stream.NoEvolution` drops new fields. In SQL, use
  `read_files(..., schemaEvolutionMode => 'addNewColumns')`.

A column that is dropped, renamed or narrowed is a breaking change: the run
stops and asks for a full refresh.

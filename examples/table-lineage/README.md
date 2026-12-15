# table-lineage

Where a table's columns and rows come from. The program prints column
lineage before anything has run, then runs the pipeline twice and prints,
for each committed version, the exact files behind it.

```sh
go run ./examples/table-lineage              # from the repo root
go run .                                     # from this folder
go run ./examples/table-lineage -keep        # keep that folder and say where it is
go run ./examples/table-lineage -dir ./demo  # choose the folder (new or empty)
```

## What it shows

Lineage has two halves, and both are derived. Nothing is written while an
epoch runs, so lineage cannot change what a pipeline commits.

**Column lineage comes from the plan.** `observe.Describe` compiles the
pipeline and gives each table a `lineage.Table`: for every output column,
the input columns it depends on and how. It needs no run, so it answers
for a definition that has never processed a row, and it changes the moment
the definition does.

| Derivation | Meaning |
|---|---|
| `identity` | the input value, copied |
| `transform` | computed from the input value |
| `aggregation` | aggregated over many rows |
| `filter`, `join`, `group_by`, `sort`, `conditional` | indirect: the column chose which rows are here, or how they were grouped, but its value is not in them |

A column with no input edge is not unexplained: it carries an origin
instead — `constant`, `generated` (a `count(*)`, an AUTO CDC `__START_AT`)
or `live` (a star that resolves at runtime).

**A graph composes the hops.** `lineage.Graph` holds one `lineage.Table`
per table. `Sources` walks a column back to the source columns it rests
on, through every table in between and across pipelines; `Impact` walks
the other way, which is the question to ask before changing a column.

**File lineage comes from the logs.** `engine.ReadLineage` answers "what
did version N read" from three things already on disk: the table's log
says which epoch wrote version N, the engine's offset record says the
range each source was read over in that epoch, and the file source turns
that range back into the files it covers. Because an epoch's range is
fixed before the epoch runs, a crash and replay of that epoch reads the
same range and names the same files once.

**Snapshots live in the lake.** `lineage.Open(lake).Write` stores one
snapshot per table and definition fingerprint under
`<lake>/_catalog/_lineage/`. They are plain files: no service has to be
running to read them, and a definition change leaves the old snapshot
readable for the versions written under it.

For a project of `.sql` files, the `stream` command prints the same from
a terminal:

```sh
stream lineage DIR                      # every table's columns and where they come from
stream lineage DIR by_region.total      # trace one column to its sources
stream lineage DIR paid.amount --impact # every column that depends on it
stream lineage DIR paid --version 2     # the epochs and files behind version 2
```

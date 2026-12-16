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

Lineage has two halves. Column lineage is derived from the definition and
costs an epoch nothing. File lineage is recorded while an epoch runs, and
only when a pipeline asks for it. Neither can change what a pipeline
commits.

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

**File lineage is recorded as the epoch runs.** With
`engine.CaptureLineage()` each epoch writes, beside every table it feeds,
one small record of the files it read for that table.
`lineage.Versions(ctx, location)` reads them back and joins them to
versions through the table's own log — from the table's folder alone, with
no pipeline, no checkpoints and no service. The write is ordered inside the
epoch's existing sync group and placed before anything commits, so a
version in the log always implies it, and because an epoch's offset range
is fixed before the epoch runs, a crash and replay of that epoch reads the
same range and names the same files once.

It is off by default: it costs one object per table per epoch, and a
pipeline that does not ask for it writes exactly what it wrote before. The
records expire with the table's own log cleanup. A project of `.sql` files
turns it on with `lineage: { capture: true }` in `stream.yaml`. It covers the
epochs that run from then on, not the versions already written.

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
stream run DIR --lineage                # record what each epoch reads
stream lineage DIR paid --version 2     # the epochs and files behind version 2
```

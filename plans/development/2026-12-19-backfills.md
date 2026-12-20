# Backfills over parameter values

- **Status:** Proposal, built on `feat/backfills`. ADR-0031 (Proposed)
  holds the decision; this file holds the design and the API.
- **Written:** 2026-12-19, for Phase 2 item 4 of the
  [pipeline settings roadmap](2026-12-18-pipeline-settings-roadmap.md).

## 1. What a user wants

"Run this pipeline for 1 to 3 December." Airflow and Dagster call it a
backfill: one run per partition (a date), each with that value, with one
view of the progress. In stream a pipeline already has typed `{{name}}`
parameters (ADR-0027) and one-off runs with their own settings. A
backfill is one such run per value, one after the other, with one record.

The usual case is a pipeline that reads a folder per day:

```sql
CREATE OR REFRESH STREAMING TABLE orders_raw AS
SELECT * FROM STREAM read_files('landing/orders/{{day}}/', format => 'json');
```

The pipeline runs every day with `day` set to the day. A backfill runs it
for days that were missed, or for days whose files came late.

## 2. Why a one-off run cannot do it

The engine keeps the progress of a source under the source's name. The
source above is named `orders_raw_files` whatever folder it reads. A
one-off run with `day = 2026-12-01` would read that folder from the
offsets of today's folder, and the next update of the pipeline would read
today's folder from the offsets of the old one. So a one-off run that
moves a source is refused (`sameSources`, B1).

There is a second problem, in the tables. The engine keeps a table equal
to its definition applied to the history of its sources. A run with
another value changes the definition of `orders_raw`, so the engine
either recomputes the table from the history of the source (which drops
every row the pipeline read before), or, with `refresh_policy =
new_data_only`, keeps the old rows. The update after the run puts the
pipeline's own definition back and decides again: a recompute then drops
the rows the run added. A one-off run is a way to look at other values,
not a way to add data.

## 3. Options

| Option | For | Against |
| --- | --- | --- |
| A. A backfill update: the pipeline's own tables and state, the moved sources under names of their own, every other source held, the tables' stored definitions kept (chosen) | Rows go straight into the pipeline's tables and through every table after them, incrementally; nothing is recomputed on the way in or back; the pipeline's offsets never move; a crash is handled by the epoch protocol that exists | A small engine change; a later recompute or full refresh of a table drops the rows backfills added to it; values run one at a time |
| B. A separate pipeline per value with its own checkpoints, writing staging tables, then a merge into the pipeline's tables | Values run in parallel; nothing of the pipeline is touched while they run | A merge needs a second writer on the pipeline's tables, which the pipeline's state and commit records do not see; tables after the first one (aggregates, joins) are not updated; a much larger change |
| C. A one-off run per value with `refresh_policy = new_data_only` forced | No engine change | The update after each run recomputes the tables of the pipeline's own policy and drops the rows; the moved source still breaks the offsets |
| D. Refuse moved sources; a backfill only changes values in queries | No engine change | It adds no data: with every source unchanged, the run reads nothing new, or recomputes and is undone on the way back |

## 4. The design (option A)

A **backfill update** runs the pipeline's definition with the
backfill's value, with three differences, which the engine enforces:

1. **Its own input.** Each source whose place (kind, path, table
   location) differs from the pipeline's own is renamed to
   `<source>__backfill_<12 hex of sha256(place)>`. The engine keeps its
   progress, and its files source keeps its read set, under that name.
   The name depends on the place, not on the backfill, so a value whose
   folder was read before reads only the files that are new since:
   running a backfill again never adds a row twice.
2. **Everything else held.** Every other source keeps its name and reads
   nothing new: its offsets stay where the pipeline's own last update left
   them. The engine carries the offsets of a source that a definition does
   not have from one epoch to the next, so the pipeline's own
   `orders_raw_files` comes back with exactly the offsets it had.
3. **The tables stay as they are.** Each table keeps the definition and
   fingerprint the checkpoints hold. The engine compares only the
   schemas. Every table must be `unchanged`: a backfill value that
   changes a schema, adds or removes a table, or would need a recompute,
   is refused. So the backfill's rows are new data to every table, with
   the state the tables have, and the update after it decides
   `unchanged` too: nothing is recomputed on the way in or on the way
   back.

The update's offset record names a digest that includes the backfill's
key, so an epoch planned by a backfill and not committed is superseded
by the pipeline's own next update (supersede.go), as any epoch planned by
another definition is.

**The meaning.** Each value's input goes through the pipeline as new
data, under that value's definition: a filter that uses `{{day}}` keeps
the rows of that day. The rows already in the tables are not computed
again. This is what `refresh_policy = new_data_only` means for one
update, and what a partition run means in Airflow and Dagster.

**What it costs.** The backfill's input is not part of a table's
history. A later recompute of a table (its definition changed) or a full
refresh reads only the pipeline's own sources, so it drops the rows
backfills added to that table and to the tables after it. A full refresh
also forgets the backfill sources' progress, so the backfill can be run
again after it. A recompute does not: the dry run of a backfill after one
reports zero files to read. The fix for that case is a full refresh, then
the backfills again. The API and the README say so.

**Values one at a time.** A pipeline has one runner and one set of
tables, so two updates of one pipeline never run at once. The values of
one backfill run one after the other, each in a slot of the pipeline's
compute pool. Backfills of different pipelines in one pool run side by
side, as many as the pool allows. Running values of one pipeline in
parallel needs option B, which this proposal does not build.

## 5. Parameters and values

A backfill varies one parameter, which the pipeline's SQL uses.

- `values`: an explicit list, checked against the parameter's type.
- `from`, `to`, `step`: a range, both ends included. A `date` steps by
  days (`step` `"1"` or `"1d"`, default one day), a `timestamp` by a
  duration (`"1h"`, required), an `int` by an integer (default 1).
- At most 1000 values. A value may not be a secret reference.
- An `identifier` parameter is refused: it changes the shape of the
  query, so the state of the pipeline would not fit it.

## 6. Safety

- **Dry run.** `dry_run: true` returns, for each value, the sources it
  reads (and the name it reads them under) and the decision of each
  table: `new_data` for a table that the value's input reaches,
  `unchanged` for the others, or the reason it is refused.
- **Refusals (409).** A value whose decision for a table is not
  `unchanged` (a breaking or widened schema, a new or removed table); a
  value that moves no source (it would read nothing); a pipeline that has
  never committed an update; a pipeline built in Go; a second running
  backfill of the same pipeline.
- **The pipeline's offsets.** The held sources and the carried offsets
  keep them; the tests check it.
- **Restart.** A backfill is saved in
  `<checkpoints>/_settings/backfills/<pipeline>.json` at every change.
  A backfill that was running when the server stopped is loaded as
  `interrupted`, with the value that was running. `resume` runs the
  values that did not complete. A value cut by the stop is safe to run
  again: its uncommitted epoch was superseded, and its committed epochs
  kept their progress.

## 7. API

`POST /api/pipelines/{p}/backfills`:

```json
{"parameter": "day", "from": "2026-12-01", "to": "2026-12-03", "step": "1d",
 "reason": "files came late", "dry_run": false}
```

`GET /api/pipelines/{p}/backfills`, `GET .../backfills/{id}`,
`POST .../backfills/{id}/cancel`, `POST .../backfills/{id}/resume`. A
backfill:

```json
{"id": "2", "pipeline": "shop", "parameter": "day", "state": "running", "actor": "alice",
 "reason": "files came late", "created": "...", "ended": null,
 "values": [{"value": "2026-12-01", "state": "completed", "update_id": "14", "rows": 120,
             "duration_ms": 840, "settings_hash": "..."}]}
```

Each value's update has the reason `backfill 2: day=2026-12-01 (1 of 3)`.

CLI: `stream backfill <pipeline> --param day --from ... --to ...`,
`--values a,b,c`, `--dry-run`, `stream backfill list|show|cancel|resume`.

Dashboard: a Backfills tab on the pipeline page with one row per value:
the value, its state, rows, duration and update.

## 8. Order of work

1. Engine: carried offsets of absent sources, the backfill definition
   (held sources, kept table definitions, the key in the digest), and
   `engine.PlanBackfill` for the dry run. Root package:
   `stream.Backfill(key, sources)`; the binder renames sources.
2. Scheduler: `RunOptions.Backfill` (the source check of a backfill),
   and the backfill runner with its record.
3. Server: the endpoints, the saved records, restart.
4. CLI, dashboard, docs.

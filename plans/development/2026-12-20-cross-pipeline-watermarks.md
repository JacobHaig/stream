# A watermark from a table of another pipeline, 2026-12-20

The [state-bounds plan](2026-12-19-state-bounds.md) left one gap: a
watermark lives in the graph of the pipeline that declares it, so a
pipeline that reads the table keeps every row it ever saw. This change
closes it. The decision is
[ADR-0041](../architecture/2026/2026-12.md#adr-0041--carry-a-streaming-tables-watermark-in-each-commit-so-a-pipeline-that-reads-the-table-bounds-its-state-with-it).

## What the user writes

Nothing new. Pipeline `ingest` declares the watermark as before:

```sql
CREATE OR REFRESH STREAMING TABLE clicks (
  WATERMARK FOR ts AS ts - INTERVAL '10' MINUTE
) AS SELECT * FROM STREAM read_files('landing/clicks', format => 'json');
```

Pipeline `analytics` reads `clicks` by name, and its state is now bounded:

```sql
CREATE OR REFRESH MATERIALIZED VIEW per_hour AS
SELECT date_trunc('hour', ts) AS hour, page, count(*) AS n FROM clicks GROUP BY 1, 2;
```

`stream validate` says where the watermark comes from:

```
  per_hour  materialized view  analytics/views.sql:1
    watermark ingest.clicks.ts (declared on clicks.ts by pipeline ingest; read with each version of that table (source clicks))
    state     aggregate GROUP BY hour, page: keeps one running value per aggregate in each group (bounded by the watermark on ingest.clicks.ts)
```

## How it works

1. **The writer.** The table node of a streaming table with a watermark
   knows the watermark. Before the engine commits an epoch of the table it
   gives the writer the watermark the table has now that the epoch is over
   (`table.Writer.SetWatermark`), and the commit records it:
   `"watermark": {"column": "ts", "micros": …}`.
2. **The feed.** The change feed's offset keeps, by column, the largest
   watermark the commits it has read recorded (`"watermarks"`). Each batch
   carries the watermarks of the start and the end of its range
   (`dataflow.FeedWatermarks`).
3. **The plan.** A SQL project gives the feed the column its writer
   declares (`table.DeclaredWatermark`). The planner floors that column of
   the source, so the operators downstream drop state with it, and the
   source node keeps the watermark (`RowSourceNode.WithWatermark`). A
   change below the watermark the epoch began with, or with no time, is
   late: the source drops and counts it.
4. **The fingerprint.** A table that reads such a feed has the watermark
   in its fingerprint, so a change of the writer's declaration recomputes
   it when the reader is planned again.

## The cases

| Case | What happens |
| --- | --- |
| Replay of the reader | The offsets of the epoch hold the watermarks, so the replay sees the same ones |
| Replay of the writer | The commit is already there and is not written again; the replayed watermark is the one it recorded |
| Full refresh of the writer | The table gets a new id; the reader asks for a full refresh (the service cascades one) and starts with no watermark |
| The writer drops the watermark | Its commits record none; the reader keeps the last one it applied and drops rows below it as late, counted, until it is planned again; then its reading tables are recomputed |
| The reader is behind | It uses the watermark as of the version it has read, not the writer's latest |
| `AT (VERSION => n)`, `table_changes` | Fixed versions, not a stream: no watermark |
| An older build | Ignores the fields and bounds nothing, which is correct: no protocol or state version changes |

## The dashboard and the API

`GET /api/tables/{p}/{t}` gains `watermark` (the table's own, from its
newest commit), `watermarks` (every watermark that reaches the table, with
the pipeline that declares it and its latest value) and a `watermark` on
each version. The table page shows a Watermarks card on its overview and a
Watermark column in its versions.

## Tests

- `engine/crosswatermark_test.go`: a brute-force comparison with a full
  recompute over random clicks and rounds, with the reader up to several
  versions behind; crashes of the reader at every hook point of an epoch;
  a replay of the writer; a full refresh of the writer, cascaded and
  apart; a writer that drops its watermark; time travel carries none; the
  offsets keep the largest watermark.
- `table`, `internal/dataflow` and `plan` unit tests for the commit field,
  the offsets, the late rows of the source node, the floors, validate's
  text and the fingerprint.
- An end-to-end test of two pipelines in one server, through the API.
- `server/internal/ui/tests/watermarks.html` for the table page.

## Not in this change

- A Go pipeline that reads a table by location (`ReadTable`,
  `ReadTableFeed`) gets no declaration; `table.DeclaredWatermark` is the
  option to give one. Reading it from the table's latest commit would make
  the plan change when the writer first commits. (Done since: the
  `stream.WriterWatermark` option of `ReadTable` and `ReadTableFeed`,
  ADR-0048.)
- The service does not plan the readers again by itself when a writer's
  declaration changes; until it is, the reader keeps the last watermark.
- A version that changes no data does not move the reader's watermark.

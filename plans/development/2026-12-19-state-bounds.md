# Bounded operator state: watermarks, 2026-12-19

Release blocker 7 of the [direction review](2026-12-17-direction-review.md):
operator state has no bound, and SQL and YAML have no setting for one. A
long-running join, `DISTINCT` or time-grouped aggregate keeps every key it
ever saw, and the process ends in an out-of-memory kill. This plan closes
the most valuable part of it. It serves roadmap items S1 (event time) and
M4 (bounded memory). The syntax decision is
[ADR-0029](../architecture/2026/2026-12.md#adr-0029--bound-operator-state-with-a-watermark-declared-on-a-streaming-table).

## What the user writes

```sql
CREATE STREAMING TABLE clicks (
  WATERMARK FOR event_time AS event_time - INTERVAL '10' MINUTE
) AS SELECT * FROM STREAM read_files('landing/clicks', format => 'json');

CREATE MATERIALIZED VIEW clicks_per_hour AS
SELECT date_trunc('hour', event_time) AS hour, page, count(*) AS clicks
FROM clicks GROUP BY 1, 2;

CREATE MATERIALIZED VIEW orders_paid AS
SELECT o.id, p.amount
FROM orders o JOIN payments p
  ON o.id = p.order_id
 AND p.paid_at BETWEEN o.ordered_at AND o.ordered_at + INTERVAL '1' HOUR;
```

This is the RisingWave form, chosen over Feldera's `LATENESS` column
attribute (see the ADR). `INTERVAL 'n' UNIT` and `INTERVAL 'n unit'` are now
literals, and a TIMESTAMP or DATE plus or minus an interval is a TIMESTAMP.
An interval has a fixed length: microseconds up to weeks. Months and years
are refused, because their length depends on the date.

## The watermark

- One per streaming table, in its column list. The column must be a
  TIMESTAMP or DATE column of the table. The delay is a constant interval of
  zero or more. A materialized view or AUTO CDC table cannot declare one: a
  watermark needs an append-only input.
- The watermark is the largest value of the column the table has accepted,
  minus the delay. Before the first row there is none, and no row is late.
- **Late rows.** A row whose value is below the watermark, or NULL, is late:
  the table drops it before its expectations run and counts it. The
  watermark moves only at the end of an epoch, so the rows of one epoch are
  judged against the same watermark however the epoch is split into pieces.
  This keeps the result of a large file read in pieces equal to the result
  of one read (ADR-0025).
- **Checkpoint.** The watermark is the state of its own graph node and is
  saved with every checkpoint, in the epoch's sync group like any other
  node state. A restart goes on from the saved watermark. A full refresh
  starts with no watermark.

## What each operator does with it

A watermark says: every change that can still reach this point has a time
at or above W. The planner follows it through the query:

- through filters, projections, `DISTINCT` and unions of one input;
- through a monotonic expression of the column: `date_trunc(unit, col)`,
  `to_date(col)`, `CAST(col AS DATE)`, `col + INTERVAL` and `col - INTERVAL`;
- through a grouping key of an aggregate;
- through a join equality whose both sides carry one (the output gets the
  smaller of the two).

It is lost through anything else, such as an aggregate's output value or a
column from one side of a join without a time condition.

| Operator | With a watermark | State then holds |
| --- | --- | --- |
| Aggregate | A group whose key holds a watermarked value below the bound is closed: its state is dropped. Its last row stays in the table. | The open groups |
| Inner join | A row of one side is dropped once no future row of the other side can match it, from an equality on time keys or a range condition (`a.t >= b.t - INTERVAL`, `BETWEEN`). | The rows inside the time bound |
| `DISTINCT` | A row whose watermarked column is below the bound is dropped: an equal row cannot come again. | The distinct rows inside the bound |
| Outer, semi and anti joins | As an inner join, from the `ON` condition only (part 2). A row that a kept row of the other side matches stays until that row goes. | The rows inside the time bound |
| AUTO CDC | Unchanged. Its state is one row per key, which is the table itself. A time to live forgets deleted keys (part 2). | The current row of each key |

Dropping state never emits a change: the closed group's row, or the joined
pair, stays in the table. Because a late row never passes the watermark
table, nothing can arrive later that needed the dropped state. For the rows
inside the bound, the result equals a full recompute.

## What validate says

`stream validate` lists every stateful operator with what it keeps. An
operator bounded by a watermark now says so, for example
`aggregate GROUP BY hour: keeps one running value per aggregate in each group
(bounded by the watermark on clicks.event_time)`, and it is no longer named in
the unbounded-state warning. The warning for the rest suggests a watermark
as well as `state.expected_rows`.

## Metrics and events

- `stream_state_rows` already gives the entries per operator.
- New: `stream_state_rows_expired_total{pipeline,node}`, the entries a
  watermark dropped, and `stream_late_rows_total{pipeline,node}`, the rows a
  watermark table dropped as late. The node event of each epoch carries
  `state_rows_expired` and `late_rows`, and the run model shows them.

## Steps

1. Interval literals and timestamp arithmetic.
2. `WATERMARK FOR` parsed, bound, compiled into a watermark node that drops
   late rows and is checkpointed.
3. The planner follows watermarks; aggregates and `DISTINCT` drop closed
   state.
4. Inner joins drop rows outside the time bound.
5. Validate marks bounded state; metrics and events count expired and late
   rows.
6. Docs: README and the SQL reference.

Each step has operator tests that state stays bounded over a long
synthetic stream, a comparison with a full recompute for the rows inside
the bound, and a checkpoint and restart that keeps the watermark.

## Not in this change

Done in part 2 (branch `feat/state-ttl`), except where it says otherwise:

- **Done: TTL** for state that has no time key, the table property
  `pipelines.state.ttl` measured in event time against the watermark of
  the table and the tables it reads. It covers a `DISTINCT` over rows
  without the watermark column and AUTO CDC tombstones (SCD type 1). Each
  entry keeps the watermark of the last epoch that touched it, saved with
  the state, so a restart drops the same entries. **Not done:** an
  aggregate grouped by a key that is not time. Dropping a group's state
  would emit its row a second time when the group comes again, which
  breaks the view, not just its duplicates. An SCD type 2 table refuses
  the property: its state is the history the table holds.
- **Done: watermarks on outer, semi and anti joins**, from the `ON`
  condition. The join keeps emitting unmatched rows at once and taking
  them back when a match comes, so its output always equals a full
  recompute; the watermark only says when a row is final. A row whose
  matched status another kept row depends on stays until that row goes.
  Brute-force tests compare every join kind with a full recompute.
- **Done: late rows to the quarantine table**, with the table property
  `pipelines.watermark.late = 'quarantine'`, under the rule `watermark`.
- **Done: joins whose state is on disk** drop rows too, every 16 epochs,
  because a look reads every run.
- **Done (2026-12-20, ADR-0041): a watermark from a table of another
  pipeline.** Each commit of the table records its watermark, and the
  pipeline that reads the table's change feed bounds its state with the
  watermark as of the version it has read. See
  [the plan](2026-12-20-cross-pipeline-watermarks.md).
- **Not done: a YAML default for watermarks.** ADR-0029 puts the watermark
  in SQL, on the streaming table, where the data enters and where its
  column is named; a pipeline-wide default in `stream.yaml` has no column
  to name and would be the per-reader or string form the ADR rejected. A
  pipeline-wide default for `pipelines.state.ttl` is possible later, if
  the owner wants one.

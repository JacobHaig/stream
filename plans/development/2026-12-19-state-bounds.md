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
| Outer, semi and anti joins | Unchanged (see "Not in this change"). | Every row |
| AUTO CDC | Unchanged. Its state is one row per key, which is the table itself. | The current row of each key |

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

- **TTL** for state that has no time key: a `DISTINCT` over rows without the
  watermark column, an aggregate grouped by a key that is not time, and
  AUTO CDC tombstones. Proposed as the table property `pipelines.state.ttl`
  measured in event time against the watermark (see the ADR). It changes
  results on purpose, so it needs the owner's word first.
- Watermarks on outer, semi and anti joins. Dropping a row there changes
  which rows count as unmatched, so it needs its own design.
- Late rows routed to the table's quarantine table instead of dropped.
- A watermark from a table of another pipeline: the watermark lives in the
  graph of the pipeline that declares it.
- Joins whose state is on disk (`engine.StateOnDisk`) keep all rows; only
  the in-memory index drops them.
- A YAML default. There is nothing pipeline-wide to say until TTL exists.

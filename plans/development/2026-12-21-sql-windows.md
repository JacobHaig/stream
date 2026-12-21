# Sliding windows and tied ranks

Written 2026-12-21 for E2, following [the SQL port](2026-12-20-sql-port.md)
and [top N per key](2026-12-21-sql-topn.md). This extends ADR-0043 with
the existing flat map, aggregate and top-N operators. The checkpoint
layout is unchanged.

## What changed

`GROUP BY window(ts, '10 minutes', '5 minutes', '1 minute')` starts a
window at minute 1, 6, 11 and so on. The start counts and the end does
not. A flat map sends the input weight to every covering window. NULL
times produce no rows. The first covering start is the first aligned
instant strictly after the timestamp minus the length. Applying the same
rule to the watermark gives the first start still open. The aggregate
drops earlier groups while the materialized view retains their results.

`rank()` and `dense_rank()` take the same bounds as `row_number()` in
QUALIFY or an outer WHERE. For scores 9, 9, 8 in descending order, ranks
are 1, 1, 3 and dense ranks are 1, 1, 2. Only ORDER BY decides ties.
All row values and the row encoding fix the storage order within a tie.
The function, limit and window arguments enter the plan fingerprint.

## Evidence

- `TestPortedSQLMatchesReference` runs 40 seeds of 12 epochs each for
  inserts alone and for inserts, updates and deletes. It restores twice
  per run and checks each epoch against a fresh graph and independent Go
  results. It tries both functions with all three bounds, NULLs, and
  windows of 10 and 13 minutes on a five-minute slide.
- `TestSlidingWindowWatermark` crosses the Unix epoch, rejects late
  events, restores full and delta snapshots and checks both the output
  and exactly two open groups at every step.
- `TestRankTies` reverses input order and runs with one and four workers.
  It checks duplicates, promotion after restore and ties at the cutoff.
  `TestTopNPeerStateBound` checks insert-only state with weights of 10,000.
- `TestUnsupportedSQL`, `TestPortedSQLErrors` and `TestSlidingWindowFanout`
  check the errors for unsupported calls and invalid windows.

## Limits

One time window per grouping. The slide must be positive and at most the
length. The absolute offset must be smaller than the slide. The flat map
materializes each copy, so plans that could expand one row into more
than 65,536 windows are refused.

One ranking function per SELECT with ORDER BY and a positive constant
upper bound. Insert-only state retains qualifying rows after each batch.
Ties can include more than N distinct rows. Retracting inputs keep all
live candidates for promotion. A constant offset in `lag` or `lead`
still needs neighbors throughout the partition, beyond the top-N prefix.
Both remain explicit errors.

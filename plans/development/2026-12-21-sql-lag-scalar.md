# Neighbouring rows and scalar subqueries

Written 2026-12-21 for E2, following [SQL windows](2026-12-21-sql-windows.md).
This extends ADR-0043. Both new stages use the existing DISTINCT full
and delta checkpoint layout. No dependency or format changes.

## What changed

`lag(v)` reads the previous row and `lead(v, 2, 0)` reads two rows ahead.
The default applies only outside the partition. A NULL in a neighbour
stays NULL. A zero offset reads the current row, and a negative offset
reverses direction. Calls with the same window share a single ordering.
After ORDER BY, ties sort by every input value and then by row encoding.
Identical copies occupy consecutive positions.

Each partition holds a sorted bag of every live distinct input row with
one integer weight per row, even when the input only inserts. The key is
the tuple of partition values. There is no saved output or per-copy
index. A batch reads the old runs of each touched partition, applies its
changes, sorts the new bag and subtracts the old results from the new.
Each offset advances by runs of identical copies. Unchanged outputs
cancel. Work can cover a whole touched partition. A watermark on the
partition keys or the existing state TTL can expire whole bags.

A scalar subquery in SELECT or WHERE must have one column. A stage with
one global bag checks the final weight after each epoch. It holds at most
one row after a successful step. Even two identical copies are an error.
A left join without a predicate pairs that value with every outer row
and supplies NULL if there is no row. The join keeps both inputs so that
a new value can replace all the old pairs. A correlated aggregate groups
by the inner equality keys and left joins on those keys. Missing groups
give zero for a direct COUNT or COUNT_IF. Other filters stay inside the
subquery. Helper columns are excluded from stars.

## Evidence

- `TestPortedSQLMatchesReference` compares integrated output with both a
  Go recomputation and a fresh graph for 40 seeds of 12 epochs in each
  input mode. It restores twice per run, with inserts, replacements,
  deletes, ties and NULLs. It covers both functions together and both
  scalar forms in SELECT and WHERE.
- `TestOffsetTies` reverses input with one and four workers and deletes
  a neighbour after restore. `TestOffsetWeightedRuns` checks a billion
  copies, the exact output changes and full plus delta restore.
- `TestScalarCardinality` restores across empty, single and replacement
  results and rejects distinct and identical second rows.
- `TestScalarAndOffsetPrint`, `TestUnsupportedSQL`, `TestPortedSQLErrors`
  and `TestOffsetRefusals` cover printing and rejected forms.

## Limits

Use materialized views for retracting results. One SELECT can use one
window specification for lag and lead, with ORDER BY and a constant
integer offset. Put ranking or grouping in another query. Values,
defaults and keys must be deterministic.

Scalar subqueries need FROM. They cannot appear in HAVING or inside an
aggregate argument. Correlation requires a single aggregate over a
plain SELECT with AND-connected column equalities and qualified outer
references. For a grouped outer select list, group in a CTE first.

## Source discovery

The engine, dashboard, CLI, partition experiment and editor benchmark
now walk through both nodes. `TestLineageWindowSources` and
`TestValidateWindowSources` check the two sources of one SQL query.
A follow-up could expose the compiler's read-only plan walk for source
discovery, lineage, validation and the dashboard. The editor benchmark
rewrites nodes and would still need a separate traversal.

## Editor

A scalar subquery or window function needs a SQL query step so the
canvas does not hide an input or separate a window from its filter.
`TestProjectionRejectsExtraSQL` and `TestFilterRejectsQueryStepExpressions`
check field errors. `TestThePortedSQLOpens` validates full queries and
checks plan fingerprints after a round trip.

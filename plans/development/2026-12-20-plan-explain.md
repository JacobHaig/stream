# Change categories in the plan, and `validate --explain`

- **Status:** Proposal, built on `feat/plan-explain`. ADR-0035 (Proposed)
  holds the decision; this file holds the design, the tests and what is
  left.
- **Written:** 2026-12-20, for item 10 of the
  [peer review](2026-12-18-peer-features.md) (from SQLMesh).

## 1. What a user wants

"I added a column to `silver`. What does the next update do, and why?"
Before this change the plan said `recompute` for `silver` and for every
table below it, with the reason "an input changed (silver)". The tables
below then read their whole history again and wrote no difference.

SQLMesh answers with categories: a change is *direct* (the model's own
query changed) or *indirect* (only something upstream did), and
*breaking* (rows can change) or *non-breaking* (they stay). An indirectly
non-breaking model is not backfilled.

## 2. What the plan now says

For each table a definition change touches, the plan gives:

| Field | Values |
| --- | --- |
| action | `create`, `recompute`, `full_refresh`, `keep`, `check_only`, `remove` |
| category | `directly_breaking`, `directly_non_breaking`, `indirectly_breaking`, `indirectly_non_breaking`; none for an untouched or a new table |
| reason | plain words, as before |

A change is non-breaking when it only adds columns (to a SELECT list or to
a grouping's aggregates) or only changes expectations that report (no `ON
VIOLATION` clause). `check_only` is the action of a table whose only change
is such a check: the rows and state stay (decision `keep`), and the
checks are measured over the stored rows (ADR-0048). An AUTO CDC table,
whose checks read its change events, is computed again to run them.

## 3. How it decides

The compiler stores, per table, its definition taken apart into four
digests (`plan.Shape`): the part that decides the rows, one per output
column, the report-only checks and the sources. Each commit keeps them
with the table's metadata. A table keeps its rows when its rows and
sources digests are the same, every old column digest is still there, its
schema at most grows, it has no lookup join, and every changed input keeps
its rows. Old commits have no shape, so every change counts as breaking
until the first commit of this version.

## 4. How a kept table runs

An indirectly non-breaking table with the same schema gets the decision
`keep`. The recompute plan lists it, and the recompute runs in two passes:

1. The recomputed tables run over the history before the epoch, reading
   the stored contents of the kept tables they read.
2. Every table runs over the epoch's new data. The kept tables start from
   the state they were committed with; the recomputed ones go on from
   pass 1.

On the columns a kept table reads, its inputs give the same rows as the
old definitions, so its state still fits. The engine falls back to the
old recompute, and says so in the reason, when a table has
`refresh_policy = new_data_only`, when a recomputed table has a lookup
join, when a source widens a column in the epoch, or when the state does
not fit the new graph.

## 5. Where it shows

- `stream validate DIR --explain` (implies `--changes`) prints a table of
  table, action, change and reason, and a two-line key. `--json` carries
  `action` and `category` per change.
- `stream settings` shows the category beside each decision.
- The API's planned changes carry `action` and `category`: settings
  changes and their dry runs, rollbacks, runs with their own settings
  (`changes` and `revert_changes`) and `POST /api/editor/changes`.
- The dashboard shows a category chip in the run dialog, the settings dry
  run (save and rollback) and the editor's check. The editor counts a
  kept table as one that does not change.

## 6. Tests

- `engine/category_test.go`: a table test of the planner over every
  category and action (added column, added aggregate, star below, filter,
  changed expression, dropped column, report-only check, dropping check,
  new and removed tables, `new_data_only`), a changed source, and engine
  tests that kept tables (a grouping, two self-joins, a filter, a
  DISTINCT) end equal to a computation from scratch, also when rows they
  held before the edit are taken back later, beside a changed table that
  reads a kept one.
- `internal/cli/explain_test.go`: end to end, `validate --explain`, a run,
  and the kept table equals a full refresh.
- `server/plan_categories_test.go`: the settings dry run and the run dry
  run carry the categories on the way there and back, and the run keeps
  the table.
- Dashboard: `tests/plan-changes.html` (new, the run dialog),
  `tests/settings-history.html` (the rollback dry run),
  `tests/deploy.js` (the editor accepts `keep` and shows the chip).

## 7. Left open

- ~~`check_only` still computes the table again.~~ Done (ADR-0048): the
  checks are measured over the stored rows, and the table is kept.
- The test is per table, not per column: a table that reads only
  unchanged columns of a breaking input is still recomputed.
- Engine events and `GET /api/tables/...` decisions do not carry the
  category yet; only plans do.

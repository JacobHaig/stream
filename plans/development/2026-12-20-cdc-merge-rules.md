# Merge rules per column in AUTO CDC

- **Status:** Built on branch `feat/cdc-merge-rules` (PR #36); waiting for review.
- **Written:** 2026-12-20.
- **Decision:** [ADR-0037](../architecture/2026/2026-12.md#adr-0037--give-auto-cdc-per-column-merge-rules-with-on-update-set-applied-in-sequence-order).
- **Item:** peer features, item 15 (Bruin, Fluss).

## 1. Goal

An AUTO CDC table can say, per column, what an update does: overwrite
(today's behaviour), keep the existing value, or compute a value from the
existing row and the event:

```sql
CREATE FLOW players_cdc AS AUTO CDC INTO players
FROM stream(player_events)
KEYS (id)
SEQUENCE BY seq
ON UPDATE SET
  joined = target.joined,
  best = GREATEST(target.best, source.score),
  email = COALESCE(source.email, target.email)
```

`IGNORE NULL UPDATES` (Databricks) is the same as the COALESCE rule on
every column with no rule of its own.

## 2. Meaning

Per key, the events in sequence order make the row:

1. The first event after a delete, or the first event of all, is an
   insert. It is stored as it is; no rule runs.
2. Each later event that is not a delete sets each stored column to its
   rule's value over `target` (the row so far) and `source` (the event).
   A column with no rule takes `source.c`.
3. A delete ends the row. The next event starts a new row (step 1).

SCD type 2 keeps one version per event that is not a delete; the version
is the row after its event. The result is a function of the set of
events, so a late event, a different split into updates, a crash and
replay, and a full refresh all give the same table.

## 3. Design

| Part | Change |
| --- | --- |
| Parser and AST | `ON UPDATE SET col = expr [, ...]` in AUTO CDC (`ast.AutoCDC.OnUpdate`); the printer and the walker know it. |
| Binder | `plan.CDC.OnUpdate` and `plan.CDC.IgnoreNullUpdates`; `IGNORE NULL UPDATES` is no longer refused. |
| Plan | Each rule is bound against the event columns (`source`) and the stored columns (`target`) and type-checked; the rules build one merge function over event rows. The rules are in the definition (so in the fingerprint), in the node label and in validate's output. |
| Dataflow | A new stage (`cdcmerge.go`) for both SCD types: per key, the events in sequence order (SCD type 1: from the last delete), and in memory the row of the last event. A step folds forward from the first place a new event lands. |
| Go API | `stream.OnUpdate(column, expr)` and `stream.IgnoreNullUpdates()`. |
| State | A new layout for the new stage only. A change of rules changes the node label, so an old state is refused with "full refresh needed". No state version number changes. |

## 4. Tests

- Parser: round trip through the printer, errors for bad clauses, the
  fingerprint and fuzz seeds.
- Plan: validate errors (unknown column, key column, twice, not
  qualified, volatile, wrong type); rules in the definition text.
- Dataflow: a table test per rule kind (overwrite, keep, expression,
  ignore nulls) for both SCD types, with deletes, tombstones and late
  events; a brute-force test against a full recompute over random event
  sequences split at random into updates; the restore property test with
  the new stage; a crash-replay test through the engine.
- CLI: validate shows the rules; render prints them.
- Example: `examples/cdc-merge-rules`.

## 5. Left open

- Bounded state for rules that do not need the events (keep, GREATEST,
  LEAST, the latest non-null value), or events dropped behind a watermark
  on the sequence.
- `pipelines.state.ttl` with rules (refused for now).
- `TRACK HISTORY ON` with rules.

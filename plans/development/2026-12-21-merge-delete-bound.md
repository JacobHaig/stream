# A watermark bounds the events of a merge table (2026-12-21)

Branch `JacobHaig/merge-delete-bound`. MVP row E6, the follow-up "order-free
rules with a delete rule still keep every event" of
[the 2026-12-20 follow-ups](2026-12-20-followups.md). ADR-0051 (Proposed).

## What changed

An AUTO CDC table of SCD type 1 with merge rules may declare a watermark
on its `SEQUENCE BY` column, with the syntax streaming tables use:

```sql
CREATE OR REFRESH STREAMING TABLE users (
  WATERMARK FOR ts AS ts - INTERVAL '10' MINUTE
);
CREATE FLOW users_flow AS AUTO CDC INTO users FROM STREAM(events)
  KEYS (id) APPLY AS DELETE WHEN op = 'D' SEQUENCE BY ts
  COLUMNS * EXCEPT (op)
  ON UPDATE SET best = GREATEST(target.best, source.best);
```

`stream.Watermark("ts", 10*time.Minute)` does the same in Go.

- **Late events.** The watermark node and its rules are those of a
  streaming table (ADR-0029, and `pipelines.watermark.late`). An event whose sequence is below the watermark its epoch
  began with, or NULL, is late. It is counted and dropped. With
  `pipelines.watermark.late = 'quarantine'`, it goes to the quarantine
  table under the rule `watermark`. The watermark moves at the end of
  the epoch, or the last round of an epoch in pieces (ADR-0025).
- **The bound.** After each step in which the watermark moved,
  `dataflow.BoundedSCD1MergeStage` folds each key's events below it into
  one row (the base) and lets them go. The kept events fold onto that
  row. A key whose folded events end with a delete, with no events kept,
  is taken out. The keyTable marks its place as gone and is built again
  once a quarter of its places are gone. The fold is the same left fold
  in sequence order, cut in two, so it is exact for every rule kind:
  order-free rules with a delete rule, `IGNORE NULL UPDATES`, and ordered
  rules.
- **Planning.** `plan.sequenceWatermark` allows the watermark only on an
  SCD type 1 table with merge rules, on the column `SEQUENCE BY` names. A
  TIMESTAMP sequence uses the watermark as it is. A DATE sequence uses it
  in days, rounded toward zero (`sequenceFloor`). Order-free rules
  without a delete rule keep `SCD1FoldStage`, and the watermark only
  drops late events. The state lint gives such a table
  `bound_by: users.ts`. It no longer says the state grows with the input.
- **State version 5.** The merge stage (SCD types 1 and 2) saves, per key,
  its base and its events. A delta says when it holds the whole state, and
  lists the keys it took out. A state below version 5 is refused with
  `ErrStateFormat`, and the engine asks for a full refresh (rule 11).
  `SCD1FoldStage` reads 4 and 5. Other stages read 1 to 5. The gob
  state of a typed merge table carries the same version, and the gob
  layout before it is refused in the same way.

Without a watermark nothing changes but the state layout.

## Tests that prove it

- `TestBoundedMergeMatchesRecompute` (`internal/dataflow`): brute force,
  400 rounds for each of six rule kinds. It feeds random inserts,
  updates, deletes, NULLs, repeated sequences and late events through a
  real watermark node and the stage, with random delays. After random
  epochs it saves the stage (full or delta) and the watermark, and
  restores both into new ones. The table must equal `mergeReference` (a
  full recompute) over the events that an independent simulation of the
  watermark rules admits. After every epoch, no event below the watermark
  may be kept, and no empty key.
- `TestSequenceWatermarkMatchesRecompute` (`plan`): the same through a
  compiled pipeline, for TIMESTAMP and DATE sequences. It uses an
  order-free set with a delete rule, and `IGNORE NULL UPDATES` with a
  delete rule. It saves every node after each epoch, and restores into a
  new graph at random. The reference is the same table without a
  watermark, run once over the admitted events.
- `TestBoundedMergeStateSize`: 100 keys, 300 epochs, delay 5. The bounded
  stage never keeps more than 7 events a key. The stage without a
  watermark keeps at least 54,000. After every key is deleted below the
  watermark, one key is left and the keyTable is built again.
  `TestSequenceWatermarkBoundsState` shows the bound in a compiled
  pipeline, by the snapshot sizes and the state lint.
- `TestBoundedMergeDelta`: a delta carries the keys taken out.
  `TestMergeRefusesOldState`: a version 4 state is refused by all three
  merge stages. `TestMergeGobRefusesOldState`: a typed table's gob state
  carries its version too, and a state in the gob layout before version
  5 (a bare map of events) or of another version is refused with
  `ErrStateFormat` asking for a full refresh, while damaged bytes stay a
  decode error.
- `TestSequenceWatermarkLateEvents` (drop and quarantine),
  `TestSequenceWatermarkInPieces` (an epoch in rounds equals one Step),
  `TestSequenceWatermarkErrors`.
- Mutation checks, run by hand and not kept: fold the kept events
  without the base, cut one sequence too high, skip the keys a delta took
  out, or round the DATE floor up or the TIMESTAMP floor one minute high.
  Each makes a brute-force test fail. Using the unbounded stage makes the
  state-size test fail.

## Limits

- Only a TIMESTAMP or DATE sequence can carry a watermark. An INT
  sequence keeps every event.
- SCD type 2 with merge rules, and plain SCD type 1, are refused. The
  history keeps every event. Plain tombstones use `pipelines.state.ttl`.
- A NULL-sequence event is counted as late by the watermark node, like a
  NULL-time row. It never reaches the quarantine table, because the AUTO
  CDC filter of NULL sequences comes after the node.
- A sweep looks at every key when the watermark moves, as an in-memory
  join with a watermark does. No benchmark was run, so no claim on its
  cost is made (rule 12).
- Every merge table (SCD types 1 and 2, SQL and `typed.OnUpdate`) needs a
  full refresh once after this change.
- ADR-0051 has its row in `DECISIONS.md`; `2026/INDEX.md` has no row for
  it, as for ADR-0049 and ADR-0050.

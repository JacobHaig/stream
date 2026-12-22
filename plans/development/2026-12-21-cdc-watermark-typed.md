# Typed AUTO CDC tables take a sequence watermark, and a watermark and a time to live bound one table (2026-12-21)

Branch `JacobHaig/cdc-watermark-typed`. MVP row E6, the two limits that
[the CDC watermarks](2026-12-21-cdc-watermarks.md) left: typed AUTO CDC
tables could not declare a sequence watermark, and a sequence watermark
with `pipelines.state.ttl` was refused. ADR-0061 (Proposed).

## What changed

### A typed AUTO CDC table can declare a watermark on its sequence

```go
users := pipeline.AutoCDC("users", events,
	typed.Key(eventID), typed.SequenceBy(eventSeq), typed.DeleteWhen(isDelete),
	typed.SequenceWatermark(1000)) // 1000 units of SequenceBy behind
```

- `typed.SequenceWatermark(delay)` works on every form: `AutoCDC`,
  `AutoCDCAs`, `AutoCDCHistory`, `AutoCDCHistoryAs`, each with `OnUpdate`
  or without. The delay is in the units of `SequenceBy` (a typed sequence
  is an `int64` of any unit, like an integer sequence in SQL).
- The semantics are those of SQL (ADR-0051, ADR-0056). The same watermark
  node sits between the events and the table: an event below the
  watermark its epoch began with is dropped and counted (`LateRows` on
  the node; `typedtest.Harness.LateRows` reads it). The watermark moves at
  the end of each epoch. The table uses the bounded stage of its form:
  `BoundedSCD1Stage`, `BoundedSCD1MergeStage`, `BoundedSCD2Stage`,
  `BoundedSCD2MergeStage`. A typed table has no quarantine table, so late
  events are always dropped, and a typed sequence cannot be NULL.
- `Build` refuses the option on a table that is not AUTO CDC, given twice,
  or with a negative delay.
- The nodes of one graph share the watermark through a `graphBuild` that
  `Build` passes to every node definition, so two graphs of one pipeline
  never share one.

### The typed state carries its version and its bound

The gob state of the AUTO CDC stages (types with no binary codec: every
typed table with a struct row) goes to layout version 7 (`cdcGobVersion`,
`savedCDC`, `decodeCDC` in `internal/dataflow/cdc.go`): the version,
whether a watermark on the sequence bounded the state, and the state of
each key. Refused with `ErrStateFormat`, asking for a full refresh
(rule 11):

- the layouts before it: the bare maps of SCD types 1 and 2, and the
  merge layout of version 5 (told apart from damage by decoding them as
  such; damaged bytes stay a decode error);
- a gob state of another version;
- a bounded state read by a stage with no watermark. A state that a
  watermark bounded has let go of what an event below it would need, so
  a table whose watermark was taken away would misread such an event.

A state with no bound restores into a stage with a watermark: the next
sweep bounds it. The binary format (SQL tables) does not change.

### A sequence watermark and a time to live together

Decision: allowed, for the one form that takes a time to live (plain SCD
type 1; merge rules and SCD type 2 still refuse `pipelines.state.ttl`).
The watermark node judges the events first. A tombstone then goes at the
first of the two bounds: when the watermark passes its delete, or when
the time to live passes its last touch.

It is exact: the table equals the same table with only the time to
live, fed the events the watermark admits, epoch by epoch. A tombstone
below the watermark turns away only events below it, which the node has
dropped already; an event at or above it is newer than the delete, so it
gives the same row and the same changes with the tombstone or without.
The time to live still changes results on purpose, as it does alone.

- `BoundedSCD1Stage` takes the time to live. A tombstone the watermark
  drops loses its last touch too.
- The time to live is measured on event time only. `watermarkOp` takes
  the watermark of an integer sequence out of the table's clock; it now
  takes it out of the time to live's clock too, and refuses the table
  when that was its only clock.
- The state lint names both: `bound_by: users.ts`, the `ttl`, and "the
  deleted keys whose delete is at or above the watermark and that a
  change touched within the time to live".

### A step that changes state with no rows is saved (a crash fix)

The pipeline-level brute-force test found a crash bug of the time to
live alone, older than this change: the graph marked a node changed only
when its input or output had rows, so a step with no events whose time
to live dropped a tombstone was not saved. After a crash the restored
tombstone turned away an old update that the clean run took as a new
row. `Graph.movedState` now also marks a node changed when its state
statistics say the step updated, removed or expired entries, and a
tombstone's first last touch (given when the clock first has a value)
counts as an update. A step that changes nothing still writes nothing.

## Tests that prove it

- `TestSequenceWatermarkProperty` (`typed`): brute force through the
  typed API, 300 rounds. Six tables over the same events: SCD types 1
  and 2, plain and with an order-dependent merge rule, and the
  projections of SCD type 1 and of SCD type 2 with the rule. Random
  events with repeated sequences, out-of-order and late events, random
  delays and epochs. Now and then the harness is checkpointed (the whole
  graph in gob), and now and then it crashes: a new harness restores the
  last checkpoint and reads every event since as one epoch. After every
  epoch each table equals a full recompute (`ref.SCD1`, `ref.SCD2`,
  `mergeReference`) over the events an independent simulation of the
  watermark rules admits, given the epochs as they ran, and each table
  counts that simulation's late events.
- `TestSequenceWatermarkBoundsTypedState`: 300 epochs of updates to 10
  keys and a new key written and deleted every epoch. The saved state of
  six watermarked tables stays at 7,945 to 7,975 bytes after 100, 200
  and 300 epochs; two of the same tables without a watermark hold
  111,583 bytes; the tables are equal.
- `TestSequenceWatermarkLateEvents`, `TestSequenceWatermarkErrors`
  (`typed`).
- `TestCDCGobRefusesOldState` (`internal/dataflow`, replaces
  `TestMergeGobRefusesOldState`): for each of the four stages, the old
  layouts and another version are refused with `ErrStateFormat`, with a
  watermark or without; a bounded state is refused by the stage without
  one; damaged bytes are a decode error; the current layout restores,
  and an unbounded state restores into a bounded stage.
- `TestWatermarkedTTLMatchesTTLOnly` (`internal/dataflow`): brute force,
  2,000 rounds. A plain SCD type 1 stage with both bounds behind a real
  watermark node, its clock either its own or the watermark itself, with
  saves (full or delta) and restores at random. Every epoch's changes
  equal, change for change, those of the stage with only the time to
  live fed the admitted events. After every epoch no tombstone is below
  the watermark, each tombstone has a last touch and nothing else does,
  and the stage holds no more tombstones than the time to live alone.
  The test fails unless both bounds act: in this run the time to live
  changed the table in 27 epochs, and the stage held fewer tombstones
  than the watermark alone in 659 and than the time to live alone in 603.
- `TestSequenceWatermarkWithTTLMatchesTTLOnly` (`plan`): the same through
  a compiled pipeline, 400 rounds: a feed with a watermark on the time it
  received each change (the time to live's clock), and users sequenced by
  an integer version with a watermark on it. Saved after every epoch,
  restored into a new graph at random, the table equals after every epoch
  the table with only the time to live fed the admitted changes. The time
  to live changed the table, against the watermark alone, in 84 epochs.
  Before the save fix above, this test failed (round 126), and so did the
  same case with no watermark at all.
- `TestSequenceWatermarkWithTTL` (`plan`): the lint names both bounds; an
  integer watermark is not in the time to live's clock text; a time to
  live whose only clock is an integer watermark is refused; merge rules
  with a time to live are still refused. `TestSequenceWatermarkErrors`
  no longer expects the refusal.
- `TestTTLStepWithNoEventsIsSaved` (`internal/dataflow`): a step with no
  events marks the table node changed when the time to live drops a
  tombstone, or gives one its first touch, and not when it does nothing.
- Crash tests: `go test -race ./engine` passes, with `TestACIDCrashMatrix`
  and its `auto_cdc_watermark` case.
- Mutation checks, run by hand and not kept: build the typed stages
  without the floor (`TestSequenceWatermarkBoundsTypedState` fails: the
  state grows from 131,894 to 426,084 bytes); leave out the typed
  watermark node (`TestSequenceWatermarkProperty` fails); keep a
  tombstone's last touch when the watermark drops it, or give
  `BoundedSCD1Stage` no time to live (`TestWatermarkedTTLMatchesTTLOnly`
  fails); leave out `movedState` (`TestTTLStepWithNoEventsIsSaved` and
  `TestSequenceWatermarkWithTTLMatchesTTLOnly` fail); do not count the
  first touch (`TestTTLStepWithNoEventsIsSaved` fails).

## Limits

- Every typed AUTO CDC table needs a full refresh once after this change
  (gob layout 7), and again when its watermark is taken away. Adding or
  removing a typed watermark also adds or removes a stateful node, which
  changes the IDs of the nodes after it; a whole-graph restore
  (`Graph.Restore`) then refuses the snapshot with
  `ErrSnapshotMismatch`.
- A typed table has no quarantine table and no time to live, so the
  combination of the two bounds exists only in SQL (and the Go
  struct-free API).
- A table of a typed pipeline whose row and key types both have a binary
  codec (`row.Row`, `string`, `int64`) writes the binary format, which
  does not record the bound: such a table relies on the definition
  check, as SQL tables do.
- With an integer sequence watermark and a time to live, an operator in
  the table's own query that also has a time to live (a `DISTINCT`) is
  compiled before the sequence is known to be an integer: its lint text
  may name the integer watermark as a clock, though its clock at run time
  does not include it.
- No performance claim is made: the typed path runs the same stages as
  SQL, and the save fix writes a node only in a step that changed it.
- This change touches `internal/dataflow/graph.go`, `incremental.go` and
  `ttl.go` (the save fix), `README.md`, and one line of
  `bench/cmd/cdcsweep` (the new `BoundedSCD1Stage` parameter), outside
  the packages the task named.

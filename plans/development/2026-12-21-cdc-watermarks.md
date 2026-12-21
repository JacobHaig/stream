# A watermark bounds every AUTO CDC table (2026-12-21)

Branch `JacobHaig/cdc-watermarks`. MVP row E6, the follow-ups of
[the merge-delete bound](2026-12-21-merge-delete-bound.md): an integer
sequence, plain SCD type 1 and SCD type 2 could not take a watermark, and
the sweep below the watermark visited every key with no benchmark.
ADR-0056 (Proposed).

## What changed

Every AUTO CDC table may declare a watermark on its `SEQUENCE BY` column.
An integer sequence writes its delay as a number in its own units:

```sql
CREATE OR REFRESH STREAMING TABLE accounts (
  WATERMARK FOR version AS version - 1000
);
CREATE FLOW accounts_flow AS AUTO CDC INTO accounts FROM STREAM(changes)
  KEYS (id) APPLY AS DELETE WHEN op = 'D' SEQUENCE BY version
  STORED AS SCD TYPE 2;
```

`stream.IntWatermark("version", 1000)` does the same in Go;
`stream.Watermark` stays the form for TIMESTAMP and DATE.

- **Late events** follow ADR-0029, as in ADR-0051: an event below the
  watermark its epoch began with, or with a NULL sequence, is counted and
  dropped, or quarantined with `pipelines.watermark.late = 'quarantine'`.
- **What each stage keeps**, after each step in which the watermark
  moved:
  - SCD type 1 with merge rules: unchanged from ADR-0051, the row folded
    up to the watermark and the events since.
  - Plain SCD type 1 (`dataflow.BoundedSCD1Stage`): the row of each live
    key, and the tombstones whose delete is at or above the watermark. A
    tombstone below it turns away only events that can no longer come.
  - SCD type 2, plain (`BoundedSCD2Stage`) or with merge rules
    (`BoundedSCD2MergeStage`): for each key, the last event below the
    watermark when it is not a delete, and the events at or above it. The
    versions that end below the watermark are final. The open one, or the
    one the first kept event ends, can still be ended sooner by a new
    event, so its event stays. With merge rules the events let go are
    folded into the base, the row the kept events fold onto; `baseAt`
    now starts from it.
  - A key left with nothing (its last event below the watermark is a
    delete, and none above) is taken out, and the keyTable is built
    again once a quarter of its places are gone.
- **The sweep** visits only the keys due (`cdcsweep.go`). Each stage
  keeps a min-heap of (sequence, key): the sequence the watermark must
  pass before the key has something to let go (`dueAt`). A step or a
  sweep that changes when a key is due pushes an entry; an entry that no
  longer matches its key is dropped when it comes out; a restore builds
  the heap from the keys it reads. Plain SCD type 1 keeps one heap per
  shard, filled in each shard's own goroutine.
- **Integer watermarks** reuse the watermark node: it compares values in
  the sequence's units. They are not a clock: the table's own part is
  taken out of its event-time clock (`timeFloor.without`), so no time to
  live or downstream table reads it as microseconds, and an AUTO CDC
  table never publishes its watermark with its commits. A streaming table
  refuses an integer column. The binder reads `c - <whole number>`.
- **Planning.** `sequenceWatermark` takes every AUTO CDC kind; the
  watermark must still be on the sequence column. A TIMESTAMP column
  refuses a number and an integer one an interval. A watermark and
  `pipelines.state.ttl` on one table are refused: both would bound its
  deleted keys. The state lint gives each such table `bound_by:
  <table>.<column>` and says what it keeps. It also says now that a plain
  SCD type 1 table keeps every deleted key, and an SCD type 2 table every
  event (one for each version the table holds, so no growth warning).
- **State version 6.** An SCD type 2 delta says when it holds the whole
  state and lists the keys it took out, as the merge state of version 5
  does. A state below version 6 is refused with `ErrStateFormat`, and the
  engine asks for a full refresh (rule 11). The gob state of a typed SCD
  type 2 table has no deltas, so its layout does not change, and typed
  tables cannot declare a watermark. The plain SCD type 1 and merge
  formats do not change: their deltas could already list keys taken out.

Without a watermark nothing changes but the SCD type 2 state version.

## Tests that prove it

- `TestWatermarkedCDCMatchesRecompute` (`internal/dataflow`): brute
  force, 400 rounds for each of plain SCD type 1, plain SCD type 2 and
  SCD type 2 with each of six merge rule kinds. Random inserts, updates,
  deletes, NULLs, repeated sequences and late events go through a real
  watermark node and the stage, with random delays; after random epochs
  the stage (full or delta) and the watermark are saved and restored into
  new ones. The table equals `mergeReference` (a full recompute) over the
  events an independent simulation of the watermark rules admits. After
  every epoch, `checkBound` finds no tombstone below the watermark, at
  most one event below it per SCD type 2 key (the first, never a
  delete), and no empty key.
- `TestSequenceWatermarkMatchesRecompute` (`plan`): the same through a
  compiled pipeline, for TIMESTAMP, DATE and integer sequences, SCD types
  1 and 2, each plain, order-free with a delete rule, and IGNORE NULL
  UPDATES (18 cases, 100 rounds each), saving every node after each epoch
  and restoring into a new graph at random. The reference is the same
  table without a watermark, run once over the admitted events.
- State size. `TestWatermarkedCDCStateSize`: 100 keys updated twice an
  epoch with deletes, and a new key written and deleted every epoch, for
  300 epochs, delay 5. The bounded stage never holds more than (keys +
  delay) × (delay + 3) events or tombstones, and at most keys + delay
  keys; the stage without a watermark holds at least 300 more pieces and
  400 keys. Once every key is deleted below the watermark, one key is
  left and the keyTable is built again. `TestSequenceWatermarkBoundsEveryKind`
  shows it in a compiled pipeline with an integer sequence: snapshots of
  0.9 to 3.1 KB against 18 to 130 KB without the watermark, the same
  table, and the lint's `bound_by`.
- `TestWatermarkedCDCDelta`: a delta carries the keys taken out, and
  after a full snapshot and the delta a new event gives the same changes
  as the stage with every event kept (so the kept open version is closed
  right). `TestSCD2RefusesOldState`: a version 5 SCD type 2 state or delta
  is refused with `ErrStateFormat` asking for a full refresh.
- Crash test: the case `auto_cdc_watermark` of `TestACIDCrashMatrix`
  (`engine`) runs plain SCD type 1, plain SCD type 2 and SCD type 2 with
  a merge rule on an integer watermark one behind. Its recorded epoch
  moves the watermark past a delete, so each stage takes the key out and
  lets events go; every crash image recovers to the clean run, and the
  deleted key comes back as new in the run after. (The case has no late
  event: the matrix's reference runs the first two days as one epoch, in
  which nothing is late.)
- `TestSequenceWatermarkErrors`, and `TestWatermarkStatement` and the
  bind error cases for `seq - 1000`, `ts - -5` and `ts - 1.5`.
- Mutation checks, run by hand and not kept: drop the kept open event of
  SCD type 2, fold `baseAt` without the base, drop a tombstone at the
  watermark, skip the keys a delta took out, drop live rows of plain SCD
  type 1, give the integer floor one unit high, plan SCD type 2 without
  the bound, or leave out the queue pushes of a step. Each makes a
  brute-force or state-size test fail.

## The sweep, measured

`bench/cmd/cdcsweep` loads each table kind with 1M keys at sequence 0,
moves the watermark past the load in one unmeasured epoch, then measures
20 epochs of 10,000 events on random keys (2% deletes), the sequence one
higher each epoch and the watermark on the newest sequence, so it moves
every epoch. Each kind runs with the watermark and without one (which
never lets anything go); a check says both give the same changes.
`bench/ab.py` compared base `6a9991b` (the sweep that looks at every key)
with head `18be277` (the queue; on the branch it is `49f01ec`, which
changes only a comment), 7 alternating runs a side, holding
`bench.lock`.

**The machine was not quiet.** The coordinator was landing branches with
full race suites the whole time: no 60-second check in 45 minutes found
the machine free of `go test` and `scripts/land.sh`, and the load average
was 89.9 at the start of the series, 55.4 to 169.9 during it. So the wall
times are not worth quoting: ab.py found every range overlapping
("no measurable difference") on every step. The CPU times of the process
are less disturbed by other processes, and they say this (ms of CPU for
the 20 epochs, median [range]):

| Step | base CPU | head CPU |
|---|---:|---:|
| scd1 merge, watermark | 731 [671–1004] | 566 [465–694] |
| scd1 merge, none | 388 [331–444] | 346 [340–431] |
| scd1, watermark | 201 [168–227] | 121 [108–160] |
| scd1, none | 124 [97–132] | 124 [103–138] |
| scd2, watermark | 1129 [980–1318] | 919 [801–1088] |
| scd2, none | 740 [618–789] | 732 [605–934] |
| scd2 merge, watermark | 1117 [1029–1290] | 886 [842–1244] |
| scd2 merge, none | 759 [720–952] | 822 [670–1481] |

Paired in each run (the same process, one step after the other), the
watermark cost over no watermark was, in CPU for the 20 epochs:

| Kind | base | head |
|---|---:|---:|
| scd1 merge | 400 [277–610] | 193 [119–275] |
| scd1 | 76 [68–107] | 2 [−22–34] |
| scd2 | 488 [254–569] | 196 [117–327] |
| scd2 merge | 338 [297–523] | 172 [−616–369] |

- **The full sweep costs a visible share of an epoch at 1M keys.** For
  plain SCD type 1 it was about 3.8 ms of CPU an epoch against 6.2 ms
  for the epoch's 10,000 events, about 60% more; for the other kinds
  about 5 to 15 ms an epoch, a fifth to a half of the epoch. It is the
  walk over every place of the keyTable (1M entries of 40 to 100 bytes)
  that costs, not the keys let go.
- **The queue removes it.** Plain SCD type 1 with the watermark falls
  from 201 to 121 ms, the cost of the epoch without one; the CPU ranges
  do not overlap and the medians differ by 40%, so this one passes
  ab.py's bar on CPU. For the other kinds the medians fall by 17 to 23%,
  but the ranges overlap under this load, so no claim is made for them
  beyond the medians. What the watermark still costs them is the work on
  the keys it lets go (a fold and a copy of their kept events), which
  the stage without a watermark never does.
- **Memory.** The queue holds an entry (24 bytes) for each key changed
  within the delay: after a load of 1M keys, until the watermark passes
  the load, about 24 MiB. The peak heap of "scd1 merge, watermark" went
  from 298 to 329 MiB; the other steps did not move by more than their
  range.
- Repeat on a quiet machine before quoting wall times:
  `python3 -I bench/ab.py BASE HEAD 5` with binaries built from the two
  commits (see the header of `bench/cmd/cdcsweep/main.go`).

## Limits

- Typed (`typed/`) AUTO CDC tables cannot declare a watermark.
- A table with a watermark cannot also take `pipelines.state.ttl`.
- As in ADR-0051, a NULL-sequence event is counted as late but never
  reaches the quarantine table.
- The queue holds an entry for each key changed within the delay, and
  stale entries until the watermark passes them; it is counted in the
  state's memory, and is not saved.
- Every plain SCD type 2 table (SQL and `typed`) needs a full refresh once
  after this change.
- An integer watermark is not shown with a value in the dashboard: an
  AUTO CDC table does not record its watermark in its commits.

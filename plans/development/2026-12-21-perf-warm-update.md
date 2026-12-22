# The warm update: writing and checkpointing (2026-12-22)

- **Written** 2026-12-22 for the 25 ms target of the +10k-row warm update,
  after the [baseline under load](2026-12-22-perf-baseline.md).
- **Status** Built on `JacobHaig/perf-warm-update`.
- **Scope** The engine's state save (`engine/state.go`) and the state
  writer and join change log of `internal/dataflow`. No checkpoint format
  change and no ADR: the manifest stays at version 3, and every reader of
  version 2 or 3 already restores a full snapshot that rides in the
  manifest.

## Where a small epoch spent its writes

A probe drove the medallion pipeline of the bench suite (1M page views,
100,000 users) and measured 10,000-row updates into a warm engine. It
recorded each update's allocations, process CPU time, sync calls, the
files that changed and the engine's stage figures, plus CPU, allocation
and block profiles. One update of the base build wrote:

| Object | Count | Owner |
| --- | ---: | --- |
| offset log | 1 | engine |
| file source read set (`.seg`) | 1 | `source/files` |
| table data file, log entry, `_last` hint | 4 × 3 | `table` |
| node state files | 3 | engine |
| commit record (with the state manifest) | 1 | engine |
| event log file, after the commit | 1 (+1 for the idle check) | engine events |

The probe's window ran from publication to commit, so it counted 18 of
these. The bench counts 17. The epoch has one full device flush. The state files and table data
files are deferred writes. The offset log, read set, table log entries
and commit record are ordered: each costs a barrier before its rename.
Every object costs a plain fsync of the file and one of its folder. No
ordering is spare. Each ordered write names, or comes after, data that
must survive a crash before it. The full flush is the commit.

Three of the 18 objects were node state. One was the join's 220 KB
delta, which needs a file. The other two came from the small groups
`views_per_page` (5.5 KB) and `views_per_country` (3 KB):

- `views_per_page` changes every key every epoch. Its "delta" of 5.7 KB
  was larger than its full snapshot of 5.5 KB. That was too large to
  ride in the manifest (4 KiB). The chain grew by one file per epoch
  until it reached 64 KiB.
- `views_per_country`'s 3.3 KB deltas rode in the manifest until the
  node's inline chain reached 16 KiB. After four epochs, each delta needed
  a file. The commit record still carried 17.5 KB of the old base64
  deltas.

Saving allocated about 840 KB an update, measured exactly with every
allocation profiled. Most of it came from buffers that grew for each
delta: the join delta's `bytes.Buffer` and the state writer's chunk
buffer, which started at 4 KiB. The join's change log also copied the
key of every input row (136 KB) although the step's own key slice was
fresh.

Since 2026-12-21, a node whose state counters moved is marked changed
with no output (`movedState`). The counters are reset at the top of every
`Step` (`stateCount.begin`, `expiry.dropped = 0`). A node a split round
skips is not measured. Here it saved only the three nodes with input; the
users table node stayed at its first file.
`TestIncrementalSnapshots` already fails if an empty epoch marks any
stateful node changed. So the counters cause no needless saves.

## What changed

- **A small node rides in the manifest whole.** A full snapshot of at most
  16 KiB (`maxInlineFull`) rides in the manifest like a small delta. A
  node whose last full snapshot was that small is written in full every
  time it changes, with no deltas. In the manifest its state is never
  larger than the 16 KiB chain of inline deltas allowed before, and a
  restore reads one piece. A full snapshot is buffered up to 16 KiB. If
  it grows past that, the file is started and the rest streams into it,
  as before. The node then goes back to deltas.
- **Delta buffers are kept between epochs.** Each runner keeps up to four
  delta buffers of at most 1 MiB. The state writer keeps up to 16 chunk
  buffers for the process. A `sync.Pool` did not work here. A buffer put
  back once an epoch sits in one processor's private slot, and the
  next epoch's goroutines on other processors miss it. Measured with the
  pool, the join delta buffer still grew afresh almost every epoch.
- **The join's change log keeps the step's keys** instead of copying
  them when it is empty, which is the usual case of one step between
  saves. The slice is cut to its length, so a later append copies.

Every write keeps its place in the epoch's sync group. Inline pieces are
in the commit record, which is ordered and then flushed. The state files
that remain are deferred, as before.

## Results

### Per update, exact

The probe ran each update with `RunPipeline` on a warm engine. This keeps
the 5 ms poll out of the figures. It used `GOMAXPROCS=8` and
`GOMEMLIMIT=3GiB`. Every allocation was profiled (`MemProfileRate=1`)
over six updates of each build. No GC ran during the updates.

| Per update | Base `b2f7c43e` | Head |
| --- | ---: | ---: |
| Saving node state (`saveState`), bytes | 842 KB | 63 KB |
| Saving node state, objects | 610 | 535 |
| Keys copied into the join's change log, bytes | 136 KB | 0 |
| Objects written | 21 | 19 |
| Plain fsyncs | 34 | 30 |
| Barriers | 10 | 10 |
| Full flushes | 1 | 1 |

In serve mode, the counts of objects and syncs include the update's
`run_started` and `run_stopped` events. The bench's own counts for the
continuous warm update are in the next table: 17 objects become 15. A
medallion epoch now writes one state file, the join's delta, instead of
three.

### Alternating runs under `bench.lock`

Machine: Apple M5, 10 cores, macOS 26.7.3, Go 1.27.4, `GOMAXPROCS=8`,
`GOMEMLIMIT=3GiB`. External Rust builds kept the one-minute load average
between 29 and 82. The base is `b2f7c43e`, built from a Git archive.
Wall times are under load and are not a claim.

**The probe, five alternating runs per side** (03:47, load 48–60). Each run
loads 1M rows, makes 2 updates to warm up, then 10 measured updates with
`RunPipeline`. The figures are the median of the runs' medians [range].

| Per update | Base | Head | Ranges |
| --- | ---: | ---: | --- |
| Allocated in the checkpoint stage, KiB | 726 [720–751] | 18.5 [12–25] | apart |
| Allocated in the whole update, KiB | 10,234 [10,209–10,276] | 9,366 [9,264–10,917] | overlap (one head run) |
| Objects allocated, whole update | 51,224 [51,179–51,294] | 51,023 [50,980–51,263] | overlap |
| Process CPU, ms | 80.9 [80.0–83.3] | 79.0 [77.6–81.1] | overlap |
| Wall, ms (under load, not a claim) | 87.5 [74.1–96.6] | 74.4 [73.3–84.1] | overlap |

The checkpoint-stage figure comes from the engine's process-wide
counters (`MeasureAllocations`) while nothing else runs. The exact
profile above gives the save's own share.

**`bench/ab.py`, five alternating runs per side** of the full report (1M
rows), 03:48 to 04:09, load 29.5–82.3. Every check passed on both
sides. The step the target names:

| +10,000 rows, running engine (5 ms poll) | Base | Head |
| --- | ---: | ---: |
| Wall, ms (under load, not a claim) | 117 [63–145] | 75 [47–173] |
| CPU, ms (median) | 84 | 82 |
| Per update: objects written | 17 in all 5 runs | 15 in all 5 runs |
| Per update: plain fsyncs | 27 in all 5 runs | 22–23 |
| Per update: barriers | 6 in all 5 runs | 5–6 |
| Per update: full device flushes | 1 | 1 |

`ab.py` found no measurable difference in any step's wall time; all
ranges overlap. Peak heap and resident set did not change measurably.

## Tests

- `TestSmallStateRidesInTheManifest` (engine): a group of 120 keys,
  every key changed every epoch. Its full snapshot is between 4 and
  16 KiB. Across six runs, each with a new engine that restores from the
  manifest, the node has one inline full snapshot of the latest epoch and
  no node file. Its table equals a run from scratch. On the base, the
  first epoch writes a file, so the test fails.
- `TestJoinDeltaAfterSeveralSteps` (dataflow): a join that steps three
  times between saves restores from a full snapshot plus one delta. Its
  next epoch then matches the join that never stopped. This covers the
  change log taking the first step's keys and appending the rest.
- Tests that built tiny states to check deltas now build states larger
  than 16 KiB: `TestStateIsIncremental` (1,000 more users and orders),
  `TestStateCDCIsIncremental` (1,000 keys), the delta cases of
  `TestUnreadableStateAsksForAFullRefresh` (1,000 more people) and
  `TestTheFilesOfAChangedGateCount` (800 more users on the first day). The tests
  that damage a full snapshot (`TestARecomputeWhoseStateDoesNotFit`,
  `TestRefusedStateIsLeftForItsOwnBuild`) damage it where it lies, in the
  manifest or in its file.
- The ACID crash matrix and every other crash test are unchanged and
  pass. `make replay-medium` matched the golden file. `make check` is green.

## Limits

- **CPU time did not move measurably.** The commit and checkpoint path
  is a small share of the warm step's CPU. Its time is mostly waits for
  fsyncs and the device flush. The CPU of the step goes to JSON decoding,
  table encoding and the source's listing of the landing folder.
- **The remaining objects belong to other owners.** The four tables write
  12 of the 16 objects of a continuous-mode epoch, three each. The file
  source writes its read set, and its offset grows by about 320 bytes an
  epoch. In the warm bench, the 5 ms poll lists and stats every landing
  file. That was 15% of the profiled CPU. The event log writes one object
  per flush, and the "no new data" check after each epoch writes another.
  Merging those needs an event-log layout change.
- **The commit record still carries the whole manifest** each epoch, now
  with small nodes' full snapshots (at most 16 KiB each, as the inline
  chains were). A pipeline with many small stateful nodes rewrites that
  many bytes every epoch. An appended manifest would need a format
  version.
- **Node state is saved after the tables commit.** Saving it beside the
  table commits would shorten the epoch's wall time but not its CPU. The
  commit path reads node state during the table commits, so this needs
  its own crash analysis.
- **Group nodes still encode with gob.** About 500 of the 535 objects
  per save are gob encoding of the two groups.

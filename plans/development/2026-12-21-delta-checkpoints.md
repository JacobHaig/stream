# Delta copy checkpoints and clean-up, 2026-12-21

A follow-up to row E1 of the [MVP milestone](2026-12-20-mvp-milestone.md)
and to [the Delta copy](2026-12-20-delta-copy.md). E1 left the copy's
`_delta_log` and data folder growing without end: no checkpoints, and no
data file was ever deleted. Now the copy writes Delta checkpoints and
cleans itself up. The decision is
[ADR-0050](../architecture/2026/2026-12.md#adr-0050--checkpoint-the-delta-copy-every-n-versions-from-a-json-replay-beside-its-log-and-clean-it-up-inside-the-commit)
(Proposed).

## What the user writes

Nothing, for the defaults. Three table properties change them; their
names and defaults are Delta's own:

| Property | Default | What |
|---|---|---|
| `delta.copy.checkpointInterval` | `'10'` | a checkpoint every this many Delta versions |
| `delta.copy.deletedFileRetentionDuration` | `'interval 7 days'` | how long a data file stays after the commit that removed it |
| `delta.copy.logRetentionDuration` | `'interval 30 days'` | how long a log entry stays |

A retention is `'interval <n> weeks|days|hours|minutes|seconds'` or a Go
duration (`'168h'`). `stream validate` refuses an interval below 1, a
retention below one hour, and a value it cannot read.

## How it works

1. **When.** After the copy's log entry, inside the same commit and the
   epoch's sync group, when the latest version is a checkpoint interval
   past the version `_last_checkpoint` names. It also runs when a commit
   finds the copy already at its epoch (a replay), so a maintenance that
   a crash cut short is finished by the next commit.
2. **The checkpoint.** The log replayed to version v: the protocol, the
   metaData, the latest txn, the live files (`add`) and the files removed
   within the file retention (`remove`, tombstones), one action per row
   of `_delta_log/<v>.checkpoint.parquet`, Delta's classic single-file
   checkpoint. `internal/parquet` gained `WriteNested`: structs,
   three-level lists and maps, with repetition and definition levels;
   `Write` and its output are unchanged.
3. **The replay.** The copy cannot read Parquet (no module in the core),
   so it keeps the same replay as JSON in `_stream/snapshot-<v>.json`, and
   builds the next one from the newest snapshot and the at most N log
   entries after it. With no snapshot (a copy written before this change)
   it replays from version 0 once.
4. **Order.** Snapshot, then the checkpoint with `PutIfAbsent`, then
   `_last_checkpoint`: three ordered writes. Each is whole or absent after
   a crash, and each comes after the ones before it, so the hint never
   names a missing checkpoint and a checkpoint never exists without its
   snapshot.
5. **Log expiry.** Delete, oldest first, the log entries and checkpoints
   below the cut: the newest checkpoint that is at or below the oldest
   entry younger than the log retention (by modification time, as Delta
   does it) and at or below the version `_last_checkpoint` named before
   the commit. So the log always starts at a checkpoint an earlier commit
   wrote, and a crash part way leaves a shorter log, never a hole.
6. **Data clean-up.** Delete a `part-*.parquet` file when it is not live
   in the latest version, no commit younger than the file retention
   removed it, and it was written before the retention. The last rule
   also deletes a file no commit ever named (an attempt that a crash cut
   short), and keeps the files of a commit still being written.
7. **Durability (rule 9).** Nothing is deleted on the strength of a write
   of the same commit. A file the current commit removed is protected by
   the retention (at least an hour). The log is cut only at a checkpoint
   that an earlier commit wrote and the hint named before this commit,
   and snapshots are kept down to that version.

## Code

| Package | What |
|---|---|
| `internal/parquet` | `nested.go`: `WriteNested`, `Node` (`Leaf`, `Struct`, `List`, `Map`), `KeyValue` |
| `internal/deltacopy` | `maintenance.go` (properties, when), `checkpoint.go` (replay, snapshot, checkpoint, hint), `cleanup.go` (log expiry, data files); `Config.Maintenance` and `Config.Clock`; commit times from the clock |
| `plan` | `DeltaCopy.Maintenance`, read by `DeltaCopyOf` and so by `CheckProperties` |
| `source/delta` | tests only: parquet-go reads the checkpoints and the nested writer's files |
| `examples/table-delta-copy` | `orders` checkpoints every 2 versions, so the CLI run of `scripts/test-delta-readers.sh` reads a checkpointed copy |
| `scripts/test-delta-readers.sh` | also checks the maintenance crash images and the long run |

## Tests

- `internal/parquet` through `source/delta`:
  `TestNestedParquetReadsBackWithParquetGo` writes structs, lists and
  maps with NULL at each level, empty lists and maps, a NULL list
  element and a NULL map value, with and without gzip, and parquet-go
  reads every value back. `TestNestedParquetRefusesValuesThatDoNotFit`.
- `internal/deltacopy`: `TestACheckpointEveryInterval` (checkpoints at
  5, 10, 15, 20; what one holds; the hint; a restarted sink waits for the
  next interval), `TestTheCheckpointIsTheSameEveryRun`,
  `TestTheCleanUpKeepsWhatAKeptVersionReads` (with a moved clock: files
  removed before the retention are deleted, files live or removed inside
  it are kept, then the log is cut at checkpoint 15 and opens there),
  `TestAFileNoCommitNamesIsDeletedOnlyWhenOld`,
  `TestASnapshotOfAnotherFormatIsRefused`, `TestMaintenanceOf`.
- `source/delta`: `TestTheDeltaCopyMaintenanceSurvivesACrashAtEveryStep`
  runs the copy in sync groups as the engine does, and crashes the
  commit that writes the snapshot, the checkpoint and the hint, expires
  6 log entries, a checkpoint and a snapshot, and deletes 6 data files:
  19 writes and deletes, so 20 crash points (before each and after the
  last), each as a kill, a power loss and a power loss with a torn write
  (60 cases). Each crashed copy is opened as DuckDB and
  delta-rs open it, from `_last_checkpoint` and from the newest
  checkpoint (both must agree, and the hint must name a checkpoint that
  exists), with parquet-go reading the checkpoint and the data files; it
  holds the rows of the epoch before or of the epoch. After the restart
  it holds the epoch's rows, and three commits later the copy has exactly
  the objects of a copy that never crashed.
  `TestTheDeltaCopyStaysBoundedOverManyCommits` runs 160 commits with a
  full refresh at 70, the clock 20 minutes a commit against a file
  retention of an hour and a log retention of two: the copy reads as the
  table every 10 commits, version 0 is gone, and the peak of objects and
  bytes in commits 91 to 160 is no higher than in commits 21 to 90 (51
  objects and 61 KB against 53 and 63 KB).
- `plan`: the properties pass through `DeltaCopyOf`, and bad values are
  refused.
- Outside readers: `bash scripts/test-delta-readers.sh` on 2026-12-21,
  exit 0, 531 checks and no failure, with `deltalake` 1.7.0 (DataFusion
  and PyArrow engines) and `duckdb` 2.0.1: the example project for three
  days and a full refresh through the `stream` command (the `orders`
  copy checkpoints every 2 versions), the 30 crash images of a copy
  commit, the 120 images of the maintenance crash test (60 crashed, 60
  recovered), and the long run at epochs 55, 105 and 160, each after
  checkpoints, a full refresh and the clean-up have run.

## Limits left

- `source/delta`, this repo's own Delta reader, replays from version 0
  and reads no checkpoint, so it cannot read a copy once its first log
  entries expire (30 days by default). DuckDB, delta-rs and the Spark
  family read checkpoints.
- The clean-up runs only when the copy commits a checkpoint. A table that
  stops changing keeps its last removed files and log entries until its
  next commits.
- The engine's ACID crash matrix (`medallion_delta_copy`) runs too few
  epochs to reach a checkpoint at the default interval; the maintenance
  crash matrix is in `source/delta`, with the copy driven as the engine
  drives it.
- The checkpoint has no column statistics (`stats_parsed`) and the adds
  only `numRecords`, as before. No multi-part or V2 checkpoints.
- The snapshot folder `_stream/` is not part of Delta; Delta readers do
  not look there, and a Delta VACUUM passes over folders that start with
  an underscore.
- Spark and Databricks have still not read a copy, and S3 is not tested.

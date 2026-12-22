# Delta copy checkpoints and clean-up with bounded memory

**2026-12-22.** A follow-up to [the Delta copy checkpoints](2026-12-21-delta-checkpoints.md)
and to "What remains" in [the cost of the new operators](2026-12-21-perf-new-operators.md#what-remains),
for milestone M4 (bounded memory). The decision is
[ADR-0069](../architecture/2026/2026-12.md#adr-0069--stream-the-delta-copys-checkpoint-and-clean-up-a-sorted-json-lines-snapshot-row-grouped-checkpoints-and-orphans-found-by-a-merge-of-sorted-streams)
(Proposed).

Before this change, the checkpoint of the copy read its whole JSON
snapshot into maps, sorted every file, built one `[]any` row per action
and wrote one row group built in memory. The clean-up put the name of
every live file and tombstone in a map. The memory of both grew with the
number of files of the table.

## What changed

1. **The snapshot is JSON lines, sorted by path (format 2).** A header
   with the protocol, the metaData and the txns, one line per live file
   or tombstone sorted by path, and an end line that counts the files
   (`internal/deltacopy/snapshot.go`). A snapshot without its end line,
   out of order, with a path twice, with a field the copy does not write,
   or of format 1 is refused with an error that asks to delete the copy
   (rule 11). The file lines are read with `encoding/json/jsontext` and
   written by a small encoder, so a line costs no allocation.
2. **The next snapshot is a merge of two sorted streams.** The entries
   after the newest snapshot are replayed into a map of what they change.
   Each entry's `commitInfo` line, which lists every live file, is passed
   over without being held. The old snapshot is read a line at a time
   and merged with the sorted changes into the new one, which is written
   as it is made: `putStream` (`stream.go`) pipes it into the bucket's
   `Put`. A snapshot of the version itself, left by a run that a crash
   cut short, is kept as it is.
3. **The checkpoint is written in row groups.** `internal/parquet` gains
   `NestedWriter` (`Add`, `Flush`, `Close`): it holds one row group, and
   the footer keeps a few numbers per column of each group. `WriteNested`
   is built on it and writes the same bytes as before (checked against
   the base for both codecs). The checkpoint flushes a row group every
   `Maintenance.CheckpointGroupRows` actions (default 16,384, a Go
   setting, not a table property). A leaf now encodes its value when the
   row is added, and a leaf value may be a pointer (`*string`, `*[]byte`,
   `*int64`, `*int32`, `*bool`, a nil pointer is NULL). So the checkpoint
   reuses one row of each kind that points into the line just read, and
   boxes nothing per row. One gzip writer is reused for the file.
4. **Orphans are found by a merge.** The clean-up reads the new snapshot
   again beside the listing of `part-*` files. Both are sorted by key, so
   it compares them as it reads them and deletes each orphan as the
   listing yields it, in key order as before. Every backend yields objects
   it has already read (a folder's entries, a page, a copy of a map), so a
   delete does not disturb the listing.
5. **A digest instead of a second list.** The old clean-up also kept the
   live files the sink holds. Now the checkpoint computes a digest of the
   live paths it writes (count, sum and sum of squares of 64-bit
   `maphash` values, so the order does not matter). The maintenance
   compares it with the digest of the sink's live files before anything
   is deleted. If they differ, it fails and deletes nothing.

The writes and deletes and their order are unchanged: snapshot, checkpoint
with `PutIfAbsent`, hint, log expiry, old snapshots, data files. The
checkpoint now lists files by path, adds and tombstones interleaved.
Readers do not depend on the order of rows.

## Measurements

Apple M5, Go 1.27.4, GOMAXPROCS=8. Base `8691b7b0`, head this branch,
each with the same `BenchmarkDeltaMaintenancePeak` (`maintenance_peak_test.go`)
and its own `maintenance_peak_adapter_test.go`. The copy has 100,000 data
files and was checkpointed at version 0. Version 1 replaced 1% of them,
and 1% more files are named by no commit. *Maintain* is the whole
maintenance of version 1. *Checkpoint* is the snapshot, the checkpoint
and the hint. *Cleanup* finds and deletes the 1,000 unnamed files after a
checkpoint that is not measured. The log and snapshots are in a local
folder with no fsync. The data files are names in a sorted list the
bucket lists one at a time, as S3 does. So the peak is what the copy
holds, not what a listing of a folder holds.

Five alternating runs per side, under `bench.lock`. Each cell is
median [minimum–maximum]. The load average was 9.9 to 13.5. *CPU* is
`getrusage` user plus system time of the whole process, every thread,
during the measured step only, per operation. *Peak* is the most heap
that objects held during one run above what they held before it. It is
sampled every 20 µs with GOGC=10, in a separate process.

| Process CPU, ms/op | Base | Head | Ranges |
|---|---:|---:|---|
| Maintain | 463.5 [431.4–518.7] | 341.6 [298.9–372.4] | apart |
| Checkpoint | 438.0 [423.8–469.0] | 247.9 [235.4–311.1] | apart |
| Cleanup | 11.6 [10.6–23.8] | 66.0 [65.2–86.3] | apart, slower |

| Peak heap, MiB | Base | Head |
|---|---:|---:|
| Maintain | 80.26 [76.45–84.62] | 6.68 [6.60–7.16] |
| Checkpoint | 80.27 [74.93–80.27] | 6.65 [6.59–6.67] |
| Cleanup | 3.34 [3.32–3.34] | 0.06 [0.06–0.06] |

| B/op | Base | Head |
|---|---:|---:|
| Maintain | 525,433,971 | 18,394,974 |
| Checkpoint | 521,897,888 | 18,302,822 |
| Cleanup | 3,530,424 | 84,238 |

| allocs/op | Base | Head |
|---|---:|---:|
| Maintain | 1,633,184 | 25,214 |
| Checkpoint | 1,632,837 | 25,067 |
| Cleanup | 274 | 90 |

B/op and allocs/op are medians; every pair of ranges is apart. Wall
time, **under load, not a claim**: Maintain 329.9 [306.5–383.0] against
369.0 [288.3–446.0] ms, ranges overlap.

The clean-up alone takes more CPU, because it reads the snapshot again,
where the base used the maps the checkpoint had just built. The whole
maintenance takes less CPU.

### The peak does not grow with the table

Single runs of the same benchmark with `DELTA_PEAK_FILES`, peak heap in
MiB:

| Files | Base Maintain | Head Maintain | Base Cleanup | Head Cleanup |
|---:|---:|---:|---:|---:|
| 10,000 | 8.39 | 4.50 | 0.39 | 0.06 |
| 100,000 | 80.26 | 6.68 | 3.34 | 0.06 |
| 400,000 | 324.0 | 9.07 | 13.51 | 0.06 |

The head's checkpoint still holds the changes since the last checkpoint,
which are 1% of the files here (100, 1,000 and 4,000), and the collector
leaves up to 10% of a live heap that holds the benchmark's own 400,000
names. The rest is the row group, the gzip writer and two 64 KiB buffers.

### The 1% update of 1M files

`BenchmarkDeltaMaintenance` (in-memory bucket, two runs each, the case
of the earlier report):

| Case | Base B/op | Head B/op | Base allocs/op | Head allocs/op |
|---|---:|---:|---:|---:|
| Checkpoint, Update1pct | 3,220,304,304 | 266,973,012 | 10,137,943 | 59,904 |
| Cleanup, Update1pct | 121,229,896 | 64,720,064 | 4,122 | 56 |

What is left on the head is the in-memory bucket's: its `Put` reads each
object whole, and its `List` copies the information of all 1,010,000
objects.

### Reproduction

```sh
work=$(mktemp -d)
mkdir "$work/base"
git archive 8691b7b0 | tar -x -C "$work/base"
cp internal/deltacopy/maintenance_peak_test.go internal/deltacopy/cputime_*_test.go "$work/base/internal/deltacopy/"
# and a base adapter: benchCheckpoint = listSnapshots, rebuild, expire,
# snapshot, writeCheckpoint; benchCleanup = deleteDataFiles.
(cd "$work/base" && go test -c -o "$work/base.test" ./internal/deltacopy)
go test -c -o "$work/head.test" ./internal/deltacopy
GOMAXPROCS=8 "$work/head.test" -test.run '^$' -test.bench '^BenchmarkDeltaMaintenancePeak$' -test.benchtime 5x -test.benchmem
DELTA_PEAK=1 GOMAXPROCS=8 "$work/head.test" -test.run '^$' -test.bench '^BenchmarkDeltaMaintenancePeak$' -test.benchtime 2x
```

A wrapper per build ran each step in its own process and printed the
table `bench/ab.py` reads. `bench/ab.py` alternated them five times.

## Tests

- `internal/deltacopy`: `TestASnapshotReadsBackWhatItHolds` (every
  field, JSON escapes in paths and stats, partition values, sorted
  output), `TestADamagedSnapshotIsRefused` (no end line, a line cut
  short, a wrong count, out of order, a path twice, an unknown field, no
  path, a line of another kind, a number that is not whole, format 1,
  not a snapshot, another version), `TestASnapshotMergesTheEntriesAfterIt`
  (changes in place by path, expired tombstones dropped, a `commitInfo`
  line of 30,000 files passed over), `TestTheCleanUpDeletesAsItLists`
  (3,007 files: every unnamed old file goes, every named one and a file
  in a subfolder stay), `TestTheCleanUpNeedsEveryLiveFileInTheReplay`
  (a live file the replay does not hold: an error, nothing deleted),
  `TestAStreamedPutIsWholeOrAbsent`, and
  `TestTheCheckpointIsTheSameEveryRun` (now five row groups, the same
  bytes five times). The tests of when checkpoints are written and what
  the clean-up keeps pass unchanged.
- `source/delta`: `TestNestedParquetRowGroupsReadBackWithParquetGo`
  (three row groups, values through pointers that change after each
  `Add`, nil pointers as NULL, both codecs). The long run
  (`TestTheDeltaCopyStaysBoundedOverManyCommits`) now writes row groups
  of three actions and checks that its last checkpoint has the expected
  number of row groups (at least two) and rows. So the readers of its
  images read checkpoints in several row groups. The crash matrix
  (`TestTheDeltaCopyMaintenanceSurvivesACrashAtEveryStep`, flat and
  nested, 20 crash points as a kill, a power loss and a torn write) is
  unchanged and passes.
- Outside readers and services: see the report of the run below.

## Limits left

- The checkpoint holds the changes of the entries since the last
  checkpoint. A full refresh removes and adds every file, so the
  checkpoint after it holds a change per file. An external sort of the
  changes would bound that too.
- S3 and Azure `Put` read each object whole before they send it
  (`storage/s3`, `storage/adls`). So on those backends the snapshot and
  the checkpoint are each in memory once, as bytes. The local and
  in-memory backends, and Azure's `List`, also hold a whole listing of
  the folder. Streaming them belongs to the storage package.
- Each checkpoint reads its snapshot three times: to merge, to write the
  checkpoint, and to clean up. On object storage that is two more GETs
  of a file of about 200 bytes per data file.
- A copy that was checkpointed before this change has a format 1
  snapshot. Its next checkpoint fails and asks to delete the copy, which
  stream then writes again.
- `CheckpointGroupRows` is a Go setting of `deltacopy.Maintenance`, not a
  table property.
- The peak was measured on this Mac only, under load, by sampling. A
  short spike between two samples is not seen.

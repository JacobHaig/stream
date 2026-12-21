# One write-ahead record per epoch: prototype, crash tests and cost

Roadmap item: D4, option B of the [ACID plan](2026-12-10-acid.md) §11.3.
This is a report of results and a proposal. It ratifies nothing and changes
no format. Only this report is on main. The prototype
(`internal/proto/commitlog/`, last commit `c8fdd32`) was on the local branch
`JacobHaig/stream-commit-log`, which was not pushed and was retired on
2026-12-21. Main never carried the code: whoever takes up D4 again
starts from this report, not from that tree.

## In short

- **The idea works, with one correction.** An epoch can commit with one
  synced record, and recovery rebuilds every other object from it. The
  crash tests found no failure after recovery. But the plan said the length
  in `AddFile.Bytes` is enough to find a damaged file. It is not: a file can
  have the right length and the wrong bytes. Repair needs a checksum.
- **On this Mac it does not reach the target.** A 10k-row update into 1M
  rows takes 27.6 ms with the record and 28.9 ms without. The target is
  25 ms.
- **Where every object needs its own full sync, the saving is large.** With
  that emulated on the Mac, the update falls from 131.8 to 40.8 ms. This is
  not a measurement of Linux or Windows. The record has not been run there.
- **The fast form has a price.** Until recovery runs after a power loss, a
  reader that does not know about the record can fail, or can read wrong
  rows with no error.
- **Recommendation: do not integrate yet.** First measure on Linux and
  Windows, then decide on a checksum in the table format. Both come before
  an ADR.

## What the prototype does

The real engine runs unchanged on a bucket that holds back the writes of an
epoch. When the engine writes its commit record, the bucket does this:

1. It writes one record with the contents of every object, and waits for
   the flush. The epoch is now durable.
2. It writes the objects themselves, with no sync ("apply").
3. Every few epochs it syncs those objects, then deletes the old records
   ("settle").
4. When it opens, it compares the objects of each remaining record with
   their checksums, and writes again those that differ.

Objects over 4 MiB are written and synced first, and the record only names
them. There is a second form, **ordered apply**, that writes the objects in
step 2 in order, as the engine does today.

## Crash tests

The tests run real epochs, build the disk images a power loss could leave,
recover each one, and compare the tables with a run that had no crash. The
model is stricter than `crashfs`. Each write that was not synced can be
lost, cut short, filled with zeros or whole, independently of the others.

The full run checked every image (`COMMITLOG_EVERY=1`, `-race`,
`GOMAXPROCS=2`, 351 s). The default run checks 1 image in 17.

| Case | Images | A reader failed before recovery | Failed after recovery |
|---|---|---|---|
| Append | 1,809 | 730 | 0 |
| Append, ordered apply | 1,380 | 0 | 0 |
| AUTO CDC | 1,218 | 460 | 0 |
| Full refresh | 1,898 | 750 | 0 |
| Managed tables | 3,563 | 1,264 | 0 |
| A second crash, during recovery | 912 | not checked | 0 |
| Large objects, named by the record | 1,454 | not checked | 0 |

Three deliberate mistakes were each caught: to apply before the flush
returns, to delete a record before its objects are synced, and to trust the
length of a file. A fourth, to forget which records are settled, was **not**
caught by the image matrix in 1,873 images. A direct test covers it
(`TestDroppedTableStaysDropped`).

Across 12,234 simulated images, recovery restored the expected tables.
Before recovery, reads failed in 3,204 of 8,488 images with unsynced
apply. A zero-filled page could also return incorrect rows without an
error. No test cut the power of a real machine.

## Cost

Each trial is its own process. The protocols take turns. A trial loads the
rows, makes 2 updates to warm up and then 8 measured updates of 10,000
rows. The time runs from the moment the file appears until the engine
reports the commit, as in the benchmark suite. The figures are the median
and range of the trial medians.

- Machine: Apple M5, macOS, Go 1.27.4, 10 cores, no memory limit. Load
  before the run was 2.4, so the machine was quiet but not idle.
- Base: `cce691d`. Start 2026-12-17 18:42:36 UTC, finish 18:44:20 UTC.
- 1M rows in 100 files, 100,000 users, 5 trials of each protocol.
- All 25 trials ended with the same rows: checksum `f2917265ec54c48c`.

### Native macOS

| | Today | Record | Record, ordered apply |
|---|---|---|---|
| **Update, ms** | **28.9** [28.5–42.3] | **27.6** [26.1–28.3] | **30.0** [29.6–31.3] |
| Epoch only, ms | 24.7 [24.4–38.4] | 23.1 [21.6–24.5] | 25.8 [25.2–27.6] |
| Record and flush, ms | – | 7.7 [7.3–8.5] | 7.9 [7.6–8.3] |
| Apply, ms | – | 3.2 [2.9–3.6] | 5.7 [5.2–5.8] |
| Full syncs / barriers / plain syncs | 1 / 6 / 26 | 1 / 1 / 2 | 1 / 4 / 28 |
| Settle, for each epoch, ms | – | 4.1 [3.8–4.4] | 4.3 [4.1–4.3] |
| Peak RSS, MiB | 605 [518–643] | 622 [579–676] | 648 [626–683] |

Settle is **not** in the update time. The test ran it between updates. With
it, the record costs more work for each epoch than today (27.6 + 4.1 ms
against 28.9 ms). A pipeline that never rests may gain nothing on a Mac.

### Emulated: a full sync for each object

Linux and Windows have no barrier, so each object needs its own sync there.
This run makes the Mac do the same. It shows the direction and the number
of syncs. It does not predict the time on those systems.

| | Today | Record |
|---|---|---|
| **Update, ms** | **131.8** [127.1–137.1] | **40.8** [40.5–42.6] |
| Full syncs | 27 | 3 |
| Record and flush, ms | – | 15.7 [14.8–15.8] |
| Apply, ms | – | 5.3 [5.1–5.5] |
| Settle, for each epoch, ms | – | 49.5 [38.9–52.9] |
| Peak RSS, MiB | 617 [600–641] | 631 [552–686] |

Settle is large here, so the record moves much of the sync cost out of the
update and does not remove it.

### A small run

20,000 rows, 2 cores, a 768 MiB limit, 3 trials, 18:44:28 to 18:44:51 UTC,
all with checksum `10972362290092f5`. Native: 38.4 [37.1–41.7] ms today,
33.1 [32.7–35.5] with the record, 35.4 [34.2–36.8] with ordered apply.
Emulated: 152.2 [143.5–153.8] ms and 51.4 [51.2–51.4] ms. Peak RSS was 50
to 56 MiB.

## What it would take to reach 25 ms

On the Mac the update needs to lose another 2.6 ms. This is where the
27.6 ms go. The parts are medians, so they do not add up exactly:

| Part | ms |
|---|---|
| Record and flush | 7.7 |
| Compute | 6.9 |
| Outside the epoch, such as noticing the file (the engine looks every 5 ms) | about 4.5 |
| Apply | 3.2 |
| Plan | 2.3 |
| Encode the tables | 2.1 |

The steps below are ideas, and the figures in them are arithmetic. None was
built.

- **Report the commit before apply.** This would take off about 3.2 ms and
  give about 24.4 ms. Every reader would then have to read through the
  record, which is the largest change in this list.
- **Wake up when a file arrives, and do not look every 5 ms.** This needs no
  format change and helps today's protocol too.
- **Make the record smaller.** It is 1,340 KiB for each update, and those
  bytes are written twice. How much of the 7.7 ms depends on the size was
  not measured.

On Windows the last figure is 53 ms, with 35 to 38 full syncs. The record
removes most of those syncs. Whether that gives 25 ms is not known.

## Risks to decide on before integration

1. **Readers before recovery.** With unsynced apply, a reader that opens a
   table after a power loss and before recovery failed in 3,204 of 8,488
   images. Worse, a page of zeros in a column that uses one byte for each
   value reads as wrong rows with no error
   (`TestZeroedPageReadsAsWrongRows`). The table format needs a checksum for
   each file, or every reader must find the record and recover first. Either
   one changes the table format. ADR-0023 allows that, but an old binary
   must refuse such a table with a clear error. Ordered apply has no such
   problem, but at 1M rows it was no faster than today on the Mac, and it
   keeps the syncs for each object on Linux and Windows.
2. **A version can be taken twice.** After a power loss, another writer such
   as Optimize can take a table version that the record also holds. The
   prototype stops with `ErrConflict` and cannot repair itself
   (`TestConflictAfterTheRecord`). A real version must move the epoch to the
   next version and record that durably, or keep other writers out.
3. **Apply must wait until the flush returns.** To put it after an ordered
   write is not enough.
4. **Sinks outside the record** need the plan of the epoch on disk before
   they commit. That costs one more flush.
5. **Drop and vacuum** must settle first, and the mark that says what is
   settled must be durable. If not, recovery brings a dropped table back.
6. **Settle needs a place to run.** The test ran it between updates. A real
   version has to run it in the background or in larger groups, and has to
   limit how many records can wait.
7. **Scope.** One pipeline uses one record log. Settling on Windows is not
   written. S3 and memory storage gain nothing, because they have no flush
   to save.

## Proposed order of work

1. Build the measurement again (the prototype ran it as `epochcost -rows
   1000000 -files 100 -users 100000`) and run it on Linux. Write the settle
   step for Windows, because the prototype built only on Unix, and run it
   there. Stop here if the gain is small.
2. Decide on a checksum for each data file. It is useful without the record
   too, because it turns silent damage into an error.
3. Decide how an epoch moves to another version, and what keeps other
   writers out.
4. Write the ADR. It replaces the part of ADR-0011 that orders the objects
   of an epoch.
5. Integrate in `engine` and `storage`, and run the existing crash tests and
   these against it.

## Notes for whoever integrates this

- The prototype added only new files, from `cce691d`. Main has changed
  how the engine saves state since then, so a new prototype must run the
  crash tests again.
- `make check` was not run. The prototype's branch ran `go vet`, gofmt, the short-name
  check, the build without C, and the race tests of its own package.
- The full crash run was made on commit `031a5b0`. Later commits change only
  the measuring command and this file.
- At the prototype base, the production crash matrix gave each image
  a new URL, which triggered recomputation. The subsequent test fix
  checks replay at the original URLs and recomputation at changed URLs.
  Keep both checks when testing a future protocol.

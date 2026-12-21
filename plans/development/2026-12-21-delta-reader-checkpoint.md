# stream's Delta reader starts from the latest checkpoint, 2026-12-21

A follow-up to [the Delta copy checkpoints](2026-12-21-delta-checkpoints.md).
The copy now writes classic checkpoints and expires log entries older than
its log retention, but `source/delta`, stream's own Delta reader, replayed
the log from version 0. So it could not read a copy, or any Delta table,
once the first log entries had expired. DuckDB and delta-rs could. Now
the reader starts from a checkpoint. The decision is
[ADR-0052](../architecture/2026/2026-12.md#adr-0052--read-delta-checkpoints-in-sourcedelta-with-parquet-go-classic-ones-only-and-refuse-v2-checkpoints-by-name)
(Proposed).

## How Parquet is read

`source/delta` is the connector boundary where ADR-0015 already approves
`github.com/parquet-go/parquet-go` for reading Delta, and it reads the
data files with it. The checkpoint is read with the same library, into a
struct of the columns the reader needs. No module is added, `go.mod` is
unchanged, `scripts/check-modules.sh` passes, and `internal/parquet` (the
core's own writer) needs nothing new.

## How it works

1. **Which checkpoint.** To open the table at a version without a
   snapshot it remembers, the reader reads `_delta_log/_last_checkpoint`
   and lists the log from the version the hint names. It lists the whole
   log when the hint is missing, cannot be read, names a version past
   the one wanted, or nothing complete is found from it on (the hint
   names a checkpoint that is gone). It takes the newest complete classic
   checkpoint at or before the version: `<v>.checkpoint.parquet`, else
   every part `<v>.checkpoint.<part>.<parts>.parquet` of a multi-part
   one. An incomplete multi-part checkpoint is passed over.
2. **The replay.** The checkpoint gives the live files (`add`), the
   protocol and the metaData. Then the JSON entries after it are replayed
   as before. With no checkpoint the replay starts at version 0.
3. **The newest version.** The listing for the newest commit also starts
   at the hint, so a long log that is never cleaned up is not listed
   whole on every start. A hint past every commit is stale, and the log is
   listed again from the start.
4. **Refusals.** What the log is refused for, the checkpoint is too:
   deletion vectors, unknown reader features, column mapping, a path
   outside the table, a missing size, a missing or second protocol or
   metaData, and a damaged Parquet file. V2 checkpoints
   (`<v>.checkpoint.<uuid>.json|parquet`) are passed over. If the table
   cannot be read without one, the error names it. A classic-named
   checkpoint with `sidecar` rows (a V2 one) is refused.
5. **Offsets.** A checkpoint does not say which versions before it changed
   the rows. A snapshot built from one keeps the checkpoint's version, and
   `Latest` replays the log from the offset when the offset is before the
   checkpoint, so that it reports no change when there is none. From the
   beginning, an empty table still has nothing to read. A remembered
   snapshot whose next entries have expired is replaced by one built from
   the newest checkpoint. An offset whose entries have expired, with no
   checkpoint at or before it, cannot be read again. The error says the
   history has expired and asks for a full refresh.

## Tests

- `source/delta/checkpoint_test.go`, checkpoints written by parquet-go:
  - `TestReadsFromTheNewestCheckpoint`: a log whose entries 0 to 2 are
    gone, with checkpoints at 1 and 3, read from the start and from an
    offset by a new source. The cases: the hint names checkpoint 3; **no
    hint**; the hint is **stale** in four ways (it names an older
    checkpoint, a checkpoint that does not exist, a deleted checkpoint
    with the log cut past it, or a version past the log); and a hint that
    cannot be read.
  - `TestOffsetsAcrossACheckpoint`: `Latest` from before a checkpoint is
    exact for a rewrite (no change) and for a change. An empty table has
    nothing to read. An expired offset asks for a full refresh.
  - `TestARememberedVersionPastItsLogGoesOnFromACheckpoint`.
  - `TestMultiPartCheckpoints`: two parts are read. An incomplete
    checkpoint is passed over for the older one, and with a gap the
    error names the missing version.
  - `TestV2CheckpointsAreRefused`: a UUID-named checkpoint is passed
    over. With a gap, the error names "V2 checkpoint of version 4". A
    sidecar is refused.
  - `TestCheckpointRefusals` (deletion vector, reader feature, no metaData,
    two protocols, a path outside the table, no size, a damaged file),
    `TestParseCheckpointKey`.
- `TestReadsADeltaRSCheckpoint`, done-when (c): `testdata/delta-rs-checkpoint`
  is a table that delta-rs 1.7.0 wrote, partitioned by a string with NULL
  values, with a delete and an update that rewrite files, a checkpoint at
  version 3, two more commits, and `cleanup_metadata`. Its log starts at
  the checkpoint. `testdata/make_delta_rs.py` writes it and
  `delta-rs-checkpoint.json`: the 12 rows that delta-rs and DuckDB 2.0.1
  both read (the script fails if they disagree). stream reads the same
  rows from the start, and the changes of versions 4 and 5 from offsets.
- `copy_maintenance_test.go`, done-when (a) and (b): `openDelta`, which
  opens a copy as DuckDB and delta-rs do, now also reads it with this
  package's reader and fails unless the rows are the same. So every one of
  the 60 crash images of `TestTheDeltaCopyMaintenanceSurvivesACrashAtEveryStep`
  (and the copy after each recovery) and the long run of
  `TestTheDeltaCopyStaysBoundedOverManyCommits` (version 0 gone) are read
  by stream with the same rows. The long run also follows the copy as a
  pipeline does: it reads every 3 commits, starts a new source from its
  offset every 9, and matches the table each time, across 160 commits,
  the clean-up and the full refresh. With checkpoint lookup switched off,
  the crash test fails with "version 0 is missing".
- `scripts/test-delta-readers.sh`, done-when (b): a second project reads
  each of the example's six copies with `read_delta` after each run (three
  days and a full refresh). `delta-readers.py stream` checks that its
  rows are the rows `stream show` gives, which DuckDB and delta-rs are
  also checked against. The `orders` copy checkpoints every 2 versions.
  On 2026-12-21: exit 0, 555 checks and no failure (531 as before, plus
  the 24 `stream read_delta` checks); after the merge of main with the
  nested copies, exit 0, 1024 checks and no failure, 24 of them
  `stream read_delta`. With `deltalake` 1.7.0 (DataFusion
  and PyArrow engines) and `duckdb` 2.0.1.
- `make check` on 2026-12-21: "All checks passed." (gofmt, vet, short names, CGO-free build, module check, `go test -race ./...`).

## Limits left

- V2 checkpoints are not read. A table whose history is only in a V2
  checkpoint is refused, with an error that names it.
- A pipeline that reads a Delta table less often than the table's log
  retention (30 days by default) needs a full refresh. A range whose
  entries expired under a running source is not rebuilt from two
  snapshots.
- A column that Delta added before the checkpoint at a place other than
  the end gets the place the checkpoint's schema gives it. A replay from
  version 0 moved it to the end, so a pipeline started on an older
  binary sees a schema change once.
- The checkpoint's column statistics and `partitionValues_parsed` are not
  read. Files are not skipped by statistics.
- Parquet cannot tell an empty `readerFeatures` list from a missing one.
  In a checkpoint, both are read as empty.
- Nested types (array, struct, map) are not read; this is unchanged from
  main and is its own task. The reader refuses them in two places:
  - `source/delta/schema.go`, `parseSchema`: a field whose `type` is a
    JSON object, not a string, gives `column %q has a nested type, which
    is not supported`. It runs from `describe` for every metaData action,
    from a JSON commit or from a checkpoint (`loadCheckpoint`). The
    `kinds` map and `deltaColumn` know only types that are not nested.
  - `source/delta/read.go`, `openFile`: a stored column that is not a
    leaf, or is repeated, gives `column %q is nested in the file`. The
    `fileReader` reads one flat column chunk per column (`next`, `fill`)
    and `converter` maps one physical value to one row value, so nested
    values need a reader that rebuilds them from repetition and
    definition levels.
  For the nested copies of main (`copy_nested_test.go`), `openDelta` in
  `copy_maintenance_test.go` checks that the reader refuses with the
  `schema.go` error; the flat copies keep the full row comparison.

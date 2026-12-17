# Release review, 2026-12-17

Reviewed `91dcb01` against the [roadmap](2026-12-14-roadmap.md) and the
[parallel plan](2026-12-17-parallel-work.md). The browser test
(`f461d3a`) and guarantee tests (`2b14205`) are present. The D4 report
from `c2f5a60` landed separately in `37c7db0`. The prototype stays isolated.

**P6's agreed migrations are in place. P8 remains open.** No milestone
automatically becomes a requirement for 1.0. The owner chooses the scope
and the compatibility promise. [ADR-0023](../architecture/DECISIONS.md)
still applies.

## What changed for callers

| Earlier use | Current public API | Evidence |
| --- | --- | --- |
| Dynamic snapshot, preview and epoch readers | `table.Read` with optional `Limit` and `AtEpoch`. The limit counts copies. The writer selects a version of the whole table. `stream.ReadSnapshot` still exposes a map in `Rows`. | `TestReadAtEpochWithLimit`, `examples/table-read-back` |
| Typed snapshot or batch | `table.ReadTyped[T]` returns one weighted entry per distinct row. Expand copies explicitly if needed. | `examples/go-typed` |
| Dynamic epoch changes and typed changes | `table.Changes[T]` starts after a table version. Use `row.Row` for dynamic data. `AtEpoch` restricts changes to that writer. Expired history can fail. | `TestRowChangesExpired`, `TestChangesKeepQuarantineOffsets`, new `TestTypedChangesResumeAtEpoch` |
| `table.Compact` | Check the errors from `Optimize` and then `Checkpoint` independently. Each can write its own maintenance version. | `TestTypedMaintenance` and the two-writer replay test above |
| Separate file schema options and skip callback | `files.Evolve(mode, policy)`, `IngestMode(Permissive)`, `SkipBad(unit)`, optional `ReportSkippedTo`. Sampling sends no reports. A replay can repeat them and a reporter error fails the read. | `TestStrictModeCommitsNothing`, `TestSchemaPolicy`, new `TestSkippedRecordReportFailureOnReplay` |
| Folder loading, refresh and CSV options | `pipeline.LoadSQLDir` or `sqlproject.LoadDir` with pipeline options, `plan.RefreshPolicy`, shared `format.CSVDelimiter` | `5bbc760`, `99005d5`, `c552334`, SQL and definition-change examples |

I checked the public docs and Go callers for retired names, including
`RowChunks`, `RowPreview`, `SnapshotBatch`, `SkipBadRecords` and the old
file timers. Timing now lives under `internal/filetiming`. The README
mentions `Compact` only to explain migration. The root ingestion options
are distinct from the lower-level file options. Protocol tests passed for
old tables, unsupported reader and writer versions, and pre-watermark
file offsets. These checks exercise refusal, not automatic migration.

`go run ./internal/tools/apisurface` listed 3,308 names in 23 packages.
This counts declarations, including fields, and excludes benchmarks and
examples. It cannot decide what to support. In particular,
`typed.Pipeline.Build` and `plan.Program.NewGraph` return
`*internal/dataflow.Graph`. External callers can use inferred values but
cannot import that package to name the type. Decide whether those methods
are supported entry points before promising compatibility. That decision
does not require changing the P6 migrations above.

## Evidence against the milestone tests

- **M1, partial.** `TestEventLogOfTenThousandEpochsIsSmall` checks object
  count, reads and seeks on a synthetic in-memory log. It does not bound
  bytes for a single long update. `TestSecondEngineIsRefused` and
  `TestRunWarnsOfItsDrives` cover lease contention and simulated drive types.
  The [scheduler results](2026-12-17-scheduler-reliability.md) and
  [local listing comparison](2026-12-17-listing.md) leave native automated
  Windows and Linux suites, Windows sharing, and actual SMB/NFS durability
  and listing checks open. Cross-builds cannot show freedom from flakes.
- **M2, partial.** The [orders project](../../examples/guarantees/README.md)
  puts the contract and gate in SQL and the budget, freshness and capture
  in YAML. The literal all-YAML criterion differs from the implementation.
  The [binary tests](2026-12-17-guarantee-evidence.md) exercise validation,
  refusal, pause, alerts and recovery. A version joins today's column
  trace to version-wide reads by source name. Capture can have permanent
  gaps on write failure and extra files after failed cleanup. A refused
  epoch can leave planned offsets and lineage. Editing an input in place
  breaks replay. A full refresh needs the original history to keep old rows.
- **M3, open.** Run five alternating pairs at full size with
  `bench/ab.py` against the chosen baseline and candidate. Check all runs
  passed and every step appeared on both sides. Record medians, ranges and
  limiting costs for load (600 ms), warm +10k (25 ms), edit recompute
  (500 ms) and AUTO CDC peak heap (500 MiB). The D4 prototype missed
  25 ms on the Mac. Neither that comparison nor the [key measurements](2026-12-17-key-encoding.md)
  establish the four results on the release candidate.
- **M4, partial.** The [AUTO CDC measurements](2026-12-17-columnar-state.md)
  met the heap threshold on one Mac and report RSS separately. The
  Windows comparison remains open. Small recompute tests compare table
  contents and events. The shared-memory trials compare checksums. Neither
  proves byte-identical output on a file larger than RAM. Compare the same
  output representation across paths and record process RSS, input size,
  RAM and the soft limit. Operator state, keys and sinks without staging
  can exceed it. The columnar checkpoint experiment remains separate.
- **M5, supported scope.** The roadmap records three live Chromium runs
  for single-file SQL projects, including conflicts and restart.
  `TestServeEditorBrowser` skips without `STREAM_CHROMIUM`. The reported
  320-pixel run used emulation. Saving SQL alone still needs a restart.
- **M15, open.** The current checks cover migrations. They establish no
  release-candidate replay result. The roadmap calls for a release check
  against the [replay oracle](../../bench/replay/README.md).

## Decisions for the owner

1. Name the required milestones and supported platforms for 1.0. If M2 is
   included, decide whether the SQL/YAML split and version-wide file lists
   meet its acceptance test, or require YAML declarations or saved column
   traces. Decide whether capture errors may leave gaps.
2. For M2, resolve proposed ADRs 0017–0021 and 0025. In particular,
   decide whether [quarantine history](2026-12-16-quarantine-provenance.md)
   may expire or each live copy needs a durable admission epoch, how
   contracts apply to retained rows, whether one epoch of budget overshoot
   and CPU/memory estimates suffice, whether freshness alerts alone suffice,
   and whether retrying the entire file is acceptable. ADR-0022 is superseded.
   Separately, ADR-0024 proposes a lease that can lapse during a long pause.
   Decide if that guard suffices for shared checkpoints.
3. Define what replaces ADR-0023. Cover public Go signatures, SQL,
   `stream.yaml`, HTTP and metrics, table protocol and data files,
   source offsets, checkpoints and operator state. Specify upgrade,
   downgrade and migration expectations, including when a full refresh
   may be required. Existing examples include older quarantine tables
   and downgrading from state manifest v3. Decide whether a later type
   widening may recompute earlier `new_data_only` rows.
4. After the owner selects scope and accepts the written promise,
   the proposed P8 sequence ends with an authorized `v1.0.0` tag.
   This review changes no ADR, workflow, release policy or tag.

## Checks run here

Go 1.27.4, darwin/arm64. Focused race tests passed in both packages
and twelve example packages. Engine, browser, platform and benchmark
evidence above comes from existing code and reports. No full-suite run
or new performance measurement was made here.

```sh
export GOMAXPROCS=2 GOMEMLIMIT=768MiB
go test -race -p 1 -count=1 ./table ./source/files -run '^Test(EveryCommitRecordsTheProtocol|ReadingRefusesATableThatNeedsANewerReader|WritingRefusesATableThatNeedsANewerWriter|ATableInAnOlderFormatIsRefused|OldOffsetIsRefused)$'
go test -race -p 1 -count=1 ./table ./source/files \
  ./examples/go-typed ./examples/table-read-back ./examples/table-materialized-views \
  ./examples/guarantees ./examples/table-quality-gates \
  ./examples/table-schema-evolution ./examples/table-lineage ./examples/table-expectations \
  -run '^Test(TypedChangesResumeAtEpoch|TypedMaintenance|RowChanges.*|Read.*|ChangesKeepQuarantineOffsets|StrictModeCommitsNothing|PermissiveSkips.*|SchemaPolicy|GrowSchemaOnceAllowsTheInitialLoad|SchemaBreakingInputFailsInBothModes|Skipped.*|Run|StartRemovesItsFolder|Guarantees|RejectedOrders)$'
go test -race -p 1 -count=1 ./examples/sql-many-files ./examples/sql-many-pipelines \
  ./examples/run-definition-change ./examples/contracts \
  ./examples/table-quality-gates ./examples/table-expectations
```

# Follow-ups from waves 3 and 4 (MVP row E6)

- **Date:** 2026-12-20
- **Branch:** `feat/followups`
- **Decision record:** [ADR-0048](../architecture/2026/2026-12.md) (Proposed)
- **Milestone:** [the MVP milestone](2026-12-20-mvp-milestone.md), row E6.

## What is done

| Item | What changed | Test |
| --- | --- | --- |
| Checks-only change | A table whose only change is a check that reports gets `keep` with the action `check_only`. The engine measures its checks over the stored rows and writes a `checks_run` event. AUTO CDC tables are computed again, as before. | `TestCheckOnlyMeasuresTheStoredRows` (no table gets a new version; the counts are those of the stored rows), `TestPlanCategories`, `TestPlanCategoriesInTheAPI` |
| Order-free merge rules | SCD type 1 with only `target.c`, `GREATEST(target.c, source.c)` and `LEAST(target.c, source.c)` rules, no delete rule and no `IGNORE NULL UPDATES`, keeps per key the row and its first and last events (`dataflow.SCD1FoldStage`). State version 4. | `TestFoldMatchesRecompute` (brute force with saves and restores against a full recompute and against the event stage), `TestFoldStateIsOneRowPerKey`, `TestOrderFreeRulesKeepOneRow` |
| Go feed watermark | `stream.WriterWatermark(pipeline, table, column)` for `ReadTable` and `ReadTableFeed`. | `TestReadTableFeedTakesTheWriterWatermark` (the cross-pipeline brute force through the Go API) |
| Typed merge rules | `typed.OnUpdate(func(target, source T) T)` for the four AUTO CDC forms. | `TestAutoCDCOnUpdateProperty`, `TestAutoCDCOnUpdateKeep`, `TestBuildValidation` |
| Windows lease | The lease record holds the process start time on Windows; the machine identity is the host name and the machine GUID; `OpenProcess` checks the holder. | Cross-compiled and vetted for windows/amd64 and windows/arm64. `TestProcessGoneOnWindows` and `TestThisMachineOnWindows` have not run: no Windows machine. |

Four small faults that the release-candidate review found are fixed too:
the text of an `on_arrival` trigger, `--target` on `check`, `diff`, `tag`
and `contract`, the help of `stream lineage --write`, and the message for
`window()`.

## Limits

- Order-free rules with a delete rule still keep every event: a late
  delete in the middle of a row needs the events after it. A watermark on
  the sequence would bound it.
- In an order-free table, two different events of one key with one
  sequence both count, in the order of their content. Other AUTO CDC
  tables keep "the first to arrive counts".
- A merge table with order-free rules that ran before this change needs a
  full refresh: its saved state holds events, and the new stage refuses
  it.
- `GREATEST` over a FLOAT column can keep 0.0 or -0.0 for a zero,
  depending on the order of the events. The values are equal.
- The counts of a checks-only measure are of the stored rows. A row that
  an earlier epoch took in and then took back is not counted.

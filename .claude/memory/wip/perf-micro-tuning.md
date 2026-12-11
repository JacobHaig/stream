- 2026-12-11 · perf/micro-tuning · perf(format): stop CSV type inference allocating an error per cell (3 files)
  CSVRows infers each column's kind from a sample of up to 1000 records of
- 2026-12-11 · perf/micro-tuning · test(dataflow): hold the operators to allocations per row, by load shape (1 files)
  A regression in what an operator allocates per row has had nowhere to
- 2026-12-11 · perf/micro-tuning · perf(dataflow): a late AUTO CDC event no longer costs the whole history (2 files)
  An SCD type 2 version is its event's row, its sequence, the sequence of
- 2026-12-11 · perf/micro-tuning · perf(dataflow): build each join key once, not twice (4 files)
  A key function over rows builds a row, so it allocates, and the keyed
- 2026-12-11 · perf/micro-tuning · perf(format): resolve a JSON field through the last line's order first (3 files)
  A CPU profile of the JSON Lines reader put a quarter of its time in map
- 2026-12-11 · perf/micro-tuning · perf(plan): build an aggregate's output row once, not three times (3 files)
  A GROUP BY emits one row for every group a batch touches, and that row
- 2026-12-11 · perf/micro-tuning · perf(plan): fold a plain-column SELECT over a join into the join (5 files)
  A join builds the whole left-plus-right row, and a SELECT of plain
- 2026-12-11 · perf/micro-tuning · docs(plans): record what the micro-tuning track measured and changed (2 files)
  Section 6 of the performance plan: where the 1 GiB replay's 339.6M

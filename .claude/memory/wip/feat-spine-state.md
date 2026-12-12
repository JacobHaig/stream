- 2026-12-11 · feat/spine-state · feat(dataflow): put a join's keyed state behind an interface, with a spine backend (12 files)
  A join's two indexes now reach their rows through keyIndex instead of a Go
- 2026-12-11 · feat/spine-state · test(dataflow): check the spine backend against the map (6 files)
  The spine-backed join holds the same Z-set as the map-backed one over the
- 2026-12-11 · feat/spine-state · test(engine): add a spine-backed join to the crash matrix (6 files)
  A join pipeline runs through the whole matrix twice, with its keyed state
- 2026-12-11 · feat/spine-state · chore: keep the name gate and gofmt green (2 files)
- 2026-12-11 · feat/spine-state · test(bench): run the replay golden and the core check on both backends (7 files)
  The small replay golden passes with the pipeline's join state in memory and
- 2026-12-11 · feat/spine-state · test(bench): run the replay golden and the core check on both backends (7 files)
  The small replay golden passes with the pipeline's join state in memory and
- 2026-12-11 · feat/spine-state · perf(spine): look a key up in the write buffer without sorting it (10 files)
  The buffer was sorted and consolidated by every point lookup. That suits a
- 2026-12-11 · feat/spine-state · perf(spine): look a key up in the write buffer without sorting it (11 files)
  The buffer was sorted and consolidated by every point lookup. That suits a
- 2026-12-12 · feat/spine-state · perf(spine): keep the write buffer's hash chains inside its budget (3 files)
  The chains the previous commit added were allocated on top of MemBudget,
- 2026-12-12 · feat/spine-state · perf(spine): make the write buffer's chain link free, and rebalance it (3 files)
  A uint32 beside an int64 is padded to sixteen bytes whatever goes between
- 2026-12-12 · feat/spine-state · docs(spine): say that a point lookup must not sort the write buffer (2 files)
  The README described the buffer as something sorted once and then read,
- 2026-12-12 · feat/spine-state · feat(bench): measure what disk-backed operator state costs, and why (8 files)
  bench/cmd/statebudget runs one join over generated input with its keyed

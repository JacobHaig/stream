- 2026-12-11 · feat/spine-state · feat(dataflow): put a join's keyed state behind an interface, with a spine backend (12 files)
  A join's two indexes now reach their rows through keyIndex instead of a Go
- 2026-12-11 · feat/spine-state · test(dataflow): check the spine backend against the map (6 files)
  The spine-backed join holds the same Z-set as the map-backed one over the
- 2026-12-11 · feat/spine-state · test(engine): add a spine-backed join to the crash matrix (6 files)
  A join pipeline runs through the whole matrix twice, with its keyed state

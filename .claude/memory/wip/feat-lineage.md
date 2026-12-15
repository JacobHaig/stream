- 2026-12-14 · feat/lineage · feat(lineage): derive column and file lineage from the plan and the logs (34 files)
  Every output column now says which input columns it depends on and how,
- 2026-12-14 · feat/lineage · feat(lineage): record an epoch's reads beside the table, with the table's retention (23 files)
  Runtime lineage lived only in the pipeline's checkpoints, which prune
- 2026-12-14 · feat/lineage · docs(lineage): correct the comments the retention rework left behind (6 files)
  Several comments still described the first design, where runtime lineage
- 2026-12-14 · feat/lineage · test(files): name a source's inputs under test, and list lineage as a package (5 files)
  Inputs is what makes a committed version's lineage exact, and it was the
- 2026-12-14 · feat/lineage · docs(adr): say what the opt-in default for lineage capture costs (2 files)
  ADR-0017 answered issue #4 §9 question 2 with "opt-in" and the reason,

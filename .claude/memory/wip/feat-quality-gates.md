- 2026-12-13 · feat/quality-gates · feat(engine): audit an epoch's output before it is committed (27 files)
  An epoch now runs as write, audit, publish. After the graph has run and
- 2026-12-13 · feat/quality-gates · feat(engine): gate a table on its own rules, and keep held rows (20 files)
  Add table-level gates and the quarantine action on top of the audit step
- 2026-12-14 · feat/quality-gates · test(engine): compare quarantine tables row for row across epoch sizes (1 files)
  A quarantined row no longer carries the epoch that held it, so the two

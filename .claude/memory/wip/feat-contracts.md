- 2026-12-13 · feat/contracts · feat(contract): declare a table's schema and check every plan-time edge (14 files)
  A table can now declare what it promises on its output (columns, types,
- 2026-12-13 · feat/contracts · feat(engine): check data contracts before each epoch commits (9 files)
  Each contracted table's delta is checked after compute and before any
- 2026-12-13 · feat/contracts · feat(catalog,cli): record contract versions and print them in validate (11 files)
  Each table's contract is recorded in the catalog beside the table, with
- 2026-12-13 · feat/contracts · feat(contract): refuse a contract on a source that drops new fields (8 files)
  Schema evolution mode none drops a field the schema does not have before
- 2026-12-13 · feat/contracts · docs(contract): add the README section, an example and ADR-0019 (23 files)
  Add examples/contracts, which shows a contract the data meets, a producer
- 2026-12-13 · feat/contracts · test(contract): cover a CDC duplicate and the shape of every failure (5 files)
  Add the two success criteria of issue #3 §4 that had no test of their
- 2026-12-14 · feat/contracts · test(sql): parse a contract on each node kind (2 files)
  The checklist asks for contracts on every node type. Check that the
- 2026-12-14 · feat/contracts · fix(contract): keep out of the fingerprint what cannot change a row (5 files)
  A table is recomputed when its fingerprint moves, so everything in the
- 2026-12-14 · feat/contracts · feat(contract): let a contract's freshness bound take effect (7 files)
  The ServiceLevel field stored a bound that nothing read, so declaring one
- 2026-12-14 · feat/contracts · test(contract): name a test's sound contract descriptively (1 files)
- 2026-12-14 · feat/contracts · test(contract): pin that a table with no contract resolves as before (2 files)
  The contract level must change nothing for the tables that declare none,

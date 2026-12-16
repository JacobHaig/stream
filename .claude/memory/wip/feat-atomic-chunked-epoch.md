- 2026-12-15 · feat/atomic-chunked-epoch · feat(files): read one large file as one epoch, in pieces (14 files)
  A file larger than the node's memory bound was read one chunk per
- 2026-12-15 · feat/atomic-chunked-epoch · feat(table): stage an epoch's files safely and name them once (15 files)
  Each piece of an epoch gets a data file of its own, marked so that Vacuum keeps it however long the epoch runs. A piece that retracts makes the commit merge the files first, so a version names the consolidated delta. An Int written before its column widened to Float now reads, merges and cancels as the Float.
- 2026-12-15 · feat/atomic-chunked-epoch · feat(files): let typed and dynamic sources say which epochs need pieces (17 files)
  The engine can ask a source whether a range is too large to hold. A permissive read no longer takes the failure of its caller, or a cancelled epoch, for damage in the file, and a failed piece no longer loses the schema of the pieces before it.
- 2026-12-15 · feat/atomic-chunked-epoch · feat(dataflow): run one epoch through the graph in rounds (6 files)
  Each node either passes on what a piece of the input gives, gathers it until the epoch is whole, or waits for the whole. No expectation, gate or table downstream sees a value the whole epoch does not have.
- 2026-12-15 · feat/atomic-chunked-epoch · feat(table): let sinks stage an epoch, and settle a staged delta before it is judged (6 files)
- 2026-12-15 · feat/atomic-chunked-epoch · fix(engine): do not count a replayed epoch's keys twice (3 files)
  A declared key was checked against a table that already held the epoch being run again, so a pipeline with CONTRACT KEYS failed for good after a retry or a restart that followed a table commit.
- 2026-12-15 · feat/atomic-chunked-epoch · feat(engine): read a file larger than memory as one epoch (8 files)
  The epoch runs through the graph a piece at a time. Each table's output is staged as it comes, the audit judges the whole epoch, and one commit a table names what was staged. A failure throws the staged files away and starts again at the last committed offset.
- 2026-12-15 · feat/atomic-chunked-epoch · test(engine): allow two plans on one tick of a coarse clock (2 files)
- 2026-12-15 · feat/atomic-chunked-epoch · test(engine): hold one large-file epoch to the crash matrix and to the fast path (7 files)
- 2026-12-15 · feat/atomic-chunked-epoch · docs: record one epoch for one source file (ADR-0025) (11 files)
- 2026-12-15 · feat/atomic-chunked-epoch · test(schedule): read the next check once no update is running (1 files)

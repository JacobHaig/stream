- 2026-12-15 · feat/atomic-chunked-epoch · feat(files): read one large file as one epoch, in pieces (14 files)
  A file larger than the node's memory bound was read one chunk per
- 2026-12-15 · feat/atomic-chunked-epoch · feat(table): stage an epoch's files safely and name them once (15 files)
  Each piece of an epoch gets a data file of its own, marked so that Vacuum keeps it however long the epoch runs. A piece that retracts makes the commit merge the files first, so a version names the consolidated delta. An Int written before its column widened to Float now reads, merges and cancels as the Float.
- 2026-12-15 · feat/atomic-chunked-epoch · feat(files): let typed and dynamic sources say which epochs need pieces (17 files)
  The engine can ask a source whether a range is too large to hold. A permissive read no longer takes the failure of its caller, or a cancelled epoch, for damage in the file, and a failed piece no longer loses the schema of the pieces before it.

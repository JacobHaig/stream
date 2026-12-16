# Where a quarantined row came from

Proposal for [#5](https://github.com/JacobHaig/stream/issues/5), based on
`a0799a2`. [ADR-0018](../architecture/2026/2026-12.md#adr-0018--audit-an-epochs-output-between-compute-and-commit-and-keep-the-rows-a-rule-holds-back-in-a-quarantine-table)
remains proposed. This plan changes no behavior.

## Decision for the owner

**Does a reader that returns each quarantine change with its commit epoch
satisfy #5, even when old change history can expire?** I recommend this
meaning. Store file and position in the ordinary quarantine snapshot.
Expose epoch on the history reader. A snapshot answers which rows are held.
History answers which rows entered or left quarantine in epoch 41.

For example, identical bad records arrive in files A and B. One run reads
both in epoch 1. Another reads A in epoch 1 and B in epoch 2. B cannot
truthfully carry the same holding epoch in both snapshots. Both snapshots
can agree on two records, their positions and their broken rules. If a
recompute in epoch 3 frees A, history shows a negative change for A in
epoch 3 and no change for B. B keeps its original addition in history.

If every live occurrence must retain its admission epoch after log cleanup,
the reader alone is insufficient. That requires durable metadata preserved
through compaction, including counts per admission epoch for indistinguishable
copies and a rule for which copies a withdrawal consumes. Settle that
contract before choosing a storage format. Do not close #5 or ratify
ADR-0018 on the strength of this plan.

## Implementation order

1. **Pin the two meanings in tests.** Keep the full snapshot comparisons in
   `engine/gates_test.go` and both crash matrices. Add the A/B example above
   with fixed source names and relative file keys. Compare the complete
   signed history for a retry of the same pinned offsets. Across different
   epoch schedules compare integrated contents and verify each run's epochs
   against its own commits. Include a no-op recompute, a rule rename, removal
   of the last rule and a full refresh that starts a new table identity.

2. **Capture coordinates during decoding.** Use the declared source name,
   bucket-relative immutable key and zero-based byte position of the start
   of the record in the original file. JSON Lines starts at the beginning
   of the line, CSV at the first byte of the logical record. Exclude the
   header. Count skipped and blank bytes, CRLF and embedded quoted newlines.
   Have the decoder emit a position alongside each successful row. Translate
   local positions through parallel part starts, chunk starts, repeated CSV
   headers and any slices rebuilt by bad-record recovery. Never derive
   positions by counting accepted rows.

   Enable capture before `Latest` only for sources feeding a quarantine
   rule or contract. In `source/files/rows.go` keep coordinates with the
   winning ordered decode, including prefetch and `epochCache`. Discard
   them with failed attempts and speculative decodes. On a cache miss or
   restart derive them again from the pinned input. Cover both `Read` and
   `ReadChunked`. Keep only one piece's coordinates during a split read.
   Schema sampling and `scanSchema` must produce no held rows.

3. **Carry occurrences to the rule.** Add an optional parallel slice to
   `dataflow.RowBatch` on marked paths. Validate its length. `RowNode.Step`
   currently unwraps batches to plain changes. Pass the input index from
   `TableNode.expect` back to the dynamic wrapper before filtering, including
   AUTO CDC events before the SCD stage. Map filters and projections by
   input index alongside the operation. If equal projected rows consolidate,
   retain their ordered origins and multiplicities until the rule can emit
   one held change per origin. A lookup by row value loses duplicates.
   Keep metadata out of user columns, predicates, ordinary Z-set equality
   and operator state.

   Use nulls for joins, aggregates, stored-table reads without per-record
   origins and synthetic auditor holds. A stored-table boundary must give
   the same answer during normal execution and replay from a saved table.
   Point users to lineage for contributing files where recorded. For
   `engine/contract.go`, preserve the index through staging and filtering
   when a direct origin exists, including staged pieces. The current
   `Staged.Hold` accepts only a value, weight and rules.

4. **Write one stable representation.** Extend `quarantineSchema` and
   `quarantineBatch` in `engine/audit.go` with nullable `_source`,
   `_source_file` and `_source_offset` after `_rules`. Reject collisions.
   Version the layout and refuse an old layout with a full-refresh
   instruction before comparing positional rows. Use the same encoding in
   `splitTable.hold` and `runner.commitQuarantine`. Keep the existing writer
   identity, epoch, sync group and retry protocol. A failed gate publishes
   nothing. No extra per-row writes or independent log are needed.

   For rebuilt tables subtract the stored snapshot once from the complete
   new held multiset, even when empty. In `engine/evolve.go`,
   `recomputePart` collects ordinary outputs across `ExecGiven` calls.
   `TableNode.expect` resets its held slice on each call. Capture each
   executed step's holds before the next call, including the kept pass,
   and test a rejection confined to the first of several chunks. For
   `new_data_only` isolate holds from the new offset range so replaying
   history cannot append old holds again. Keep normal positive-only
   expectation counts separate from negative changes produced by the diff.

5. **Read the epoch from committed changes.** Add a dynamic change iterator
   in `table`. The generic `Changes` rejects dynamic tables and
   `RowSnapshotAtEpoch` gives the entire state. Pin table identity and the
   upper version for the quarantine writer at the pipeline's committed
   checkpoint epoch. Ignore a table commit ahead of that checkpoint. Read
   each data-changing version's added delta files in order with its schema,
   returning writer, version, uint64 epoch and signed changes. Skip
   maintenance commits. Report expired history or a changed table ID
   explicitly. A missing quarantine commit in an otherwise committed epoch
   can simply mean an empty diff. Never infer additions by reading all live
   files at that version or by trusting an event counter.

## Evidence to collect

The companion regression test `TestQuarantineAcrossRecomputeChunks`
reproduced a loss before the fix. With one row per chunk, bronze contained
IDs 1, 2 and 3. Adding `EXPECT (id > 2) ON VIOLATION QUARANTINE` to
silver left its quarantine empty. IDs 1 and 2 should each appear once.
Keep this case when adding coordinates. Both rows cross a stored-table
boundary, so their coordinates should be null.

Existing tests cover retry after table writes
(`TestQuarantineIsExactlyOnceAfterACrash`), epoch sizing
(`TestResultIsTheSameWhateverTheEpochSizes`) and power loss
(`TestACIDCrashMatrix`, `TestLargeFileCrashMatrix`). Their current
assertions cannot establish exact coordinates or per-change epochs.
Extend them with duplicate values within and across files, malformed input
before a valid record, multiline CSV, parallel JSON parts, schema widening,
cache hits and cold replay. Verify the original bytes at every claimed
offset. Exercise compaction, log cleanup and a crash between the quarantine
write and pipeline commit.

Run the affected packages with the race detector, then `make check`.
Measure the no-quarantine path against the base with at least five
alternating runs per side, reporting allocation counts, medians, ranges
and the limiting cost. Update the example, README and proposed ADR with
the owner's epoch decision, exact position convention and null cases.

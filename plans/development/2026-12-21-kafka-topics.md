# Compacted and transactional Kafka topics, 2026-12-21

Follow-up to [E4](2026-12-20-kafka-proven.md).
[ADR-0054](../architecture/2026/2026-12.md#adr-0054--checkpoint-stable-kafka-offsets-and-count-visible-rows)
(Proposed).

## What changed

- The source reads committed records through each partition's stable end.
  It advances over aborted batches, control markers and compaction gaps,
  including empty batches. Byte cuts use the first excluded record's offset.
- Kafka offsets v2 include the cumulative visible row count. If compaction
  removes a planned row, replay fails. Version 1 needs a full refresh.
- [compacted.sql](../../examples/kafka-raw-first/compacted.sql) keeps a raw
  table and turns NULL values into deletes with AUTO CDC.

## Tests

`STREAM_SERVICES=redpanda bash scripts/test-services.sh` passed with the
race detector on Redpanda. The two new tests are in `source/kafka`.

- `TestServiceTransactions` exits a child process after the read with a
  producer transaction still open. The engine replays its logged epoch on
  disk, sees only the stable prefix, then resumes after commit, abort and
  commit by the same producer. The table contains each expected record once.
- `TestServiceCompaction` waits for the cleaner to leave a gap between
  retained keys, checks offsets and a NULL tombstone, then reads the range
  again from a new source.

`TestSparseEpochs` checks empty batches, gaps crossing epoch boundaries,
byte limits, NULL versus empty strings, and refusal after further compaction.
`TestAbortMarkers` checks two out-of-order abort entries for one producer.
`TestCompactedPipeline` compiles the Kafka SQL and runs its delete rule
offline with an inline input.

## Limits

A committed transaction can span epochs. Keep compaction lag and tombstone
retention long enough for ingestion and recovery. The source cannot recover
history removed before planning. Keep a key on one partition when ordering
AUTO CDC by offset. Apache Kafka itself remains untested here.

# Nested columns in stream's Delta reader, 2026-12-21

This closes the nested type gap in [the checkpoint reader](2026-12-21-delta-reader-checkpoint.md)
and reads [the nested Delta copy](2026-12-21-delta-copy-nested.md).
It uses the value types of ADR-0044 and the same parquet-go dependency
as ADR-0052. No new module or stored format is needed.

## What changed

- JSON commits and classic checkpoints use the same schema parser. It
  builds the full type of each column and keeps Delta's field, array
  element and map value nullability on the snapshot. As before, the
  schema a pipeline sees allows NULL, since Delta can drop a constraint.
- The reader matches struct fields by name and builds them in schema
  order. An older file can lack a new nullable field. Scalar leaves use
  the existing conversions, including exact decimals.
- parquet-go groups the leaf values into rows. Within each row the reader
  uses definition levels to distinguish NULL, an empty collection and
  a collection with a NULL entry. Repetition levels say which collection
  continues. This also preserves an empty map, which reading directly
  into a Go map with parquet-go can lose.

## Evidence

- Both crash tests now compare stream's rows with the independent replay
  for every nested image and recovery. The outside readers check the same
  images, 36 for an update and delete and 114 for maintenance.
  TestNestedCopyAfterEachCommit checks all six deep copies, including
  maps of arrays of DECIMAL(38,4), with both ways to store weights.
- TestNestedFieldsFollowTheLog covers reordered fields, a missing field,
  a 3,072-element array, batch boundaries and a second row group.
  TestNestedConstraints checks required values, non-string keys and an
  incompatible Parquet layout.
- scripts/test-delta-readers.sh also writes a table with delta-rs 1.7.0.
  A materialized view reads it from a version 0 checkpoint, restarts
  after an update to NULL and restarts again after a delete. At each
  version the script compares the view with DuckDB 2.0.1 and both
  delta-rs engines (DataFusion and PyArrow).

The reader script passed all 1,032 row comparisons, including nine on
the delta-rs table. The first `make check` passed the Delta tests and
failed only TestBackfillStopsAtAFailedValue in schedule. That test
passed on its own with `-race -count=1` and the next `make check` passed.

## Limits left

Maps require string keys. The reader expects standard Parquet LIST and
MAP groups. It refuses empty structs, nested partition columns and a
stored struct with no fields in common with the schema. Column mapping
and V2 checkpoints remain unsupported. The outside tests use local files.

# Nested columns in the Delta copy, 2026-12-21

This completes the nested types follow-up from [the Delta copy](2026-12-20-delta-copy.md)
(ADR-0042 and ADR-0044). The existing `delta.copy` property now copies
ARRAY, STRUCT and MAP columns without a cast or a call to `to_json`.

## What changed

- The log's `schemaString` describes every child of each struct, array
  element and map value. Fields, elements and values allow NULL. Map
  keys are required strings. Each struct gets the same name checks as
  the table.
- A file with nested columns uses the repetition and definition levels
  of the [checkpoint writer](2026-12-21-delta-checkpoints.md) (ADR-0050).
  It reads each row by position, checks struct field names and uses the
  flat writer's encodings for scalar leaves, including exact decimals.
  A missing collection, an empty collection and a collection with a NULL
  entry have different levels.
- Flat files keep their writer. The copy's bucketing, commit order,
  checkpoint and clean-up code are unchanged.

## Evidence

- `make check` runs the plan, schema and Parquet tests and both crash
  matrices with the race detector. The Go tests read nested files back
  with parquet-go. They check the old or new table after the crash and
  the new table after replay.
- `bash scripts/test-delta-readers.sh` compares the rows with stream
  using DuckDB 2.0.1 and delta-rs 1.7.0 (DataFusion and PyArrow 27.0.0).
  Of 999 checks, 468 cover nested data. Each reader opens 36 images of
  the update and delete commit, 114 images of the maintenance commit
  and six copies from three commits in both weights modes. The images
  cover each write and delete and the end of the commit, before and
  after recovery, under a kill, power loss and power loss with a torn
  write. The six copies include an array of structs holding a map of
  arrays of DECIMAL(38,4), NULLs at each level and empty lists and maps.
- A one-off comparison with `a03aa26` gave identical SHA-256 digests for
  the flat Parquet test sample (125 generated rows plus three edge
  cases, plain and gzip) and the deterministic checkpoint test sample.

## Limits left

Parquet needs a leaf under every struct, so validation rejects a struct
with no fields. The copy still has no column mapping. The Delta source
is separate work. Spark, Databricks and object storage were not tested.

# Architecture decisions — 2026

The year's decision log. One row per ADR, newest last. Detail lives in the monthly
file; this table exists so you can scan a year without opening any of them.

Master index and the rules: [../DECISIONS.md](../DECISIONS.md).
Template: [../TEMPLATE.md](../TEMPLATE.md).

| ADR | Date | Decision | Domain | Status | Confidence | Record |
|-----|------|----------|--------|--------|------------|--------|
| ADR-0001 | 2026-12-07 | Use one Z-set change model (DBSP) for all table kinds | Runtime model | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0002 | 2026-12-07 | Use the Go standard library only; no third-party modules | Dependencies | Superseded by ADR-0014 | Medium | [2026-12.md](2026-12.md) |
| ADR-0003 | 2026-12-07 | Get exactly-once output from micro-batch epochs with an offset log and a commit log | Runtime model | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0004 | 2026-12-07 | Store tables in our own format: a commit log of Z-set delta files | Storage and table format | Accepted | Medium | [2026-12.md](2026-12.md) |
| ADR-0005 | 2026-12-07 | Use generic methods where Go allows, package functions for type-wrapping operators, and an erased runtime graph | API design | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0006 | 2026-12-07 | Keep operator state in memory with a full snapshot per checkpoint (v1) | Runtime model | Superseded by ADR-0009 | Medium | [2026-12.md](2026-12.md) |
| ADR-0007 | 2026-12-07 | Make struct-free dynamic rows the primary data model, with Go and SQL binding into one logical plan | API design | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0008 | 2026-12-07 | Handle a changed definition or schema by recomputing and committing only the difference | Runtime model | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0009 | 2026-12-07 | Save operator state per node as a full snapshot plus deltas, listed in a manifest per epoch | Runtime model | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0010 | 2026-12-07 | Run pipelines as one long-lived process with an embedded dashboard, API and metrics | Operations | Accepted | Medium | [2026-12.md](2026-12.md) |
| ADR-0011 | 2026-12-08 | Make an epoch durable with one full device flush, with ordering barriers for the writes before it | Storage and table format | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0012 | 2026-12-08 | Split large batches into parallel parts whose output does not depend on the number of cores; user functions must be pure | Runtime model | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0013 | 2026-12-08 | Keep a package public only when users need it; put the rest under internal/ | API design | Accepted | Medium | [2026-12.md](2026-12.md) |
| ADR-0014 | 2026-12-09 | Allow a third-party module only with an explicit reason and a small dependency tree | Dependencies | Superseded by ADR-0015 | Medium | [2026-12.md](2026-12.md) |
| ADR-0015 | 2026-12-09 | Approve each third-party module with its full dependency list; never allow C code | Dependencies | Accepted | Medium | [2026-12.md](2026-12.md) |
| ADR-0017 | 2026-12-13 | Derive column lineage from the plan; record an epoch's reads beside the table it wrote | Observability and lineage | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0018 | 2026-12-13 | Audit an epoch's output between compute and commit, and keep the rows a rule holds back in a quarantine table | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0019 | 2026-12-13 | Declare a node's schema as a contract, checked at plan time and before every commit | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0020 | 2026-12-13 | Enforce a pipeline's cost budget only at an epoch boundary, and label CPU and memory as estimates | Operations | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0021 | 2026-12-13 | Define freshness as backlog age, check it on a wall clock, and let a declared mode do the triggering | Operations | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0022 | 2026-12-14 | Read a source larger than the node in chunks across epochs, and keep the epoch the unit of atomic ingestion | Runtime model | Superseded by ADR-0025 | Medium | [2026-12.md](2026-12.md) |
| ADR-0023 | 2026-12-14 | Make no compatibility promise before 1.0: break APIs, formats and checkpoints when the cleaner design needs it | API design | Accepted | High | [2026-12.md](2026-12.md) |
| ADR-0024 | 2026-12-14 | Hold the checkpoint location with a lease of write-once generations, so a second engine is refused | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0025 | 2026-12-15 | Ingest a source file of any size as one epoch: run it through the graph in pieces, stage every table's files, and name them in one commit | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0026 | 2026-12-19 | Store DECIMAL as an exact 128-bit scaled integer, with its type on the column | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0027 | 2026-12-19 | Bind each parameter value as one literal of its declared type | API design | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0028 | 2026-12-19 | Resolve {{secret:name}} from the environment or a secrets file, and mask secret values by their text | Operations | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0029 | 2026-12-19 | Bound operator state with a watermark declared on a streaming table | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0030 | 2026-12-19 | Give each bearer token one of four ordered roles, checked per route from one table | Operations | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0031 | 2026-12-19 | Run a backfill value as an update of the pipeline that reads its own input and keeps the tables' stored definitions | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0032 | 2026-12-19 | Describe each environment as a target that overlays stream.yaml, and let a target refuse saved settings | Operations | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0033 | 2026-12-19 | Read older versions in SQL with AT (...) and table_changes, and pin versions with tags stored beside the table | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0034 | 2026-12-19 | Grade table checks with warn, error and critical levels, each with its own action, under the GATE keyword | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0035 | 2026-12-20 | Give each planned table change an action and a category, and keep the tables an upstream change leaves as they were | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0036 | 2026-12-20 | Keep history by count or time with table properties, run maintenance per tier on a schedule, and make tags and clean-up safe against each other | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0037 | 2026-12-20 | Give AUTO CDC per-column merge rules with ON UPDATE SET, applied in sequence order | API design | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0038 | 2026-12-20 | Compare contracts from the reader's side, refuse an unannounced break, and sort declared rules into four quality dimensions | API design | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0039 | 2026-12-20 | Run each pipeline as a named service identity that limits its secrets and storage, and record it beside the actor | Operations | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0040 | 2026-12-20 | Free the checkpoint lease of a stopped process on the same machine at once, and make the shutdown grace a server setting | Operations | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0041 | 2026-12-20 | Carry a streaming table's watermark in each commit, so a pipeline that reads the table bounds its state with it | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0042 | 2026-12-20 | Write a Delta copy of a table with each commit, turned on by a table property, with our own Parquet writer | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0043 | 2026-12-20 | Bind temporary views, IN and EXISTS subqueries, row_number() = 1 and window() as rewrites onto the operators we have, with one new top-one operator | API design | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0044 | 2026-12-20 | Give arrays, structs and maps value kinds of their own, with the full type on the column | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0045 | 2026-12-20 | Size a Kafka epoch by records and bytes set in read_kafka, give each record its broker timestamp, and read a long range in pieces | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0046 | 2026-12-20 | From 1.0, keep the public surface and the stored formats compatible within a major version, and deprecate before removing | API design | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0048 | 2026-12-20 | Measure a checks-only change on the stored rows, keep one row per key for order-free merge rules, and close three API gaps | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0049 | 2026-12-21 | Identify a macOS checkpoint holder by its boot session UUID | Runtime model | Proposed | Low | [2026-12.md](2026-12.md) |
| ADR-0050 | 2026-12-21 | Checkpoint the Delta copy every N versions from a JSON replay beside its log, and clean it up inside the commit | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0051 | 2026-12-21 | Bound the events of an AUTO CDC table with merge rules by a watermark on its sequence | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0052 | 2026-12-21 | Read Delta checkpoints in source/delta with parquet-go, classic ones only, and refuse V2 checkpoints by name | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0054 | 2026-12-21 | Checkpoint stable Kafka offsets and count visible rows | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0056 | 2026-12-21 | Bound plain SCD type 1, SCD type 2 and integer-sequenced AUTO CDC tables by a watermark on the sequence | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0060 | 2026-12-21 | Enable Azure Blob writes per account for Delta copies | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0061 | 2026-12-21 | Let typed AUTO CDC tables declare a sequence watermark, and let a sequence watermark and a state TTL bound one table together | Runtime model | Proposed | Medium | [2026-12.md](2026-12.md) |
| ADR-0069 | 2026-12-22 | Stream the Delta copy's checkpoint and clean-up: a sorted JSON-lines snapshot, row-grouped checkpoints, and orphans found by a merge of sorted streams | Storage and table format | Proposed | Medium | [2026-12.md](2026-12.md) |

## Months

- [2026-12](2026-12.md) — ADR-0001 to ADR-0046, ADR-0048 to ADR-0052, ADR-0054, ADR-0056, ADR-0060, ADR-0061, ADR-0069

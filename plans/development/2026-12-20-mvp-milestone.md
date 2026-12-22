# The MVP milestone: a single-machine 1.0 release candidate

- **Status:** Proposal for the owner. It ratifies no ADR.
- **Written:** 2026-12-20, after waves 1 to 4 of the
  [pipeline settings roadmap](2026-12-18-pipeline-settings-roadmap.md)
  merged.
- **Why:** to close this chapter with one clear finish line. The
  [direction review](2026-12-17-direction-review.md) recommends that 1.0 is
  a single-machine product: M1 to M4, the Delta copy, watermarks and one
  proven connector, with clusters after. This file takes that
  recommendation as the MVP and says what is done, what is left, and who
  must do it.

## The MVP in one sentence

Lakeflow-style pipelines on one machine, with answers you can check:
exact numbers, bounded state, tables that other tools can read, the SQL
people port first, one proven streaming connector, and evidence from a
machine that is not the owner's Mac.

## The eight release blockers today

| # | Blocker (direction review) | Status on `main`, 2026-12-20 |
| --- | --- | --- |
| 1 | Sums and averages go wrong after an update or delete | **Done.** Exact integer and decimal maths (#14, #22, ADR-0026) |
| 2 | `DECIMAL` is a float; `BIGINT` sums wrap | **Done.** `DECIMAL(p, s)` and overflow errors (#14, #22) |
| 3 | No automated test run on Linux or Windows | **Part done.** `scripts/test-linux.sh` passes in a Linux container (#29). `scripts/nightly.sh` and its launchd and systemd units run it and the service tests every night (#49); they are not installed on any machine yet. No Windows run |
| 4 | It cannot be installed or legally reused | **Open, owner.** No licence; the module path does not resolve |
| 5 | No test against a real S3, ADLS or Kafka service | **Done, except ADLS listing.** MinIO, Azurite and Redpanda (#29). ADLS List Paths needs a real account |
| 6 | No written 1.0 scope or compatibility promise | **Open, owner.** This file proposes the scope |
| 7 | State has no bound in SQL or YAML | **Done.** Watermarks, state TTL, joins on disk, cross-pipeline watermarks (#23, #32, #40) |
| 8 | ADRs Proposed while their code ships | **Open, owner, and larger.** 29 ADRs are Proposed: 0017 to 0021, 0024, 0025 to 0046, and 0048 |

## What is left: engineering

Each row is one work stream. "Done when" is the test.

| # | Work | Done when |
| --- | --- | --- |
| E1 | **Ship the Delta copy** (G1, G2). Today it is a prototype that the engine does not call, so only stream can read a stream table. **Built on `feat/delta-copy`** (ADR-0042, [plan](2026-12-20-delta-copy.md)): `'delta.copy'` turns it on; DuckDB and delta-rs read every copy of an example project, also in each crash image | A table property turns it on. After each commit, DuckDB and delta-rs read the same rows as stream, also after a crash at each step |
| E2 | **The SQL people port first.** Refused today: `CREATE TEMPORARY VIEW`, `IN (subquery)` and `EXISTS`, `row_number() ... = 1` deduplication, `window()` time buckets | Each form binds, runs incrementally, and equals a full recompute in a brute-force test |
| E3 | **Nested JSON.** `from_json` and `explode` are refused; nested values are JSON text | `from_json` with arrays and structs, field access, and `explode` over an array, with an ADR for the value types |
| E4 | **Prove Kafka end to end.** At most 1,024 records per epoch, a new client per read, no record timestamp, no example | The broker timestamp is a column, epochs are sized by bytes and rows, the client is reused, throughput is measured on Redpanda, and an example shows the raw-table-first pattern |
| E5 | **Evidence on a timer.** | A script and a launchd or systemd unit run the Linux suite and the service tests nightly and keep dated logs. The flaky `TestLargeEpochHoldsOnlyAPiece` is fixed. The browser walkthrough runs in the local checks when a browser is present |
| E6 | **Follow-ups from waves 3 and 4** | A checks-only run measures changed checks on the stored rows; simple merge rules keep only the row; Go `ReadTable` takes a writer's watermark; merge rules in the typed API; the fast restart works on Windows |
| E7 | **Release-candidate evidence and docs** | `make replay-medium` matches on the candidate; `bench/ab.py` reruns the M3 targets; README, KICKSTART and AGENTS.md match the code; a draft ADR replaces ADR-0023 with a compatibility promise for the owner to accept or change |

### Status of the engineering work, 2026-12-20

Every row above is built and on `main`, and the full race suite passes
there (`0996228`).

| # | PR | ADR | What is still open after it |
| --- | --- | --- | --- |
| E1 | #46 | 0042, 0050, 0052, 0060 | Spark and Databricks not tested; live AWS S3 and Azure (hierarchical namespace, DFS listing, real SAS) not tested; V2 checkpoints and column mapping unsupported in `source/delta`; checkpoints have no column stats. Done 2026-12-21: checkpoints and clean-up, nested columns in the copy and in `source/delta`, reading from the latest checkpoint, MinIO and Azurite (ADLS writes opt in per account) |
| E2 | #48 | 0043 | `NOT IN`, `LIMIT` in a subquery, correlated grouping beyond simple equality aggregates, OR over a joined FROM, more than one `lag`/`lead` window per SELECT. Done 2026-12-21: top N, subqueries under OR and in HAVING, sliding windows, `rank`/`dense_rank`, `lag`/`lead`, scalar subqueries |
| E3 | #44 | 0044 | Map keys other than STRING; inference across differing nested types. Done 2026-12-21: constructors, `size`, `element_at`, CAST, column lists, contracts, `LATERAL VIEW` |
| E4 | #50 | 0045, 0054 | Apache Kafka itself not tested (Redpanda only); compaction must keep planned records long enough for recovery. Done 2026-12-21: editor fields, transactional (read committed) and compacted topics; Kafka offsets v1 need one full refresh |
| E5 | #49 | none | The nightly units are installed on no machine |
| E6 | #47 | 0048, 0051, 0056, 0061 | A Windows run of the fast restart; a quiet-machine rerun of the CDC sweep benchmark; typed tables have no quarantine or TTL; merge rules and SCD type 2 refuse a TTL with a watermark. Done 2026-12-21: sequence watermarks for TIMESTAMP, DATE and INT sequences on SCD type 1 and 2, with and without merge rules, in SQL and the typed API, and with a TTL on plain SCD type 1; a TTL tombstone dropped in a step with no events is now saved. Every merge, SCD type 2 and typed AUTO CDC table needs one full refresh |
| E7 | #45 | 0046 | Repeat the replay and `bench/ab.py` on the tagged commit; `bench/targets.py` on a quiet machine |

None of these blocks the MVP. They go to the roadmap after 1.0.

The 2026-12-21 follow-ups are listed in the [plans index](README.md#december-21).

## What is left: owner decisions

Only the owner can close these. The MVP cannot be tagged without them.

1. **Licence**, and whether the repository is public (blocker 4).
2. **Module path and home** (M14). The move to `github.com/uhstray-io/stream`
   needs Joe's OK (#2).
3. **The 1.0 scope and compatibility promise** (blocker 6). E7 drafts the
   ADR; the owner accepts or changes it.
4. **Ratify or change the 29 Proposed ADRs** (blocker 8). Each lists its
   open questions.
5. **A Windows machine** for one full run, or a decision that 1.0 supports
   Linux and macOS only.
6. **May the Delta copy write Parquet with `parquet-go`** (direction review
   decision 5), or must it use the prototype writer? E1 proposes our own
   writer in ADR-0042: the engine calls the copy, and the core may import
   no module.
7. **Which machine runs the nightly tests**, and install its unit there
   (`deploy/launchd` or `deploy/systemd`). A Linux machine is the better
   evidence.
8. **32-bit platforms.** `row/row.go` does not build for 32-bit targets
   (an offset constant overflows `int`). Support 64-bit only, or fix it.

## Out of the MVP

Clusters (M7 to M9), the workspace apart from compute (M6), more sources
(Postgres change feeds, Avro, XML), a catalog REST API, the Postgres wire
protocol, sliding windows and general window functions, sinks in SQL,
`AUTO CDC FROM SNAPSHOT`, and the short-name baseline at zero (M13).
Each stays on the roadmap for after 1.0.

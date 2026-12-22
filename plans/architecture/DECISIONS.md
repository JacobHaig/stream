# Architecture Decisions — master index

Every architecture decision record (ADR) for this repository. **This file is the entry
point**: it groups decisions by domain and points at where each one is written in full.

## How this is organised

```
plans/architecture/
├── DECISIONS.md          ← you are here: domains → decisions → location
├── TEMPLATE.md           the record template; copy it, do not improvise
├── YYYY/
│   ├── INDEX.md          that year's decision log — one table row per ADR
│   └── YYYY-MM.md        the records themselves, in full, one file per month
```

Find a decision three ways: **by domain** (the tables below), **by date** (the year
`INDEX.md`), or **by number** (`ADR-NNNN` is globally sequential and never reused).

## The rules that make this worth keeping

1. **One decision per record.** If a proposal contains two decisions, it is two records.
   Multi-phase work — short-term, then long-term — is one record per phase.
2. **Records are append-only. Never edit an accepted record.** If the decision changes,
   write a new record that supersedes it and link the two. This preserves *when and why*
   the direction shifted, which is the whole point.
3. **Never delete a record**, including a rejected one. A rejected option that stays
   visible stops the team re-litigating it next year.
4. **Only architecturally significant decisions.** It qualifies if it affects the
   system's structure, a key quality attribute, or is **difficult to reverse**. A
   reversible implementation choice is not an ADR.
5. **A record is not a design guide.** State the decision so it stands alone; link
   supplemental exploration rather than inlining it. The deliberation belongs in the
   experience store, not here.
6. **Never hide a consequence.** The negative ones are the reason anyone reads this later.
7. **Record confidence.** A significant decision made with low confidence is worth
   flagging so a future reader knows it was a judgement call under uncertainty, not a
   settled matter.

## Status values

| Status | Meaning |
|---|---|
| `Proposed` | Written, not yet agreed |
| `Accepted` | Agreed and in force |
| `Superseded by ADR-NNNN` | Replaced; the record stays, the pointer is added |
| `Deprecated` | No longer applies, nothing replaced it |
| `Rejected` | Considered and declined — kept deliberately |

## Decisions by domain

<!-- Add a row when an ADR is accepted. Keep one line per decision; detail lives in the
     monthly file. Domains are added as needed — do not force a decision into a domain
     that does not fit. -->

### Runtime model

| ADR | Decision | Status | Record |
|-----|----------|--------|--------|
| [ADR-0001](2026/2026-12.md#adr-0001--use-one-z-set-change-model-dbsp-for-all-table-kinds) | One Z-set change model (DBSP) runs streaming tables, MVs and CDC | Accepted | 2026-12 |
| [ADR-0003](2026/2026-12.md#adr-0003--get-exactly-once-output-from-micro-batch-epochs-with-an-offset-log-and-a-commit-log) | Micro-batch epochs with an offset log and a commit log for exactly-once | Accepted | 2026-12 |
| [ADR-0006](2026/2026-12.md#adr-0006--keep-operator-state-in-memory-with-a-full-snapshot-per-checkpoint-v1) | State store v1: in-memory state, full snapshot per checkpoint | Superseded by ADR-0009 | 2026-12 |
| [ADR-0008](2026/2026-12.md#adr-0008--handle-a-changed-definition-or-schema-by-recomputing-and-committing-only-the-difference) | A changed definition or schema is recomputed; only the difference is committed | Accepted | 2026-12 |
| [ADR-0009](2026/2026-12.md#adr-0009--save-operator-state-per-node-as-a-full-snapshot-plus-deltas-listed-in-a-manifest-per-epoch) | Operator state saved per node: full snapshot plus deltas, with a manifest per epoch | Accepted | 2026-12 |
| [ADR-0012](2026/2026-12.md#adr-0012--split-large-batches-into-parallel-parts-whose-output-does-not-depend-on-the-number-of-cores-user-functions-must-be-pure) | Parallel parts inside operators, output independent of core count; UDFs must be pure | Accepted | 2026-12 |
| [ADR-0018](2026/2026-12.md#adr-0018--audit-an-epochs-output-between-compute-and-commit-and-keep-the-rows-a-rule-holds-back-in-a-quarantine-table) | Audit an epoch between compute and commit; rows a rule holds back go to a quarantine table committed with the epoch | Proposed | 2026-12 |
| [ADR-0019](2026/2026-12.md#adr-0019--declare-a-nodes-schema-as-a-contract-checked-at-plan-time-and-before-every-commit) | A node declares its schema as a contract, checked at plan time and before every commit | Proposed | 2026-12 |
| [ADR-0022](2026/2026-12.md#adr-0022--read-a-source-larger-than-the-node-in-chunks-across-epochs-and-keep-the-epoch-the-unit-of-atomic-ingestion) | A source larger than the node is read a chunk per epoch; the epoch stays the unit of atomic ingestion | Superseded by ADR-0025 | 2026-12 |
| [ADR-0024](2026/2026-12.md#adr-0024--hold-the-checkpoint-location-with-a-lease-of-write-once-generations-so-a-second-engine-is-refused) | A lease of write-once generations on the checkpoint location; a second engine is refused | Proposed | 2026-12 |
| [ADR-0025](2026/2026-12.md#adr-0025--ingest-a-source-file-of-any-size-as-one-epoch-run-it-through-the-graph-in-pieces-stage-every-tables-files-and-name-them-in-one-commit) | A source file of any size is one epoch: it runs through the graph in pieces, each table stages its files, one commit names them | Proposed | 2026-12 |
| [ADR-0029](2026/2026-12.md#adr-0029--bound-operator-state-with-a-watermark-declared-on-a-streaming-table) | A streaming table declares a watermark; aggregates, joins and DISTINCT drop state below it; late rows are dropped and counted, or quarantined; `pipelines.state.ttl` bounds state without a time key in event time | Proposed | 2026-12 |
| [ADR-0034](2026/2026-12.md#adr-0034--grade-table-checks-with-warn-error-and-critical-levels-each-with-its-own-action-under-the-gate-keyword) | Table checks under `GATE` (unique, range, outliers_iqr, schema_matches, reconcile, row_count), graded `WARN/ERROR/CRITICAL AT n THEN action`; `NON BLOCKING`, `RETRIES` | Proposed | 2026-12 |
| [ADR-0031](2026/2026-12.md#adr-0031--run-a-backfill-value-as-an-update-of-the-pipeline-that-reads-its-own-input-and-keeps-the-tables-stored-definitions) | A backfill value is an update of the pipeline: moved sources read under names of their place, the rest held, tables keep their stored definitions; nothing is recomputed | Proposed | 2026-12 |
| [ADR-0035](2026/2026-12.md#adr-0035--give-each-planned-table-change-an-action-and-a-category-and-keep-the-tables-an-upstream-change-leaves-as-they-were) | Each planned table change has an action and a category (directly or indirectly, breaking or non-breaking) from a stored shape of each definition; an indirectly non-breaking table is kept with its state | Proposed | 2026-12 |
| [ADR-0041](2026/2026-12.md#adr-0041--carry-a-streaming-tables-watermark-in-each-commit-so-a-pipeline-that-reads-the-table-bounds-its-state-with-it) | Each commit of a watermarked streaming table records its watermark; a reader of the table's feed keeps the largest it applied in its offset and bounds its state with it | Proposed | 2026-12 |
| [ADR-0045](2026/2026-12.md#adr-0045--size-a-kafka-epoch-by-records-and-bytes-set-in-read_kafka-give-each-record-its-broker-timestamp-and-read-a-long-range-in-pieces) | `read_kafka` takes `maxRecordsPerEpoch` and `maxBytesPerEpoch`; the plan fetches the records to cut by bytes and keeps them for the read; each record has its `timestamp` (and `headers` on request); a range over the record bound is read in pieces; one client per source | Proposed | 2026-12 |
| [ADR-0048](2026/2026-12.md#adr-0048--measure-a-checks-only-change-on-the-stored-rows-keep-one-row-per-key-for-order-free-merge-rules-and-close-three-api-gaps) | A checks-only change keeps the table and measures its checks over the stored rows; SCD type 1 with keep, GREATEST or LEAST rules and no delete rule keeps one row per key (state version 4); `stream.WriterWatermark`, `typed.OnUpdate`; the Windows lease checks the process start time | Proposed | 2026-12 |
| [ADR-0051](2026/2026-12.md#adr-0051--bound-the-events-of-an-auto-cdc-table-with-merge-rules-by-a-watermark-on-its-sequence) | An SCD type 1 AUTO CDC table with merge rules may declare a watermark on its `SEQUENCE BY` column; late events are dropped or quarantined, and the merge stage folds each key's events below the watermark into one row (state version 5) | Proposed | 2026-12 |
| [ADR-0054](2026/2026-12.md#adr-0054--checkpoint-stable-kafka-offsets-and-count-visible-rows) | Kafka reads committed records and tracks stable offsets plus the visible row count to detect compaction on replay | Proposed | 2026-12 |
| [ADR-0056](2026/2026-12.md#adr-0056--bound-plain-scd-type-1-scd-type-2-and-integer-sequenced-auto-cdc-tables-by-a-watermark-on-the-sequence) | Every AUTO CDC table may declare a watermark on its `SEQUENCE BY` column, an integer one too (`seq - 1000`); plain SCD type 1 drops tombstones below it, SCD type 2 keeps only each key's open version below it and the events since, and a sweep visits only the keys due (SCD type 2 state version 6) | Proposed | 2026-12 |
| [ADR-0061](2026/2026-12.md#adr-0061--let-typed-auto-cdc-tables-declare-a-sequence-watermark-and-let-a-sequence-watermark-and-a-state-ttl-bound-one-table-together) | Typed AUTO CDC tables take `typed.SequenceWatermark(delay)` with the SQL semantics, and their gob state (layout 7) says whether a watermark bounded it; a sequence watermark and `pipelines.state.ttl` bound a plain SCD type 1 table together, a tombstone going at the first of the two; a step that changes state with no rows is saved | Proposed | 2026-12 |

### Dependencies

| ADR | Decision | Status | Record |
|-----|----------|--------|--------|
| [ADR-0002](2026/2026-12.md#adr-0002--use-the-go-standard-library-only-no-third-party-modules) | Zero external dependencies: standard library only | Superseded by ADR-0014 | 2026-12 |
| [ADR-0014](2026/2026-12.md#adr-0014--allow-a-third-party-module-only-with-an-explicit-reason-and-a-small-dependency-tree) | A third-party module only with an explicit reason, a small dependency tree, and never in the core | Superseded by ADR-0015 | 2026-12 |
| [ADR-0015](2026/2026-12.md#adr-0015--approve-each-third-party-module-with-its-full-dependency-list-never-allow-c-code) | Each module signed off with its full dependency list; no C code anywhere | Accepted | 2026-12 |

### Storage and table format

| ADR | Decision | Status | Record |
|-----|----------|--------|--------|
| [ADR-0004](2026/2026-12.md#adr-0004--store-tables-in-our-own-format-a-commit-log-of-z-set-delta-files) | Our own table format: commit log of Z-set delta files, JSON Lines data | Accepted | 2026-12 |
| [ADR-0011](2026/2026-12.md#adr-0011--make-an-epoch-durable-with-one-full-device-flush-with-ordering-barriers-for-the-writes-before-it) | One full device flush per epoch; ordering barriers before it | Accepted | 2026-12 |
| [ADR-0026](2026/2026-12.md#adr-0026--store-decimal-as-an-exact-128-bit-scaled-integer-with-its-type-on-the-column) | DECIMAL is an exact 128-bit scaled integer, its precision and scale on the column; overflow is an error | Proposed | 2026-12 |
| [ADR-0033](2026/2026-12.md#adr-0033--read-older-versions-in-sql-with-at--and-table_changes-and-pin-versions-with-tags-stored-beside-the-table) | `FROM t AT (VERSION, TIMESTAMP or TAG => …)` and `table_changes('t', from, to)` read older versions; a tag in `_tags/<name>.json` keeps its version from clean-up | Proposed | 2026-12 |
| [ADR-0036](2026/2026-12.md#adr-0036--keep-history-by-count-or-time-with-table-properties-run-maintenance-per-tier-on-a-schedule-and-make-tags-and-clean-up-safe-against-each-other) | `pipelines.retention.versions` / `.duration` keep history by count or time; `pipelines.maintenance.<tier>` runs a tier at idle points or in a window; a clean-up claim under `_cleanup/` and a tag write cannot miss each other | Proposed | 2026-12 |
| [ADR-0042](2026/2026-12.md#adr-0042--write-a-delta-copy-of-a-table-with-each-commit-turned-on-by-a-table-property-with-our-own-parquet-writer) | `'delta.copy' = 'true'` or a location writes a Delta copy beside the table inside each commit; Delta `txn` with the epoch makes it exactly once; changed hash buckets are rewritten with remove and add; our own Parquet writer, not `parquet-go`; DECIMAL stays a Delta decimal | Proposed | 2026-12 |
| [ADR-0049](2026/2026-12.md#adr-0049--identify-a-macos-checkpoint-holder-by-its-boot-session-uuid) | On macOS a lease record names its machine by the kernel's boot session UUID, not the host name and boot time, so a clock or host name change no longer delays a restart; an old-form record waits for expiry | Proposed | 2026-12 |
| [ADR-0050](2026/2026-12.md#adr-0050--checkpoint-the-delta-copy-every-n-versions-from-a-json-replay-beside-its-log-and-clean-it-up-inside-the-commit) | The Delta copy writes a classic checkpoint every `delta.copy.checkpointInterval` versions with our own nested Parquet writer, from a JSON replay kept in `_stream/`; inside the commit it expires log entries past `delta.copy.logRetentionDuration` below a settled checkpoint and deletes data files removed longer than `delta.copy.deletedFileRetentionDuration` ago | Proposed | 2026-12 |
| [ADR-0052](2026/2026-12.md#adr-0052--read-delta-checkpoints-in-sourcedelta-with-parquet-go-classic-ones-only-and-refuse-v2-checkpoints-by-name) | `source/delta` starts from the newest classic checkpoint (single or multi-part) that `_last_checkpoint` or a listing finds, read with parquet-go, and replays the JSON entries after it; V2 checkpoints are passed over and named in the error when the log needs one; an offset older than the log retention asks for a full refresh | Proposed | 2026-12 |
| [ADR-0044](2026/2026-12.md#adr-0044--give-arrays-structs-and-maps-value-kinds-of-their-own-with-the-full-type-on-the-column) | Arrays, structs and maps are value kinds of their own: canonical bytes that carry field names, the full type as text on the column; `from_json`, `to_json`, field access and `explode` | Proposed | 2026-12 |
| [ADR-0060](2026/2026-12.md#adr-0060--enable-azure-blob-writes-per-account-for-delta-copies) | Keep ADLS read-only by default. Opt an account into the Blob API for atomic replacements, conditional creates, paged lists and deletes | Proposed | 2026-12 |
| [ADR-0069](2026/2026-12.md#adr-0069--stream-the-delta-copys-checkpoint-and-clean-up-a-sorted-json-lines-snapshot-row-grouped-checkpoints-and-orphans-found-by-a-merge-of-sorted-streams) | The Delta copy keeps its replay as sorted JSON lines (snapshot format 2), merges it with the sorted changes of the entries after it as a stream, writes the checkpoint a row group of `CheckpointGroupRows` actions at a time, and finds orphan data files by merging the sorted listing with the sorted snapshot, so their memory no longer grows with the table | Proposed | 2026-12 |

### API design

| ADR | Decision | Status | Record |
|-----|----------|--------|--------|
| [ADR-0005](2026/2026-12.md#adr-0005--use-generic-methods-where-go-allows-package-functions-for-type-wrapping-operators-and-an-erased-runtime-graph) | Generic methods where allowed; package functions for type-wrapping operators; typed API over an erased graph | Accepted | 2026-12 |
| [ADR-0007](2026/2026-12.md#adr-0007--make-struct-free-dynamic-rows-the-primary-data-model-with-go-and-sql-binding-into-one-logical-plan) | Dynamic rows are primary; Go and SQL bind into one logical plan | Accepted | 2026-12 |
| [ADR-0013](2026/2026-12.md#adr-0013--keep-a-package-public-only-when-users-need-it-put-the-rest-under-internal) | A package is public only when users need it; the rest lives under `internal/` | Accepted | 2026-12 |
| [ADR-0023](2026/2026-12.md#adr-0023--make-no-compatibility-promise-before-10-break-apis-formats-and-checkpoints-when-the-cleaner-design-needs-it) | No compatibility promise before 1.0; break APIs, formats and checkpoints when the cleaner design needs it | Accepted | 2026-12 |
| [ADR-0027](2026/2026-12.md#adr-0027--bind-each-parameter-value-as-one-literal-of-its-declared-type) | A parameter declares a type; each value is checked and goes into the SQL as one literal of it; the short form is a string; no raw form | Proposed | 2026-12 |
| [ADR-0037](2026/2026-12.md#adr-0037--give-auto-cdc-per-column-merge-rules-with-on-update-set-applied-in-sequence-order) | AUTO CDC takes `ON UPDATE SET col = expr` over `target.c` and `source.c`; rules apply in sequence order, so late events give the same table; `IGNORE NULL UPDATES` is the COALESCE rule | Proposed | 2026-12 |
| [ADR-0038](2026/2026-12.md#adr-0038--compare-contracts-from-the-readers-side-refuse-an-unannounced-break-and-sort-declared-rules-into-four-quality-dimensions) | `stream contract diff` classifies each contract change as breaking or compatible for readers; a break passes only with a new major `VERSION`, also in validate and deploy; declared rules sorted into completeness, uniqueness, timeliness and validity | Proposed | 2026-12 |
| [ADR-0043](2026/2026-12.md#adr-0043--bind-temporary-views-in-and-exists-subqueries-row_number--1-and-window-as-rewrites-onto-the-operators-we-have-with-one-new-top-one-operator) | `CREATE TEMPORARY VIEW` is inlined; `IN`/`EXISTS` in WHERE are semi joins and `NOT IN`/`NOT EXISTS` anti joins, with the SQL NULL rule for `NOT IN`; `row_number() = 1` per partition runs on a top-one operator with a fixed tie order; `GROUP BY window(ts, len)` is two keys, `window.start` and `window.end` | Proposed | 2026-12 |
| [ADR-0046](2026/2026-12.md#adr-0046--from-10-keep-the-public-surface-and-the-stored-formats-compatible-within-a-major-version-and-deprecate-before-removing) | Semantic versions from 1.0: within a major version the Go API, SQL, `stream.yaml` and saved settings, the HTTP API, the CLI and every stored format stay compatible, and a newer release reads what an older one wrote; removal only after a deprecation; `internal/` and experimental features are not covered; replaces ADR-0023 at the tag | Proposed | 2026-12 |

### Observability and lineage

| ADR | Decision | Status | Record |
|-----|----------|--------|--------|
| [ADR-0017](2026/2026-12.md#adr-0017--derive-column-lineage-from-the-plan-record-an-epochs-reads-beside-the-table-it-wrote) | Column lineage derived from the bound plan; an epoch records its reads beside the table, in the epoch's sync group, off by default | Proposed | 2026-12 |

### Operations

| ADR | Decision | Status | Record |
|-----|----------|--------|--------|
| [ADR-0010](2026/2026-12.md#adr-0010--run-pipelines-as-one-long-lived-process-with-an-embedded-dashboard-api-and-metrics) | One long-lived process: scheduler, dashboard, API and metrics | Accepted | 2026-12 |
| [ADR-0020](2026/2026-12.md#adr-0020--enforce-a-pipelines-cost-budget-only-at-an-epoch-boundary-and-label-cpu-and-memory-as-estimates) | A cost budget acts only between epochs; cpu and memory are estimates | Proposed | 2026-12 |
| [ADR-0021](2026/2026-12.md#adr-0021--define-freshness-as-backlog-age-check-it-on-a-wall-clock-and-let-a-declared-mode-do-the-triggering) | Freshness is backlog age by default, checked on the service's own wall clock; a declared eager or deferred mode does the triggering | Proposed | 2026-12 |
| [ADR-0028](2026/2026-12.md#adr-0028--resolve-secretname-from-the-environment-or-a-secrets-file-and-mask-secret-values-by-their-text) | `{{secret:name}}` from `STREAM_SECRET_<NAME>` or a secrets file; values masked by their text in every answer, log line, render and bundle | Proposed | 2026-12 |
| [ADR-0030](2026/2026-12.md#adr-0030--give-each-bearer-token-one-of-four-ordered-roles-checked-per-route-from-one-table) | Each token has one role (viewer, operator, editor, admin; the short form is admin) and optionally pipelines; one table gives every route its role, and a test checks it is complete | Proposed | 2026-12 |
| [ADR-0032](2026/2026-12.md#adr-0032--describe-each-environment-as-a-target-that-overlays-streamyaml-and-let-a-target-refuse-saved-settings) | One `stream.yaml` with `targets:` that overlay the file, chosen with `--target` or `STREAM_TARGET`; `saved_settings: refuse` makes a target run from the file only; drift and a patch to commit | Proposed | 2026-12 |
| [ADR-0039](2026/2026-12.md#adr-0039--run-each-pipeline-as-a-named-service-identity-that-limits-its-secrets-and-storage-and-record-it-beside-the-actor) | A pipeline runs as an identity from `identities:` (`run_as`); the identity limits the secrets its SQL binds and the storage its sources open; each update records the actor and the identity; only an admin changes `run_as`; no file written holds a secret in clear | Proposed | 2026-12 |
| [ADR-0040](2026/2026-12.md#adr-0040--free-the-checkpoint-lease-of-a-stopped-process-on-the-same-machine-at-once-and-make-the-shutdown-grace-a-server-setting) | A lease record names its machine and process; a start on that machine takes the hold of a process that is gone at once; `server.shutdown_grace` and `--shutdown-grace` set the stop grace | Proposed | 2026-12 |

## Years

| Year | Decisions | Index |
|------|-----------|-------|
| 2026 | 55 | [2026/INDEX.md](2026/INDEX.md) |

# Features to take from trending and peer projects

- **Status:** Research note. Nothing here is decided. We take ideas, not
  code: no code from these projects is copied, whatever its licence.
- **Written:** 2026-12-18.
- **Why:** the owner asked which recent projects overlap with stream, and
  which of their features stream should adopt.

## 1. Method and coverage

1. **Trending sweep.** risingrepos.com ranks repositories whose recent
   star pace jumps above their usual pace. I read every daily board from
   2026-11-19 to 2026-12-18 and the November monthly page, and ran 19
   topic searches (streaming, CDC, lakehouse, materialized view, and so
   on). The bottom of most boards (about rank 210 and lower) was read
   only through a summary, and some lowest ranks were not read.
2. **Peers added by hand.** The sweep found no direct competitor, so I
   added the projects that are the real prior art for stream: SQLMesh,
   Dagster, Feldera, RisingWave, Arroyo and DuckLake.
3. **Review.** For each project, a reader went through the README and its
   main docs pages, and listed what stream should take and what it should
   not. Claims are from the projects' own docs; speed figures are vendor
   claims and were not checked.

## 2. What the sweep found

No trending repository in the window is a declarative pipeline engine
like stream. The data-engineering projects that trended were these:

| Project | Stars (30-day gain) | What it is | Fit |
| --- | --- | --- | --- |
| datazip-inc/olake-go | 2.6k (+613) | Database CDC into Iceberg and Parquet | Strong (CDC) |
| datazip-inc/olake-fusion | 278 | Iceberg compaction and clean-up | Partial (maintenance) |
| motease/tibridge-ce | 431 | CDC replication with compare and repair, Go | Strong (CDC) |
| posit-dev/pointblank | 596 (+88) | Data validation library | Partial (quality) |
| man-group/ArcticDB | 3.1k (+303) | Versioned DataFrame store on S3 | Partial (versions) |
| unitycatalog/unitycatalog | 4.1k (+195) | Open catalog for Delta and Iceberg | Adjacent (catalog) |
| dbt-labs/metricflow | 1.9k (+63) | Semantic metrics layer | Adjacent |
| malisper/pgrust | 6.7k (+883) | Postgres in Rust | Weak |

Just before the window: **slothflowlabs/duckle** (1.6k, last ranked
2026-10-05) is the closest match to stream of everything found: visual
ETL on DuckDB with CDC, quality and lineage. Also bruin-data/bruin,
galaxy-io/filament, apache/fluss and lance-format/lance. Most of the rest
of the boards was AI-agent tooling and ontology projects, which are out of
scope.

## 3. What stream already has

Several ideas are already in stream. Do not rebuild them:

- table contracts with a compatibility check (`stream contract`);
- quarantine of bad rows, which is what Duckle calls dead-letter routing;
- expectations with warn, drop and fail, plus whole-result gates;
- retention, and internal compaction of state;
- the dry-run plan with per-table decisions (pipeline settings, PR #9).

## 4. What to take, ranked

Ranked by how directly each item serves the order in the
[direction review](2026-12-17-direction-review.md): numbers first, then
outside readers, bounded state, SQL coverage and operations.

### Tier 1: serves a release blocker

| # | Feature | From | Serves |
| --- | --- | --- | --- |
| 1 | **Exact aggregates by type.** `SUM`, `AVG`, `COUNT`, `VAR` over integers and `DECIMAL(p, s)` (up to 38 digits) keep exact running values. Over `DOUBLE`, the same aggregates recompute the changed groups instead of keeping a running float. Integer and decimal overflow is a runtime error, never a wrap. Bare `FLOAT` is refused because dialects disagree on its size. | Feldera | Blockers 1 and 2 (totals drift, `DECIMAL` is a float) |
| 2 | **An unbounded-state lint.** At validate time, flag every join, aggregate, `DISTINCT` and key index whose state can grow without limit, when the input is a stream. A small dimension table can carry an `expected_size` hint so a join on its key counts as bounded. | Feldera | Blocker 7 (unbounded state); cheap, and useful before watermarks exist |
| 3 | **Lateness and watermark declarations.** Feldera: `LATENESS` on a column plus `append_only` tables. RisingWave: `WATERMARK FOR col AS col - INTERVAL '5' SECOND [WITH TTL]`, where TTL drops late changes and cleans table state. Pick one syntax for S1. | Feldera, RisingWave | Blocker 7, roadmap S1 |
| 4 | **Time travel in SQL.** `FROM t AT (VERSION => 2)`, and `table_changes('t', 2, 5)` returning the row changes with their version and kind. **Done** (PR #31, ADR-0033). | DuckLake | Lineage and debugging; reuses stream's existing versions |

### Tier 2: outside readers and the table format

| # | Feature | From | Serves |
| --- | --- | --- | --- |
| 5 | **Idempotent commit replay** for the Delta copy: replaying a commit that was already accepted (same version and file) succeeds instead of failing. **Done** on `feat/hardening`: the data file's name comes from the table version and its bytes, so a replay writes the same commit, and a run that finds that commit at its Delta version takes it as its own. A crash test covers every write of a copy run. | Unity Catalog | The Delta copy (G1, G2), exactly-once |
| 6 | **Catalog REST API with short-lived credentials**: tables addressed by `catalog.schema.table`, and a call that returns temporary storage access for one table, so an outside engine can read without bucket keys. | Unity Catalog | Outside readers, access control |
| 7 | **Retention model**: named snapshots or tags pin versions so clean-up cannot delete them, and a per-write option drops old history. **Tags done** (PR #31, ADR-0033); the per-write option is built as `pipelines.retention.*` (`feat/retention`, ADR-0036). | ArcticDB, Lance | Retention UX, time travel |
| 8 | **Per-table maintenance settings**: opt-in, with a schedule per tier (light compaction, full compaction, snapshot expiry, orphan-file clean-up). **Built** as `pipelines.maintenance.<tier>` (`feat/retention`, ADR-0036). | olake-fusion | Fits the new settings page; extends retention |
| 9 | **Postgres wire protocol** for reading tables, so psql, BI tools and JDBC work unchanged. | RisingWave | Outside readers; larger effort, consider after the Delta copy |

### Tier 3: the pipeline-settings roadmap

These map onto the [settings roadmap](2026-12-18-pipeline-settings-roadmap.md).

| # | Feature | From | Serves |
| --- | --- | --- | --- |
| 10 | **Indirect change categories** in the plan: say for each downstream table whether it is "indirectly breaking" or "indirectly non-breaking", and skip the backfill of indirect non-breaking ones. `plan --explain` lists per table the action (create, recompute, full refresh, check). **Built** (`feat/plan-explain`, ADR-0035): `stream validate --explain`, `action` and `category` in every API plan, and kept tables in the engine. | SQLMesh | Fix B2 (plan the way back); clearer previews |
| 11 | **Environments as views over versioned tables.** A dev environment points at its own table versions; promoting it to prod swaps pointers with no recompute. | SQLMesh | Phase 3 targets; stream's versioned tables make this cheap |
| 12 | **`stream render`**: print the exact SQL after `{{name}}` expansion, including the full-refresh form. | Bruin | Parameters: users can see what will run |
| 13 | **Protect history from full refresh**: an AUTO CDC type 2 table can refuse a full refresh unless forced, because a rebuild loses history the source no longer has. | Bruin | Safety of full refresh and of one-off runs |
| 14 | **Blocking versus non-blocking checks**, retries per check, and a checks-only re-run that does not recompute. **Done** (`feat/quality-checks`): `NON BLOCKING`, `RETRIES n`, `stream check` and `POST /api/pipelines/{p}/checks/run`. | Bruin | Expectations UX |
| 15 | **Merge rules per column** in AUTO CDC: overwrite on update, or a custom expression such as `GREATEST(target.x, source.x)`. **Done** (PR #36, ADR-0037): `ON UPDATE SET`, and `IGNORE NULL UPDATES`. | Bruin, Fluss | AUTO CDC beyond type 1 and 2 |
| 16 | **Rule ids that fail on typos**: running a check id that does not exist is an error. | datacontract-cli | Same lesson as review finding S6 |

### Tier 4: quality library and operations

| # | Feature | From | Serves |
| --- | --- | --- | --- |
| 17 | **A named check library** next to SQL expectations: uniqueness on a column set, value ranges, outliers (IQR), schema match, aggregate totals, reconcile with another table. **Done** (`feat/quality-checks`): gate rules `unique`, `range`, `outliers_iqr`, `schema_matches` and `reconcile` (with sum, count, avg, min or max totals); see ADR-0034. | pointblank | Expectations that are not one-row predicates |
| 18 | **Graded thresholds**: warning, error and critical as counts or fractions, each with its own action, and `--fail-on critical` for CI. **Done** (`feat/quality-checks`): `WARN/ERROR/CRITICAL AT n THEN LOG/FAIL UPDATE/QUARANTINE/PAUSE PIPELINE`, `stream run --fail-on` and `stream check --fail-on`. | pointblank | Connects row expectations and whole-result gates |
| 19 | **Keyed diff of two versions**: match, changed, missing, extra and duplicate-key counts by primary key. **Done** (PR #31). | pointblank, Duckle | The data inspector; review of one-off runs |
| 20 | **Contract diff between two files** that fails on a breaking change, and quality dimensions (completeness, uniqueness, timeliness...). | datacontract-cli | Extends stream's existing contracts to consumers |
| 21 | **Support bundle**: one command collects logs, config, metrics and the graph, with flags to leave out the SQL and the graph, and with secrets redacted. | Feldera | Support and bug reports |
| 22 | **Checkpoint on SIGTERM**, so a normal stop resumes with no replay. Done on `feat/platform-tests` (PR #29): `Engine.Drain` finishes the epoch in progress. | Feldera | Restart time |
| 23 | **Failure view with the compiled SQL** and the engine error side by side. **Done** (`feat/quality-checks`): the update page and `stream run` show the failed table and operator, its SQL, its plan and the error. | Duckle | Debugging, especially with parameters |
| 24 | **An agent interface** (MCP tools over the existing HTTP API). | RisingWave | Cheap; the API already exists |

### Parked: database CDC sources

The direction review pauses database change feeds (N2). When that work
starts, take these:

- **olake-go:** Postgres `pgoutput`, MySQL binlog and MongoDB oplog readers
  with resumable state. Also its choice of Iceberg delete format to match
  the reading engine.
- **tibridge-ce:**
  - preflight checks of source settings (binlog format, row image);
  - resume only while the source log still has the checkpoint, otherwise
    stop with an error instead of silently copying everything again;
  - compare and repair after replication.
- **filament:** a checkpoint moves forward only after the batch is written
  and verified.

## 5. What not to copy

- Kubernetes-first deployment, a pod per pipeline, or a separate control
  plane (Feldera enterprise, filament's Postgres and NATS, olake-fusion's
  Spark): stream is one binary.
- Two storage tiers (RisingWave's row store plus Iceberg): it doubles the
  storage surface.
- No transactions (ArcticDB): stream's epoch commits are a strength.
- LLM-written checks, synthetic data and dozens of export formats
  (pointblank, datacontract-cli, Duckle): not deterministic, or scope
  creep.
- Interactive y/n prompts on apply (SQLMesh): keep stream
  non-interactive, with explicit flags.
- Default admin passwords and usage telemetry that is on by default
  (olake). If stream ever collects telemetry, it is off unless the user
  turns it on.
- Licences: ArcticDB is BSL 1.1 (paid licence for production); MetricFlow
  was AGPL and BSL before 0.209. Ideas only, as everywhere here.

## 6. Built first

The owner asked for the three items that fit the project best. Item 1
(exact sums under updates) had already landed on `main`; only a real
`DECIMAL` type is left, and it changes the stored format, so it needs an
ADR first. The three built on branch `feat/peer-features`:

1. **Unbounded-state warning** (item 2). `stream validate` lists each
   operator that keeps state, warns about state that grows with every
   input row (joins, `DISTINCT`, `min`, `max`, `count(DISTINCT)`), and
   accepts `TBLPROPERTIES ('state.expected_rows' = 'N')` as the author's
   statement that the state stays small.
2. **`stream render`** (item 12). It prints every SQL file with its
   `{{name}}` parameters filled in from stream.yaml, the saved settings and
   `--param`, with `--json` for tools.
3. **Protection from a full refresh** (item 13), under the Databricks name
   `pipelines.reset.allowed = false`. A full refresh that would drop such a
   table is refused before anything is dropped, including a cascade from
   an upstream pipeline. Databricks keeps the table and refreshes the rest;
   stream refuses the whole refresh for now.

Wave 3 built items 4, 7 and 19 on branch `feat/time-travel` (PR #31):

- **Time travel in SQL** (item 4). `FROM t AT (VERSION => n)`,
  `AT (TIMESTAMP => '...')` and `AT (TAG => 'name')` in a materialized
  view, and `table_changes('t', first, last)` with `_commit_version`,
  `_commit_timestamp` and `_change_type`. A streaming table refuses both.
  `stream show` reads an older version with `--version`, `--tag` or `--at`.
- **Tags** (item 7). `stream tag create|list|delete`, the API and the
  dashboard's Versions tab. Clean-up keeps a tagged version's log entry
  and data files. The stored format is in ADR-0033 (Proposed).
- **Keyed diff** (item 19). `stream diff`, `GET .../diff` and **Compare
  two versions** on the Versions tab. The key is the one given, else the
  contract key, else the AUTO CDC keys, else the whole row.

Wave 4 built item 20 on branch `feat/contract-diff`:

- **Contract diff and quality dimensions** (item 20). `stream contract
  diff OLD NEW` (and `DIR` against the catalog) classifies each change as
  breaking or compatible for readers and exits 1 on a break that no new
  major `VERSION` announces; validate and a deploy make the same check.
  `stream contract quality`, `GET /api/pipelines/{p}/quality` and the
  table page sort declared rules into completeness, uniqueness, timeliness
  and validity. See ADR-0038 (Proposed) and
  [the plan](2026-12-20-contract-diff.md).

## 7. Recommended next steps

1. Read Feldera's decimal and aggregate design in depth before fixing
   blockers 1 and 2. It is the most directly useful prior art found.
2. Use SQLMesh's indirect categories (item 10) in the fix for review
   finding B2 of the settings change.
3. Write a short ADR proposal choosing the watermark syntax (item 3)
   before S1 starts.

## 8. Gaps in this research

- **Dagster:** only the landing page was read; the run config, backfill,
  pool and freshness pages were found but not opened.
- **SQLMesh:** the plan and environment concept pages were not read. The
  docs do not state the full rule that decides breaking versus
  non-breaking.
- **DuckLake and Lance:** their specification pages were not read.
- **RisingWave:** no page was found for `EMIT ON WINDOW CLOSE`, or for how
  join and aggregate state is cleaned. Only TTL on tables is documented.
- **Feldera:** its docs do not state what happens on overflow in `SUM` or
  in decimal arithmetic.
- **Sweep:** the lowest-ranked rows of most daily boards were read only
  through a summary.

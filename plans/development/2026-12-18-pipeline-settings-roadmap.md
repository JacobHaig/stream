# Pipeline configuration: principal review and roadmap

- **Status:** Proposal, in progress. It ratifies no ADR. The order is a
  recommendation for the owner. Section 0 says what is done.
- **Written:** 2026-12-18, after the first settings change
  ([design](2026-12-18-pipeline-settings.md)). **Updated:** 2026-12-19,
  with the fixes for B1 and B2, the
  [peer features](2026-12-18-peer-features.md) (on `feat/peer-features`)
  and the
  [dashboard information architecture](2026-12-19-dashboard-information-architecture.md).
- **Why:** the first change gives settings, parameters, per-run overrides
  and compute pools. This file says what users of comparable tools expect,
  where stream stands, what must be true before the feature can be trusted,
  and in which order to build the rest.

## 0. Where things stand (2026-12-20)

Three tracks share this roadmap: pipeline settings (sections 1 to 5), the
features taken from peer projects (section 8) and the dashboard's
information architecture (section 9).

Waves 1 to 3 merged to `main` on 2026-12-19 and 2026-12-20, except
quality checks, which is still in review. Wave 4 streams are listed with
their branch; each opens its own PR.

| Item | Status | Where |
| --- | --- | --- |
| Settings, `{{name}}` parameters, one-off runs, compute pools; B1, B2, S6 | On main | #9 |
| S1, S2, S3, S5, L1, L2, L3, settings fixtures, settings record per update | On main | #21 |
| Protected tables, operator-state warnings, `stream render` | On main | #11 |
| Exact integer maths and `DECIMAL(p, s)` (direction review blockers 1 and 2) | On main; ADR-0026 Proposed | #14 |
| DECIMAL in Delta, exact JSON and CSV decimals, exact VAR and STDDEV, a decimal oracle measure | On main | #22 |
| Watermarks; state bounds for aggregates, inner joins, DISTINCT (blocker 7, first part) | On main; ADR-0029 Proposed | #23 |
| S4: typed parameters; secret references; JSON Schemas (Phase 1 items 1, 4, 6) | On main; ADR-0027, ADR-0028 Proposed | #27 |
| Settings history, diff, rollback; named tokens and actors (Phase 1 items 2, 3) | On main | #24 |
| `stream settings`, `stream support-bundle`, `stream mcp` | On main | #16, #17, #19 |
| Timeouts, retry policy, webhooks, pool priority and visibility, maintenance windows (Phase 2 items 1, 2, 3, 5) | On main | #26 |
| Dashboard levels and the Overview (IA phases 1, 2) | On main | #15, #18 |
| Pipeline and table graph styles, `table_kinds` (IA phases 3, 4, G3) | On main | #12 |
| Nested routes, pipeline tabs, column panel, G1, G2 (IA phase 5) | On main | #25 |
| The editor's role and discovery (IA phase 6, G4); the editor opens every example's SQL | On main | #13, #28 |
| The check script's engine timeout; epochs regression test counts allocations | On main | #20, `221e8ae` |
| Backfills over parameter values (Phase 2 item 4): API, `stream backfill`, a Backfills tab; values run one at a time | On main; ADR-0031 Proposed | #34 |
| Environments (targets), drift and promotion, `saved_settings: refuse` (Phase 3 items 1, 2; decision 2) | On main; ADR-0032 Proposed | #33 |
| Roles and permissions (Phase 3 item 3): viewer, operator, editor, admin per token, optional pipeline scopes, one route table with a completeness test, role-aware dashboard, CLI and `stream mcp` | On main; ADR-0030 Proposed | #30 |
| State bounds part 2: state TTL, outer, semi and anti joins, late-row quarantine, joins on disk | On main | #32 |
| Time travel in SQL, keyed diff of two versions, retention tags (peer items 4, 7, 19) | On main; ADR-0033 Proposed | #31 |
| Linux test runs and tests against real S3, ADLS and Kafka services; checkpoint on SIGTERM (direction review blockers 3, 5; peer item 22) | On main | #29 |
| Contract diff for readers, the announce rule, quality dimensions (peer item 20) | On main; ADR-0038 Proposed | #38 |
| Hardening: one-off run tests, Delta copy replay (peer item 5), restart after a kill on the same machine, `server.shutdown_grace` | On main; ADR-0040 Proposed | #39 |
| Quality checks: blocking and graded checks, a check library, checks-only re-run, failure view with compiled SQL (peer items 14, 17, 18, 23) | Wave 3, in review; ADR-0034 Proposed | `feat/quality-checks`, #35 |
| Indirect change categories, `stream plan --explain` (peer item 10) | Wave 4; ADR-0035 | `feat/plan-explain` |
| Tag and clean-up race, a per-write history limit, per-table maintenance (peer items 7, 8) | Wave 4; ADR-0036 | `feat/retention` |
| AUTO CDC merge rules per column (peer item 15) | Wave 4; ADR-0037 | `feat/cdc-merge-rules` |
| Run-as identity (Phase 3 item 4); secrets masked on disk; MCP settings dry run with the version; secret references in the editor | Wave 4; ADR-0039 | `feat/run-as` |
| Watermarks from a table of another pipeline | Wave 4; ADR-0041 | `feat/cross-pipeline-watermarks` |
| Compute on separate machines (Phase 4) | Open | M8, M9 |
| Licence, module path, 1.0 scope, ratifying the Proposed ADRs (direction review blockers 4, 6, 8) | Owner decisions | |

### What B1 and B2 now do

- **B1.** The scheduler installs a one-off run's definition only when its
  update holds its slots, and puts the pipeline's own definition back as
  soon as `RunPipeline` returns, with any outcome. Every update also puts
  it back before it starts, as a safety net. A queued run that is
  canceled, paused or dropped at shutdown installs nothing. A run whose
  pipeline got a new definition while it waited (a deploy or a settings
  change) fails without running.
- **B1, found while fixing it.** A one-off run cannot add, drop or move a
  source. The engine keeps a source's progress under its name, so a run
  that read another folder under the same name started from the offsets
  of the pipeline's folder, and the tables it feeds tried to replay a
  history that folder did not have. Such a run is now refused up front
  with a clear message. Backfills of another folder (Phase 2, item 4) now
  have their own design: a source name per place, in ADR-0031.
- **B2.** The engine plans the round trip (`PlanRoundTrip`): the run's
  decisions, and the decisions of the update after it, given the tables as
  the run leaves them. The API returns both (`changes`,
  `revert_changes`) and `warnings` for a table that is computed again
  twice or keeps the run's rows. A run whose way back is breaking is
  refused with 409, even with `full_refresh`. The run dialog shows the
  two lists, and the banner says the saved settings come back when the
  update ends.

## 1. What people expect

A user who comes from Databricks SDP, Airflow, Dagster or dbt brings these
expectations. "Have" means the first change gives it.

| Expectation | Where they saw it | stream |
| --- | --- | --- |
| Change config without a deploy | SDP pipeline settings, Dagster launchpad | Have |
| Values in SQL from config | SDP `${key}`, dbt `var()`, Airflow Jinja | Have, as text (`{{name}}`) |
| Run once with other values | Airflow "trigger with config", Dagster run config, Databricks job parameters | Have |
| Pick a compute size per pipeline | SDP clusters and serverless, Airflow and Dagster pools | Have, inside one process |
| Typed parameters, safe in SQL | Databricks named parameter markers, dbt typed vars | Have: a value is bound as a literal of its type; only `identifier` is spliced, after a grammar check (ADR-0027) |
| Secrets that never show in the UI or logs | Databricks secret scopes, Airflow connections | Have: secret references, resolved on the server and never shown (ADR-0028) |
| Each run records the exact settings it used | Dagster run config, Airflow `conf` on the DAG run | Have: a content hash per update, and its record |
| Who changed what, and when; roll back | Databricks pipeline event log, Git history | Have: every version with its actor and reason, diffs, rollback |
| Two editors cannot overwrite each other silently | ETags on every config API | Have: `If-Match` on the settings |
| Environments (dev, staging, prod) | Databricks Asset Bundle targets, dbt targets | Have: `targets:` in `stream.yaml` (`feat/environments`) |
| Settings as code: export to the repo, review in a PR | Bundles, dbt, Dagster definitions | Have: drift on the settings page and the Overview, the keys to commit, `stream settings drift` for CI (`feat/environments`) |
| Retries, timeouts, alerts on failure | Every scheduler | Have: a timeout and a retry policy per pipeline; webhooks with rules (`feat/ops-policies`) |
| Backfill over a range of values | Airflow and Dagster backfills | Have: one update per value, with a dry run, cancel and resume (`feat/backfills`); not N in parallel |
| Permission to view, run or configure, apart | Databricks ACLs, Airflow roles | Have: viewer, operator, editor and admin roles per named token, with optional pipeline scopes (ADR-0030) |
| Compute that is really separate machines | All of them | Planned (M8, M9) |

## 2. How a principal engineer builds this

Six rules. Each one is cheap now and expensive after 1.0.

1. **The effective settings are one artifact.** Resolve the layers into
   one document, give it a content hash, and store it with every update.
   An update is then reproducible: "update 41 ran with settings `a3f9…`".
   Diffs, rollback and audit all fall out of this one record.
2. **Parameters are typed and bound, not pasted.** A parameter declares a
   type (`string`, `int`, `decimal`, `date`, `timestamp`, `bool`, and
   `identifier` for table or column names). A value goes into the plan as a
   literal of that type. Only `identifier` is spliced into the text, and
   only after it passes the identifier grammar. Then a value can never
   change the shape of a query.
3. **Every write is conditional and recorded.** PUT takes `If-Match` with
   the settings version; a stale write returns 412. Each saved version keeps
   who, when, why and the previous version.
4. **The file in the repo stays the source of truth.** Saved settings are an
   operator layer for live tuning. The product must make it easy to move
   them into `stream.yaml` (export, or a patch) and must show drift between
   the two.
5. **Failure leaves one of two states.** A settings change either applies
   fully or not at all, across the saved file, the trigger and the running
   definition, including after a crash between steps. Test it with fault
   injection, not by reading the code.
6. **Formats get a version and a promise.** The saved-settings file and the
   API carry a version, the loader migrates old versions, and the
   compatibility promise of M15 covers them.

## 3. Quality bar for every item below

An item is done when all of these hold. "It works in the demo" is not on
the list.

- **Contract first.** The API and file shapes are in `server/API.md` and a
  plan before the code. A format that will freeze at 1.0 gets an ADR.
- **Tests at the right level.** Merge rules: table tests and property tests
  (a layer over nothing is itself; parameters merge key by key). Scheduler:
  race tests for cancel, pause, shutdown and a deploy during an override.
  Save path: fault injection at each step. CLI and API: end to end against a
  real server on a random port.
- **No silent fallback.** A missing value, an unknown pool or a stale
  version is an error with the file, field and fix.
- **Observable.** Every change is an event with the actor and the diff.
  Pools export queue time and slot use as metrics.
- **Secure by default.** Changing settings is a separate permission from
  running. Secrets never reach the UI, the log or the saved file.
- **Accessible UI.** Keyboard reachable, labelled inputs, both themes, the
  seven widths the dashboard already tests, and the fixtures updated.
- **Documented in plain English**, with one example per field.

## 4. Roadmap

Ordered. Each phase is a set of PRs, and each PR is one deliverable.

### Phase 0. Make the first change trustworthy (before merge)

B1, B2 and S6 are fixed (section 0). Items 1 to 3 are done on
`feat/settings-hardening`:

1. **S1, S2, S3, S5** from section 5, each with the missing test that
   section names. Done. A change applies to the saved file, the trigger
   and the definition together or not at all; a pending full refresh
   survives a restart; a bad saved file holds back only its pipeline; a
   change to a busy pipeline waits for its idle point (202, `pending`);
   `If-Match` guards PUT and DELETE (412).
2. **Fixtures** for the settings endpoints so `?fixtures=1` works, and a
   fixture of a pipeline during a one-off run. Done.
3. **A per-update record** of the effective settings and their hash
   (rule 1). Done: each update has `settings_hash`, and
   `GET .../settings/records/{hash}` returns the record.
4. **The local check must pass as written.** Done: `scripts/check.sh`
   ran `go test -race ./...` with Go's 10-minute default, and the engine
   suite alone takes 9 to 10 minutes under `-race`, so the pre-push hook
   failed. It now uses `-timeout 40m`. Making the engine suite faster
   (its slowest tests behind `-short`) is still worth doing.
5. **Merge order.** Land PR #9, then rebase `feat/peer-features` on
   `main` and open it as its own PR. Then the dashboard track starts
   (section 9), because its Phase 2 fixtures need the settings fields.

### Phase 1. Safe and accountable (next)

1. **Typed parameters with bound values** (rule 2). A declaration such as
   `parameters: {min_amount: {type: decimal, default: 10}}`, with the
   short form kept for strings. The editor can then open SQL that uses
   parameters, because a typed placeholder parses. *Done on
   `feat/typed-parameters` (ADR-0027, Proposed), except the editor:
   it still opens only SQL without secrets, with the values bound.*
2. **History** (rule 3; `If-Match` is done in Phase 0): a
   `GET .../settings/history`, a diff between any two versions, and a
   one-click rollback in the UI. Done: each version keeps who, when,
   why, the version before and the content hash;
   `history.settings_versions` bounds it.
3. **Actor identity in events.** Tokens get a name, and every change and
   run records it. Done: `server.tokens` names tokens (`auth_token` is
   `default`), and events, updates and the settings history record it.
4. **Secret references**: `{{secret:name}}` resolved from environment
   variables or a secret file at run time, masked everywhere, and refused
   in the saved layer as a plain value. *Done on `feat/typed-parameters`
   (ADR-0028, Proposed).*
5. **`stream settings` CLI**: `show`, `diff`, `set`, `reset` and `export`
   (prints the YAML to paste into `stream.yaml`). `stream validate` checks
   the saved settings too.
6. **A JSON Schema** for `stream.yaml` and the settings body, served by the
   API and used by the UI form and editors. *Done on
   `feat/typed-parameters`: served at `/api/schema/stream.yaml` and
   `/api/schema/settings`. The settings form checks each value by its
   type in the browser; it does not read the schema.*

### Phase 2. Operate it day to day

1. Per-pipeline **update timeout** and **retry policy** (count, backoff,
   which errors) as settings.
2. **Notifications**: a webhook on failure, on a breached freshness bound
   and on a settings change. Slack and email are adapters over the webhook.
3. **Pool visibility**: "queued: pool `large` is full (1 of 1)" on the
   pipeline page; queue time and slot use as metrics; a priority per
   pipeline within a pool.
4. **Backfills**: run a pipeline over a list or range of parameter values
   (for example one run per date), one at a time or N in parallel within
   its pool, with one progress view.
5. **Maintenance windows**: pause a pipeline or a pool on a schedule.

Items 1, 2, 3 and 5 are built on `feat/ops-policies` (PR #26):
`timeout`, `retries` and `priority` are settings in every layer;
`notifications:` posts signed JSON or Slack messages by rule, on its own
bounded queue per target; a full pool serves by priority and says why an
update waits; `maintenance:` holds a pool or a pipeline on a cron
schedule. `freshness.webhook` is gone: a rule on the freshness events
replaces it.

Item 4 is built on `feat/backfills` (PR #34, ADR-0031 Proposed). Each
value is an update of the pipeline that reads the value's input under a
source name of its own, so the pipeline's own offsets do not move, and
keeps every table as the pipeline defines it. The values run one at a
time: the engine runs one update of a pipeline at a time, and N values in
parallel need each value to run as its own pipeline (option B of the
plan, `plans/development/2026-12-19-backfills.md`). A later recompute or
full refresh drops a backfill's rows.

### Phase 3. Environments and governance

1. **Targets**: `targets: {dev: {...}, prod: {...}}` overlays in
   `stream.yaml`, chosen with `--target`. The same project runs in each
   environment with its own storage, pools and parameters. *Done on
   `feat/environments` (ADR-0032, Proposed): also `STREAM_TARGET`,
   `stream config show --target`, and the JSON Schema.*
2. **Drift and promotion**: the UI shows when saved settings differ from
   the file and offers the YAML patch to commit (rule 4). *Done on
   `feat/environments`: the settings page and the Overview show the
   drift, `GET .../settings/patch` and `stream settings export --target`
   give the keys, and `stream settings drift` exits 1 for CI.*
3. **Roles**: viewer, operator (run, pause), editor (settings, deploy),
   admin. One token per role at first; an identity provider later.
4. **Run-as identity** for storage access, when the access-control work
   from the direction review starts. *Done on `feat/run-as` (ADR-0039,
   Proposed): `identities:` in `stream.yaml` and a `run_as` setting; the
   identity limits the secrets the SQL binds and the storage its sources
   open; each update records the actor and the identity; only an admin
   changes `run_as`. Also: no file that stream writes holds a secret in
   clear, `dry_run_settings` takes the settings version, and the editor
   deploys SQL with secret references. Plan:
   [2026-12-20-run-as.md](2026-12-20-run-as.md).*

### Phase 4. Compute that is really separate

This is the distributed track (M8, M9), seen from the settings side.

1. A pool maps to a **worker group**. A worker joins with a pool name and
   a capacity. The scheduler places an update on a worker of its pool.
2. **Health and capacity** per pool in the UI; a pipeline whose pool has no
   live worker says so and waits; an optional fallback pool.
3. **Autoscaling** for cloud pools (min, max, idle timeout), and **quotas
   and cost** per pool.

## 5. Independent review of the first change

A reviewer that had not seen the design reasoning read the change. I
checked the two blockers against the code myself. B1 and B2 are fixed
(section 0); the should-fix items are still open.

| # | Severity | Finding | Fix |
| --- | --- | --- | --- |
| B1 | Blocker (fixed) | The saved definition comes back only when the *next* update starts. Until then the scheduled checks look at the sources of the one-off run's definition. A run with another source path leaves the pipeline watching the wrong folder, so the next update may never come. A canceled or paused one-off run leaves the override installed. | Restore at once when the one-off update ends, with any outcome, and when its request is canceled. |
| B2 | Blocker (fixed) | The dry run plans the way in, not the way back. A value that widens a column (Int to Float) is allowed going in; narrowing it back is breaking, so every later update fails until a full refresh. `new_data_only` tables keep the one-off output forever. | Plan the revert too; refuse or ask for consent when it is breaking or touches a `new_data_only` table. Document that a one-off run writes to production tables. |
| S1 | Should fix (fixed) | The saved file is written before the definition is replaced. A crash between the two, or a restart before a queued full refresh runs, starts the new definition without its refresh. A saved file that names a removed pool stops the whole server, and the error does not name the file. | Write the file last, or persist a pending refresh. Name the file in load errors; skip only that pipeline. |
| S2 | Should fix (fixed) | When the definition swap fails, the rollback restores the trigger *after* freshness adjustment as if it were the configured one. | Keep and restore the configured trigger. |
| S3 | Should fix (fixed) | Any definition change needs the pipeline idle, and no refresh running anywhere. A busy or continuous pipeline gets 409 nearly every time. | Queue the change and apply it at the next idle point. |
| S4 | Should fix (fixed on `feat/typed-parameters`) | `{{name}}` is pasted as text. `O'Brien` breaks the SQL and a crafted value rewrites it. | Typed parameters (roadmap Phase 1, item 1). |
| S5 | Should fix (fixed) | PUT replaces the whole saved layer with no version check. Two tabs overwrite each other silently. | `If-Match` on PUT and DELETE. |
| S6 | Should fix (fixed) | A parameter name that no SQL uses is accepted, so a typo is silently a no-op. | Reject unreferenced names. |
| L1 | Later (fixed) | An editor deploy reads the pipeline spec outside the reservation, so it can reinstall settings from before a save. | Read the spec inside the reservation. |
| L2 | Later (fixed) | The parameter scanner does not honour backslash escapes in strings, but the SQL lexer does, so `'it\'s -- {{x}}'` leaves `{{x}}` unexpanded. | Share the lexer's string rules. |
| L3 | Later (fixed) | A run body equal to the saved settings reports the wrong update id. `dry_run` is a query flag on PUT but a body field on run. Parameter values show in reasons and responses. | Tidy the API before it is documented as stable. |

What the review found sound: pool slots are always taken in the same order
(pool, then global), so they cannot deadlock; settings names cannot escape
the settings folder; local writes are atomic; request bodies are capped.

Missing tests that would have caught the above: the one-off run's
lifecycle (complete, fail, cancel while queued, pause), a one-off source
path, a breaking way back, rollback with freshness, concurrent PUTs, and
start-up with a stale saved file. The tests of the one-off run's
lifecycle, source path and way back now all exist:

- complete, fail, cancel while queued and pause while queued:
  `TestRunWithPutsTheOwnDefinitionBack`,
  `TestFailedRunWithPutsTheOwnDefinitionBack`,
  `TestCanceledRunWithInstallsNothing` and `TestPauseWhileRunWithIsQueued`
  in `schedule/settings_test.go`. The pause test holds the run queued for
  certain (behind a paused upstream that has not run yet) and checks that
  nothing is installed while it waits.
- a one-off source path: `TestRunWithRefusesAnotherSourcePlace`.
- a breaking way back: `TestPlanRoundTrip` in the engine, and
  `TestRunWithBreakingWayBackIsRefused` in the server, which checks the
  409, with and without `full_refresh=true`, and that nothing is queued.

These tests found no new bug.

## 6. Where this fits in the wider roadmap

The [direction review](2026-12-17-direction-review.md) asks to stop
widening until wrong totals and `DECIMAL` are fixed. I agree, and it bounds
this roadmap:

- **Now:** Phase 0 only. It hardens what has shipped. The dashboard's
  Phase 1 (section 9) can run beside it: it touches only the UI.
- **After blockers 1 and 2 of the direction review:** Phase 1. Typed
  parameters depend on the `DECIMAL` fix, so the order is natural.
- **Alongside the access-control work:** Phase 3, items 3 and 4.
- **Phase 2** when the first real user runs stream unattended.
- **Phase 4** with M8 and M9, not before.

## 7. Decisions for the owner

1. Typed parameters (rule 2) change the meaning of `{{name}}` for values:
   a string becomes a quoted literal. Make that change before anyone
   depends on the text form, or keep both with `{{raw:name}}`?
   Proposed in ADR-0027: change it now, with no `{{raw:name}}`; the
   migration is in the ADR and the README.
2. Should saved settings ever win over `stream.yaml` in production, or
   should a production target refuse a saved layer and accept only the
   file (settings as code only)? Proposed in ADR-0032: each target
   chooses with `saved_settings: allow | refuse` (default `allow`); under
   `refuse` a one-off run with its own settings is still allowed.
3. Is a webhook enough for alerts in the first version?

## 8. Features taken from peer projects

The [peer-feature review](2026-12-18-peer-features.md) ranked 24
candidates. Three are built on `feat/peer-features`; the others map onto
this roadmap or the direction review as below.

| # | Feature | Status or place |
| --- | --- | --- |
| 13 | Protect a table from a full refresh | Done |
| 2 | Unbounded-state warnings at validate time | Done (operator state list and `state.expected_rows`) |
| 12 | `stream render` | Done |
| 1 | Exact aggregates by type | Direction review blockers 1 and 2; before Phase 1 |
| 3 | Lateness and watermarks | Direction review blocker 7 |
| 10 | Indirect change categories in the plan | After B2: the round-trip plan is the base |
| 16 | Unknown names are errors | Same fix as S6 |
| 23 | Failure view with the compiled SQL | Phase 1, with `stream render` and typed parameters |
| 11 | Environments as views over versioned tables | Deferred: targets overlay the settings only (ADR-0032) |
| 14, 17, 18 | Blocking checks, a check library, graded thresholds | An expectations track after Phase 1 |
| 4 | Time travel in SQL | Done (#31; ADR-0033 Proposed) |
| 7 | Retention tags | Tags done (#31); the per-write history option is left to the table-format track |
| 19 | Keyed diff of two versions | Done (#31): `stream diff`, the API and the Versions tab |
| 5, 6, 8, 9 | Outside readers and maintenance | The table-format track, not this roadmap |
| 21, 22, 24 | Support bundle, checkpoint on SIGTERM, MCP tools | Phase 2, when stream runs unattended |

## 9. Dashboard information architecture

The owner found the dashboard confusing: the home page shows pipelines,
the Editor looks like a second list of pipelines, and a pipeline and a
table look the same. The
[information-architecture plan](2026-12-19-dashboard-information-architecture.md)
reviewed the running UI and proposes:

- **Overview** as the home page: health counts, what needs attention,
  what runs and waits, what comes next, recent updates and compute pools.
  No pipeline graph.
- **Pipelines** as the place for pipelines: a graph of how they depend on
  each other, then one pipeline's page in tabs (Graph, Updates, Tables,
  Sources, Settings, Definition).
- **Editor** for writing only, with the files it can open and why it
  cannot open the others. Today it cannot see pipelines under
  `pipelines/<name>/`, and opening a running pipeline's name shows an
  empty canvas: a bug, not a design choice.
- **Clear levels:** every page names its level (workspace, pipeline,
  table, column, update) above its title, breadcrumbs start at the
  workspace, pipelines draw as stacked cards, and tables draw as flat
  cards inside a frame for their pipeline. Other pipelines are no longer
  drawn as tables.

Seven phases, one PR each:

| Phase | Deliverable | Needs |
| --- | --- | --- |
| 1 | The level vocabulary: icons, eyebrows, breadcrumbs, card titles, colour fixes | UI only |
| 2 | Overview as home; the sidebar regrouped; Workloads becomes Updates | Fixtures |
| 3 | The pipeline-level graph style | G3 for the kind row |
| 4 | The table graph with pipeline frames | Layout groups |
| 5 | Nested routes and the pipeline page tabs | D7 |
| 6 | The editor's role, and the editor sees every pipeline | G4 |
| 7 | One table page (optional) | D4 |

Its decisions D1 to D9 are in that plan. The two that block Phase 2 are
D1 (Overview as home) and D2 (call a run an "update", a "run" or a
"job"). The plan recommends "Updates".

Order against the settings track: Phase 1 now, beside Phase 0. Phase 2
after PR #9 merges. Phases 3 to 6 alongside Phase 1 of the settings track,
because the pipeline page tabs give the Settings page its home.

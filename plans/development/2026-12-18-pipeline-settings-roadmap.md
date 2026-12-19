# Pipeline configuration: principal review and roadmap

- **Status:** Proposal. It ratifies no ADR. The order is a recommendation
  for the owner.
- **Written:** 2026-12-18, after the first settings change
  ([design](2026-12-18-pipeline-settings.md)).
- **Why:** the first change gives settings, parameters, per-run overrides
  and compute pools. This file says what users of comparable tools expect,
  where stream stands, what must be true before the feature can be trusted,
  and in which order to build the rest.

## 1. What people expect

A user who comes from Databricks SDP, Airflow, Dagster or dbt brings these
expectations. "Have" means the first change gives it.

| Expectation | Where they saw it | stream |
| --- | --- | --- |
| Change config without a deploy | SDP pipeline settings, Dagster launchpad | Have |
| Values in SQL from config | SDP `${key}`, dbt `var()`, Airflow Jinja | Have, as text (`{{name}}`) |
| Run once with other values | Airflow "trigger with config", Dagster run config, Databricks job parameters | Have |
| Pick a compute size per pipeline | SDP clusters and serverless, Airflow and Dagster pools | Have, inside one process |
| Typed parameters, safe in SQL | Databricks named parameter markers, dbt typed vars | Missing: values are pasted as text |
| Secrets that never show in the UI or logs | Databricks secret scopes, Airflow connections | Missing |
| Each run records the exact settings it used | Dagster run config, Airflow `conf` on the DAG run | Missing: only the reason text |
| Who changed what, and when; roll back | Databricks pipeline event log, Git history | Partly: an event says what changed, not who; no history |
| Two editors cannot overwrite each other silently | ETags on every config API | Missing |
| Environments (dev, staging, prod) | Databricks Asset Bundle targets, dbt targets | Missing |
| Settings as code: export to the repo, review in a PR | Bundles, dbt, Dagster definitions | Missing: saved settings stay outside the repo |
| Retries, timeouts, alerts on failure | Every scheduler | Partly: retries exist; no per-pipeline timeout; no alerts |
| Backfill over a range of values | Airflow and Dagster backfills | Missing |
| Permission to view, run or configure, apart | Databricks ACLs, Airflow roles | Missing: one token for everything |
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

The blockers B1 and B2 and the should-fix items S1 to S6 from section 5,
with the missing tests listed there, plus:

1. Fixtures for the settings endpoints so `?fixtures=1` works.
2. A per-update record of the effective settings and their hash (rule 1).
   Without it, a run override cannot be audited later.

### Phase 1. Safe and accountable (next)

1. **Typed parameters with bound values** (rule 2). A declaration such as
   `parameters: {min_amount: {type: decimal, default: 10}}`, with the
   short form kept for strings. The editor can then open SQL that uses
   parameters, because a typed placeholder parses.
2. **Optimistic concurrency and history** (rule 3): `If-Match`, a
   `GET .../settings/history`, a diff between any two versions, and a
   one-click rollback in the UI.
3. **Actor identity in events.** Tokens get a name, and every change and
   run records it.
4. **Secret references**: `{{secret:name}}` resolved from environment
   variables or a secret file at run time, masked everywhere, and refused
   in the saved layer as a plain value.
5. **`stream settings` CLI**: `show`, `diff`, `set`, `reset` and `export`
   (prints the YAML to paste into `stream.yaml`). `stream validate` checks
   the saved settings too.
6. **A JSON Schema** for `stream.yaml` and the settings body, served by the
   API and used by the UI form and editors.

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

### Phase 3. Environments and governance

1. **Targets**: `targets: {dev: {...}, prod: {...}}` overlays in
   `stream.yaml`, chosen with `--target`. The same project runs in each
   environment with its own storage, pools and parameters.
2. **Drift and promotion**: the UI shows when saved settings differ from
   the file and offers the YAML patch to commit (rule 4).
3. **Roles**: viewer, operator (run, pause), editor (settings, deploy),
   admin. One token per role at first; an identity provider later.
4. **Run-as identity** for storage access, when the access-control work
   from the direction review starts.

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
checked the two blockers against the code myself. **The change should not
merge until B1 and B2 are fixed.**

| # | Severity | Finding | Fix |
| --- | --- | --- | --- |
| B1 | Blocker | The saved definition comes back only when the *next* update starts. Until then the scheduled checks look at the sources of the one-off run's definition. A run with another source path leaves the pipeline watching the wrong folder, so the next update may never come. A canceled or paused one-off run leaves the override installed. | Restore at once when the one-off update ends, with any outcome, and when its request is canceled. |
| B2 | Blocker | The dry run plans the way in, not the way back. A value that widens a column (Int to Float) is allowed going in; narrowing it back is breaking, so every later update fails until a full refresh. `new_data_only` tables keep the one-off output forever. | Plan the revert too; refuse or ask for consent when it is breaking or touches a `new_data_only` table. Document that a one-off run writes to production tables. |
| S1 | Should fix | The saved file is written before the definition is replaced. A crash between the two, or a restart before a queued full refresh runs, starts the new definition without its refresh. A saved file that names a removed pool stops the whole server, and the error does not name the file. | Write the file last, or persist a pending refresh. Name the file in load errors; skip only that pipeline. |
| S2 | Should fix | When the definition swap fails, the rollback restores the trigger *after* freshness adjustment as if it were the configured one. | Keep and restore the configured trigger. |
| S3 | Should fix | Any definition change needs the pipeline idle, and no refresh running anywhere. A busy or continuous pipeline gets 409 nearly every time. | Queue the change and apply it at the next idle point. |
| S4 | Should fix | `{{name}}` is pasted as text. `O'Brien` breaks the SQL and a crafted value rewrites it. | Typed parameters (roadmap Phase 1, item 1). |
| S5 | Should fix | PUT replaces the whole saved layer with no version check. Two tabs overwrite each other silently. | `If-Match` on PUT and DELETE. |
| S6 | Should fix | A parameter name that no SQL uses is accepted, so a typo is silently a no-op. | Reject unreferenced names. |
| L1 | Later | An editor deploy reads the pipeline spec outside the reservation, so it can reinstall settings from before a save. | Read the spec inside the reservation. |
| L2 | Later | The parameter scanner does not honour backslash escapes in strings, but the SQL lexer does, so `'it\'s -- {{x}}'` leaves `{{x}}` unexpanded. | Share the lexer's string rules. |
| L3 | Later | A run body equal to the saved settings reports the wrong update id. `dry_run` is a query flag on PUT but a body field on run. Parameter values show in reasons and responses. | Tidy the API before it is documented as stable. |

What the review found sound: pool slots are always taken in the same order
(pool, then global), so they cannot deadlock; settings names cannot escape
the settings folder; local writes are atomic; request bodies are capped.

Missing tests that would have caught the above: the one-off run's
lifecycle (complete, fail, cancel while queued, pause), a one-off source
path, a breaking way back, rollback with freshness, concurrent PUTs, and
start-up with a stale saved file.

## 6. Where this fits in the wider roadmap

The [direction review](2026-12-17-direction-review.md) asks to stop
widening until wrong totals and `DECIMAL` are fixed. I agree, and it bounds
this roadmap:

- **Now:** Phase 0 only. It hardens what has shipped.
- **After blockers 1 and 2 of the direction review:** Phase 1. Typed
  parameters depend on the `DECIMAL` fix, so the order is natural.
- **Alongside the access-control work:** Phase 3, items 3 and 4.
- **Phase 2** when the first real user runs stream unattended.
- **Phase 4** with M8 and M9, not before.

## 7. Decisions for the owner

1. Typed parameters (rule 2) change the meaning of `{{name}}` for values:
   a string becomes a quoted literal. Make that change before anyone
   depends on the text form, or keep both with `{{raw:name}}`?
2. Should saved settings ever win over `stream.yaml` in production, or
   should a production target refuse a saved layer and accept only the
   file (settings as code only)?
3. Is a webhook enough for alerts in the first version?

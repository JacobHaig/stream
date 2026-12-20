# Pipeline settings, parameters, per-run overrides and compute pools

- **Status:** Built on the `JacobHaig/Features` branch; not merged. It
  ratifies no ADR.
- **Written:** 2026-12-18, on top of `65dd203`.
- **Why:** an operator could not change a running pipeline: not how often
  it looks for files, not its compute, not a value in its SQL. Every
  change meant an edit to `stream.yaml` and a restart. Databricks SDP
  gives pipeline configuration, parameters and compute choices; stream
  had none of these.

## 1. What a user can do now

1. **Declare compute pools** in `stream.yaml` and pick one per pipeline:

   ```yaml
   compute:
     small: {description: shared laptop cores, parallelism: 2, max_concurrent_updates: 2}
     large: {description: the 16-core host, parallelism: 8, memory_bound: 512MiB, max_concurrent_updates: 1}
   defaults:
     compute: small
   pipelines:
     reports: {compute: large}
   ```

   A pool gives its pipelines a default parallelism and memory bound, and
   limits how many of their updates run at the same time. The pool
   `default` always exists and has no limit.
2. **Use parameters in SQL** with `{{name}}`. Values come from
   `defaults.parameters`, the pipeline's `parameters:`, the saved
   settings or one run. `{{pipeline.name}}` is built in. A parameter
   inside a comment is not expanded; `\{{` writes a literal `{{`. A
   parameter with no value stops the load with the file, line and column.
3. **Change settings while the server runs**, from the dashboard's
   Settings page or `PUT /api/pipelines/{p}/settings`: the trigger (for
   example how often an `on_arrival` trigger looks for files and how long
   a file must settle), the pool, parallelism, refresh policy, schema
   evolution, the action on a failed expectation, lineage capture, the
   file-reading options and the parameters. The page shows where each
   value comes from and can reset a field to stream.yaml.
4. **Review before saving.** Every change is first a dry run. It says
   which tables will be computed again. A breaking change is refused
   unless the user asks for a full refresh.
5. **Run once with other values** ("Run with…" in the dashboard, or a body
   on `POST /api/pipelines/{p}/run`): other parameters, pool or
   parallelism for one update. The update after it goes back to the saved
   settings. The pipeline page shows a banner while a run override is in
   effect.
6. **`stream run --param NAME=VALUE --compute POOL`** gives the same
   per-run values on the command line. `stream run` also reads the saved
   settings.

## 2. Decisions

| Question | Choice | Rejected, and why |
| --- | --- | --- |
| Where do UI changes go? | A JSON file per pipeline under `<checkpoints>/_settings/`. | Writing `stream.yaml`: it loses comments and layout, and it can be read-only or under version control. Memory only: lost at restart. |
| Parameter syntax | `{{name}}` | `${name}`: Spark and shells use it, so it clashes in SQL text that is passed on. `[name]`: SQL Server quotes names with brackets. |
| Per-run values | Apply to one update, then revert. | Keep until changed: a test value would stay by accident. |
| Compute | Named pools in `stream.yaml`. | Raw numbers per pipeline only: no way to say "the large machine" once and use it in many places. |

Precedence, later wins, field by field (parameters key by key):
built-in default, then the pool's parallelism and memory bound, then
`stream.yaml` (`defaults:`, then the pipeline), then the saved settings,
then one run.

## 3. How it works

- `config` decodes the pools and parameters, merges override layers and
  computes the effective pipeline.
- `internal/sqlproject` expands `{{name}}` in each file before it parses
  it, so plans, change detection and lineage see the expanded SQL. A
  changed parameter is a changed definition, and the usual change
  decisions (recompute, new data only, breaking) apply.
- The scheduler holds a slot pool per compute pool, next to the global
  limit on concurrent updates. `Change` changes the trigger, the pool
  and the definition of a running pipeline together, at its next idle
  point, without a restart. `RunWith` replaces the definition for one
  update, and puts the saved definition back as soon as that update
  ends.
- The server keeps the saved settings and plans each change before it
  applies it. It writes the saved file last, under the same reservation
  as the swap, and swaps the old definition back when the write fails. A
  change that needs a full refresh marks the file until the refresh
  completes, so a restart runs it.
- Every update records the content hash of its effective settings, and
  the server keeps a record of each hash (`.../settings/records/{hash}`).

## 4. Limits

1. **One process.** Every pool runs in the server's own engine. A pool
   is a scheduling unit (slots, parallelism, memory bound), not a
   machine. It is the place where remote workers will attach when the
   [distributed compute plan](2026-12-09-distributed-compute-plan.md) is
   built.
2. A Go pipeline, or a pipeline that is not in `stream.yaml` (found in a
   folder or made in the editor), can change only its trigger and pool.
3. `freshness` and `budget` are not settings that can be changed at run
   time; they stay in `stream.yaml`.
4. A per-run override cannot change which pipelines a pipeline reads or
   feeds. Such a run is refused with 409.
5. The editor cannot open a SQL file that uses `{{name}}` as a graph,
   because it parses the text without the values.
6. A trigger cannot be set to `once` at run time.
7. A change that waits for a busy pipeline is kept in memory. If the
   server stops before it applies, the change is lost and the saved file
   is as before.

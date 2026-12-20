# Table retention and maintenance

Wave 4, branch `feat/retention`. Peer features items 7 and 8
([2026-12-18-peer-features.md](2026-12-18-peer-features.md)), and the open
gap of ADR-0033. The decision is
[ADR-0036](../architecture/2026/2026-12.md) (Proposed).

## What was there

- `table.Optimize`, `Checkpoint`, `CleanLog` and `Vacuum`, each safe beside
  writers; `table.Policy` and `table.Maintain` decide from measured numbers.
- The engine ran `Maintain` after epochs when `ManagedTables` or
  `ManageTable` asked for it, but only in `Engine.Run`: the service runs
  updates through `RunPipeline`, which never started the maintainer.
- Tags (ADR-0033) pin a version, with a race: a clean-up already running
  could delete the files of a version tagged meanwhile.
- Maintenance windows (Phase 2 item 5) hold a pool or a pipeline on a cron.

## What this adds

1. **The race is closed** (`table/cleanup.go`). Clean-up writes a claim with
   its horizon under `_cleanup/` before it reads the tags. `CreateTag`
   writes the tag, then reads the claims, and undoes the tag with
   `ErrCleanUpRunning` when a live claim may delete the version; then it
   checks the version again. Claims hold a lease of ten minutes. The API
   answers 409. `table/cleanup_race_test.go` fails on the old code.
2. **Retention by count or time.** `table.KeepVersions(n)` beside
   `table.Retention`; a version is kept when either keeps it. With a count
   alone, log entries go at once and data files after `MinRetention`.
   Table properties `pipelines.retention.versions` and
   `pipelines.retention.duration`; when set, the engine drops older history
   after the table's writes (`engine.HistoryInterval`, a minute by default).
3. **Maintenance tiers** (`table.RunTier`): `compact_light`,
   `compact_full`, `expire_snapshots`, `remove_orphans`, each recorded in
   `_maintenance/<tier>.json`. Table properties
   `pipelines.maintenance.<tier>` = `off` | `window` | an interval. The
   service (`schedule/tablemaint.go`) runs a due tier when the pipeline is
   idle: an interval tier once that long has passed, a `window` tier once
   per open maintenance window that holds the pipeline.
4. **Visible:** `maintenance` in `GET /api/tables/{p}/{t}`, the table
   page's Maintenance tab, and `table_maintenance` events.
5. **Fix:** each update the service runs now starts the engine's table
   maintainer, so `ManagedTables` works in the service too.

## Tests

- Unit: `table/retention_internal_test.go` (the retention rule, option
  defaults), `table/cleanup_internal_test.go` (claims, lease, renewal),
  `plan/maintenance_test.go` (properties).
- Race: `table/cleanup_race_test.go` (one forced interleaving for each of
  `Vacuum` and `CleanLog`, and a concurrent run).
- Table: `table/tiers_test.go`. Engine: `engine/retention_test.go`.
- Scheduler: `schedule/tablemaint_test.go` (runs only in its window).
- End to end: `server/retention_test.go` (SQL project, real server).
- Dashboard: `server/internal/ui/tests/maintenance.html`.

## Open

- A cron schedule per tier; editing the settings from the dashboard;
  properties for typed (Go) tables; a `stream maintain` command; an expiry
  time per tag.
- The settings are read-only in the dashboard: they change with the SQL.

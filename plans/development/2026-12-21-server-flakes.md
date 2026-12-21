# Table history during clean-up and editor deployment, 2026-12-21

## The empty version list

Four concurrent runs of `TestRetentionAndMaintenanceEndToEnd` with
`go test -race -count=60` caught 32 missing
log entries, 20 in the final wait. The client decoded a complete HTTP 200.
`observe.TableSize` got an error from `table.Log`, so the handler returned
the error in the table and left the version list empty.

`CleanLog` deletes oldest first. A reader could list a version just before
it disappeared, or see the remaining log between two deletes. In
`table/log.go`, `Log` now finds the start before reading the latest version.
If a file disappears, it restarts only when a fresh listing puts the start
past that version. A hole still fails. After version 1 goes, the first
usable commit is a checkpoint with the full live file set.

`server/retention_test.go` checks the response error and reports an empty
history after the writes. Six other runs timed out waiting for rows. The
test now moves complete files into the watched folder so the reader cannot
pick up a newly opened, empty file.

## The editor workflow

The first 240 parallel runs passed. The recorder can show a completed
update while the scheduler is still refreshing the source backlog. A
deployment in that interval gets HTTP 409 with `schedule: pipeline busy`.
That can also obscure the different 409 the test expects for a duplicate
table name.

To force the interval, a temporary Go build overlay changed only the
context passed to `s.svc.Run` in `server/server.go`. A `storage.WithOpener`
wrapper slept 150 ms when `debug.Stack()` contained `.refreshSources(`,
then called `storage.OpenDefault`. Passing the overlay through `GOFLAGS`
also applied it to the stream binary built by the test. All five runs
failed, four at the valid deployment and one at the duplicate name.
The original failure message was lost, so its exact cause is unconfirmed.

`e2e/editor_test.go` now waits up to 15 seconds on that exact busy
rejection for deploy only. The timeout includes the last status and body.
Every other response is checked immediately. The overlay is only for
reproduction. The scheduler and deployment API are unchanged.

## Checks

`TestLogDuringCleanUp` in `table/cleanup_race_test.go` runs clean-up
between listing and opening the oldest commit. It failed on local and
in-memory storage before the fix. `TestLogBetweenDeletes` checks both a
hole and a partially deleted prefix.

With the race detector, both log tests passed 210 runs each on both
backends. The retention test passed all 240 runs under the same parallel
load. The editor workflow passed 220 runs with the 150 ms delay (four
processes, 55 runs each). A 20 second delay produced the expected failure
after 15 seconds with the last response, HTTP 409 and
`{"error":"schedule: pipeline busy"}`. The repeated runs used
`GORACE=atexit_sleep_ms=0` to skip the race detector's exit pause.

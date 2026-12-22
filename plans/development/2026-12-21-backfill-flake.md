# Waiting to resume a failed backfill, 2026-12-21

## What failed

The scheduler sends the final report, records the end event and then
removes the backfill from its list of running backfills. A test could
see the report and try to resume while the first run still held its
place. The original failure message was lost, so we cannot confirm
which assertion failed that time.

## Reproduction

A temporary Go test overlay added `if backfill.State.Done() { defer
time.Sleep(40 * time.Millisecond) }` at the start of `reports.add` in
`schedule/backfill_test.go`. The deferred unlock runs first, so the test
sees the final report while the callback is still running. Build with
`go test -race -c -overlay=overlay.json ./schedule` and run four copies
at once with `-test.run='^TestBackfillStopsAtAFailedValue$' -test.count=55`.

Before the change, 219 of 220 runs failed at resume with
`schedule: the pipeline runs a backfill already (backfill 1)`. The test
had already checked that the second value failed with “no such day”
and the third stayed pending. All 220 runs passed with the same delay
after the change.

## Change and limits

The tests now wait until `RunningBackfill` reports no active backfill
before reading the final result. This also covers completion and service
shutdown. Resume still has to succeed on the first attempt and preserve
the first value's update ID. The delay is only in the reproduction.
Scheduler ordering and persistence are unchanged. A final report alone
does not guarantee that a new backfill can start.

# Scheduler reliability, 2026-12-17

Local checks on `ec9d2c0`, based on `42a81c2`. A separate integration
build of `ec9d2c0` with retention through `5c8ad22` passed focused race
tests for lease refusal, canceled startup, takeover, late events, active
and newest update retention, reconstructed totals and lease loss.
The combined build with the numbered event index, memory target and
quarantine fixes through `1161123` also passed focused race tests for
scheduler startup, competing engines, lease loss and delayed writes.

## Service startup (C5)

Before the fix, a second manual service became ready on the same checkpoint
folder. Starting it during an open update persisted the owner's update as
canceled. The second service mistook the open run for a crash.

`Engine.Start` now takes the lease without running a pipeline. The service
calls it before loading persisted history, reading the log or becoming
ready. A busy folder returns a wrapped `engine.ErrCheckpointsInUse`.
Direct callers of `RunPipeline` can still start on demand. Call `Stop`
after a successful `Start` even if the engine runs no updates.

The tests cover an idle owner, a commit in progress, unchanged history,
takeover after shutdown, cancellation while loading history and a corrupt
refresh marker. A one-shot service also stops reading the log when it
returns, even if its caller keeps the context alive.

## Steady arrivals (C8) and timing regressions (C11)

The arrival test changes input twice per settle window for ten windows,
then adds a file at each of three commit boundaries. One update writes all
24 distinct rows exactly once. Pause leaves that update running until it
drains. With no gap in arrivals, pause can therefore wait indefinitely.
Whether to bound an update remains an owner decision. Defaults are unchanged.

The canceled-refresh test holds the upstream until both downstream requests
queue and checks the last pipeline's own full refresh. The idle test advances
a simulated clock through 300 check intervals and verifies continued polling
and retention of a pause event in a 200-entry ring.

## Platform evidence (K1)

Go 1.27.4 on macOS 26.7.3, darwin/arm64. The runs used `GOMAXPROCS=2` and
`GOMEMLIMIT=768MiB`. The memory setting is a soft target.

| Target | Evidence |
| --- | --- |
| macOS arm64 | Full scheduler race suite and selected engine race tests passed. Six scheduler regressions passed five consecutive runs. Package vet and short-name checks passed. |
| Linux amd64 | Cross-build only. No native tests ran. |
| Windows amd64 | Cross-build only. No native tests ran. |

Commands for the local runs and cross-builds

```sh
export GOMAXPROCS=2 GOMEMLIMIT=768MiB
go test -race -p 1 ./schedule -count=1 -timeout=120s
go test -race -p 1 ./schedule -count=5 -timeout=90s \
  -run 'Test(OnceStopsFollowingHistoryAtTakeover|LeaseRefusalBeforeServiceReady|CancelWhileLoadingHistoryReleasesLease|OnArrivalRunsUnderASteadyStream|ReviewCanceledRefreshStrandsDownstream|ReviewIdleSnapshotsEvictEventLog)$'
go test -race -p 1 ./engine -count=1 -timeout=90s -skip '/s3$' \
  -run '^Test(StartHoldsLeaseWithoutAnUpdate|StartReleasesLeaseOnPlanningFailure|FailedStartLetsGo|RunPipeline.*|SecondEngineIsRefused|ServiceWarnsOfItsDrivesOnce|ARefusedEngineWarnsOfItsCheckpoints|ALeaseThatCannotBeWrittenWarns|ALookAtADriveHoldsNothingUp)$'
go vet -p 1 ./schedule ./engine
go run ./internal/tools/shortnames -gate ./engine ./schedule
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -p 1 ./engine ./schedule
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -p 1 ./engine ./schedule
```

K1 remains open. The [M1 criteria](2026-12-14-roadmap.md) still require
automated native runs of the full suite on Linux and Windows. Cross-builds
cannot exercise filesystem semantics, timers or races on those hosts.
No workflow or scheduled job was added.

# Platform tests and a clean stop, 2026-12-19

A follow-up to the [direction review](2026-12-17-direction-review.md),
blockers 3 (no test run on Linux or Windows) and 5 (no test against a real
S3, ADLS or Kafka service), and to [peer feature](2026-12-18-peer-features.md)
22 (checkpoint on SIGTERM). Branch `feat/platform-tests`, PR #29.

## Linux (blocker 3)

`scripts/test-linux.sh` runs, in a `golang:1.27-bookworm` container through
podman or docker: gofmt, `go vet`, the short-name gate, the colour-contrast
gate, a build with no C code, the module check, and `go test -race ./...`.
The repository is mounted read-only, so a test that writes into the source
tree fails. The tests run as user 1000, not as root, because root ignores
file permissions. The Go caches stay in two named volumes.

Result on Linux arm64 (the podman machine on the owner's Mac, 5 CPUs,
6 GiB, `go test -p 2`):

| Commit | Result | Time |
| --- | --- | --- |
| `518f497` (main) with the scripts | Every package passed but `storage/s3`, which failed to build because the file changed on the host during the run; it passed in the next run. The engine package took 519 s | 13 min 54 s |
| `30e23aa` (this branch) | 92 packages passed. `server` failed once in `TestSettingsFaultInjection` ("timed out waiting for the run to open"): the test polls for an open update that a fast run can open and close between two polls. It passed 10 times of 10 alone on Linux. The engine package took 989 s while six other work streams loaded the Mac | 21 min 44 s |

No test failed only on Linux, and no test wrote into the source tree.

## Windows

`check.sh` now runs `GOOS=windows go build ./...`, `GOOS=windows go vet
./...` and `GOOS=linux go vet ./...`. Vet type-checks the test files too,
so code behind a `_windows.go` or `_linux.go` build tag cannot break
unseen. Nothing runs the tests on Windows. A real run needs:

- a Windows 11 machine or virtual machine (arm64 or amd64) with Go 1.27;
- Git for Windows, for `bash` and the Unix tools that `make` and the scripts use;
- a C compiler for `-race` (`scoop install mingw`), or a run without `-race`;
- Chromium only for the browser tests (`STREAM_CHROMIUM`, which
  `check.sh` sets when it finds a Playwright headless shell).

The stop tests use a Ctrl-Break event on Windows
(`e2e/stop_windows_test.go`), because Windows has no SIGTERM.

## Real services (blocker 5)

`scripts/test-services.sh` starts MinIO, Azurite and Redpanda on
`127.0.0.1` (ports 19000, 19010 and 19092), runs the `TestService*` tests
with the `integration` build tag, and removes the containers. Without the
services the tests are skipped.

| Service | What runs | Result |
| --- | --- | --- |
| MinIO (S3) | The whole `storagetest` contract (conditional writes, concurrent writers, ranges, listings, odd keys); an `s3://` URL with credentials from the environment; a lost answer to a conditional write, which must still win by its token; 8 writers racing for one key, 20 times; a missing bucket is an error | Passed after one fix (below) |
| Azurite (Blob) | Stat, Open and OpenRange (also at and past the end), a missing file, a missing container, a wrong key, all signed with an account key | Passed. List is not tested: Azurite answers List Paths with `400` |
| Redpanda (Kafka API) | Epochs with a crash after each read: the restarted source reads the same range and gets the same records; every record once over all epochs; a backlog of three epochs read within the epoch limit; a deleted and re-made topic refused; preview limits | Passed |
| MinIO and Redpanda, through the engine | `TestCrashRecovery`'s cases with tables and checkpoints in MinIO (a crash after offsets, exec, tables, nodes, state and commit); a lost answer to the commit record's write; a Kafka topic read into a streaming table in MinIO with a crash at each step of the second epoch while producers write | Passed |

### Bug found and fixed

- **A listing prefix that no key can have was an error on MinIO.** MinIO
  answers a `ListObjectsV2` prefix with a `..` segment with
  `400 XMinioInvalidResourceName`. The contract says such a listing is
  empty. The S3 bucket now answers it with nothing and sends no request
  (`keysCanStartWith` in `storage/s3/bucket.go`).

### What the services cannot show

- Azurite has no hierarchical namespace and no DFS endpoint, so the ADLS
  listing needs a real Data Lake account. The ADLS client reads only, so
  conditional writes do not apply to it.
- MinIO is not AWS S3. Real S3 has strong consistency and conditional
  writes too, but its errors, throttling and regions differ. An object is
  still limited to one PUT of 5 GiB.
- Redpanda is not Apache Kafka. The source also needs Fetch v13 and topic
  IDs from Kafka itself.

## Checkpoint on SIGTERM (peer item 22)

`Engine.Drain` stops an engine at the next safe point: each pipeline
finishes and commits the epoch it is in, plans no other, and stops. A
pipeline that only waits (for its poll, an upstream, a slot, memory or a
retry) stops at once. `Run` returns nil. `Engine.Stop`, which the service
uses, drains first and cuts the updates only when its context ends.

- `stream run`, with or without `--once`: the first SIGINT or SIGTERM
  drains, with no time limit. The process exits 0, and the next run has
  nothing to replay.
- `stream serve`: the first signal drains within the scheduler's shutdown
  grace (10 s). An epoch that is not done by then is cut, and the next
  start replays it.
- A second signal ends either process at once, as before. That is safe:
  the next start replays the cut epoch.

Tests: `engine/drain_test.go` (a drain at each step of an epoch, a
continuous run, a drain before Run, Stop of a running update), and
`e2e/stop_test.go`, which runs the real binary and sends the signals while
the first epoch of 200,000 rows runs: `stream run` and `stream serve` exit
0, commit the epoch and do not replay it; after a second signal the next
run replays it and every row is in bronze once.

## Left open

- Nothing runs `test-linux.sh` or `test-services.sh` on a timer. A spare
  Linux machine with a cron job would satisfy K1 without CI. **Done** on
  `feat/nightly-evidence` ([nightly evidence](2026-12-20-nightly-evidence.md)):
  `scripts/nightly.sh` runs both on the latest `origin/main` and keeps a
  dated log of each run; `deploy/launchd` and `deploy/systemd` run it at
  03:00. The owner still chooses the machine and installs a unit.
- No Windows run.
- After a process is killed, its hold on the checkpoints lasts 35 seconds,
  even when the next run is on the same machine and the old process is
  gone. **Done** on `feat/hardening` (ADR-0040): the lease record names
  the holder's machine and process, and a start on the same machine takes
  the hold at once when that process is gone. The stop test no longer
  waits. A start on another machine, and any start on Windows, still waits
  for the expiry.
- `stream serve` cuts an epoch after 10 s. A longer epoch is replayed after
  a normal stop. **Done** on `feat/hardening` (ADR-0040):
  `server.shutdown_grace` in `stream.yaml` and `stream serve
  --shutdown-grace` set the grace.

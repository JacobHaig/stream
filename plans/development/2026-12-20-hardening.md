# Hardening: close the known gaps (2026-12-20)

Branch `feat/hardening`. ADR-0040 (Proposed). Five small items that earlier
plans left open. Each has its own commit.

## 1. Tests of one-off runs

Source: section 5 of
[the settings roadmap](2026-12-18-pipeline-settings-roadmap.md).

The section said that three tests were missing: a one-off run that fails,
a one-off run that is paused while queued, and a server test that refuses
a breaking way back with 409. All three were already on `main`
(`TestFailedRunWithPutsTheOwnDefinitionBack`,
`TestPauseWhileRunWithIsQueued`, `TestRunWithBreakingWayBackIsRefused`).
The paragraph was not updated when they landed.

One gap was real. The pause test did not make sure that the run was still
queued when the pause came: with a 20 ms trigger, the run could already
run. The test now holds the run queued behind an upstream that is paused
and has not run, checks that nothing is installed while the run waits,
then lets the run go. The tests found no bug. Section 5 now names the
tests.

## 2. Idempotent commit replay for the Delta copy

Source: item 5 of [the peer features](2026-12-18-peer-features.md).

The Delta copy (`internal/proto/deltamirror`) named each data file with a
random text. A second run of the same table version wrote another file,
so a run that found its Delta version taken could not know whether the
commit there was its own, and failed. A crash between the data file and
the commit also left a file that no commit named.

Now the data file's name comes from the table version and a hash of the
file's bytes. A second run of the same table version writes the same file
and the same commit. When a run finds its Delta version taken by a commit
with the same table version and the same one file, it reports success. A
commit with other contents at that version is still a conflict.

Tests:

- `TestAReplayOfAnAcceptedCommitSucceeds`: a run whose listing does not
  show the commit yet (as for a run that started before the first one
  committed) replays it and succeeds, with one log entry.
- `TestAnotherCommitAtTheSameVersionStillFails` and
  `TestAnotherFileAtTheSameVersionStillFails`: a real conflict still
  fails.
- `TestRunsAtOnceWriteOneCommit`: eight runs at once all succeed, and the
  log holds one commit.
- `TestTheDeltaCopySurvivesACrashAtEveryWrite` (in `source/delta`, which
  reads the copy back): `crashfs` stops a copy run after each write, under
  a kill and a power loss, torn or not. This includes a crash after the
  Delta commit is written and before the caller has the result. After the
  restart the copy reads back as the table, holds each table version
  once, and has no data file that no commit added.

## 3. Restart after a kill on the same machine

Source: "left open" in [the platform tests](2026-12-19-platform-tests.md).

A killed process cannot let go of its hold on the checkpoints, so the next
start waited 35 seconds. A lease record now names the holder's machine
(host name, boot, and on Linux the PID namespace) and its process id. A
start on the same machine takes the hold at once when signal 0 finds no
process with that id. A reused process id makes the start wait, which is
safe. A record of another machine, or with no machine (an older engine),
waits for the expiry as before. Windows keeps the old rule. ADR-0040 has
the reasons.

Tests: `TestHoldOfAKilledProcessIsFreeAtOnce` starts a child process that
takes the lease, kills it, and starts an engine at once. It also checks
that the same record with another machine, or with no machine, still
holds. `TestHolderGoneNeedsAStoppedProcess` checks the cases where the
hold stays. The e2e stop test no longer waits after a kill.

## 4. Shutdown grace setting

Source: "left open" in [the platform tests](2026-12-19-platform-tests.md).

`server.shutdown_grace` in `stream.yaml` (a duration, `0` or more, default
`10s`) and `stream serve --shutdown-grace` (which wins over the file) set
how long running updates may take to finish their epoch on a stop. The
README, the config schema and `stream config show` have it.

Tests: config tests for the key, a CLI test for bad flag values, and
`TestServeShutdownGrace` (e2e): a grace of 0, from the key or from the
flag over a key of 1h, cuts the first epoch on SIGTERM, and the next start
replays it.

## 5. TestSettingsFaultInjection under load

The test's helper `runAndWait` waited for an open update after a plain
run. A fast run could open and end between two looks. The helper now takes
the first update newer than the newest one before the request, from the
update history. 204 runs (`-race -cpu 1,2,4 -count 17`, four processes at
once, with the schedule tests running beside them) all passed. The old
helper did not fail under that load on this machine, so the fix rests on
the reasoning, not on a reproduction.

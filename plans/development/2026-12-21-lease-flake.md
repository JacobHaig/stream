# The lease of a killed process on macOS (2026-12-21)

Branch `codex/lease-flake`. ADR-0049 (Proposed).

## What failed

The parent caches its machine identity on first use. The child reads it
when it starts. On macOS the identity included the host name and the
boot time down to the microsecond. Both changed on this Mac during one
boot. A mismatch makes the parent treat the child as a holder on another
machine, even after it has killed and reaped the child.

Load alone gave 1,200 passes on the old code (12 copies of the race
binary, 100 runs each). Two earlier load logs from December 20 showed
the killed child's record check failing in 0.06 and 0.07 seconds. The
record had a different host name from today's and the same boot second
with 49,736 microseconds instead of 72,931. The December 21 failure
message was lost, so we cannot tell which input changed in that run.

## Reproduction

On macOS arm64, build with `go test -race -c -overlay=inputs.json ./engine`.
The temporary Go overlay substituted one earlier value at a time in
the parent only (when `STREAM_LEASE_HOLDER_CHECKPOINTS` was absent).
For the first case return the earlier boot time from `syscall.Sysctl`
for `kern.boottime`. For the second return the earlier name from
`os.Hostname`. Leave the child, the boot UUID, process checks, clock
and storage alone. Run four copies of the binary at once per case, each
with `-test.run='^TestHoldOfAKilledProcessIsFreeAtOnce$' -test.count=25`.

| Input changed | Before | After |
| --- | --- | --- |
| Boot time | 100 failures at the record check | 100 passes |
| Host name | 100 failures at the record check | 100 passes |

## Change and limits

The macOS lease now names the boot session by UUID alone. A mismatch
in the test prints both identities. `TestLeaseMachineUsesOnlyTheDarwinBootSession`
failed on the old code and passes now. The child test still refuses a
live holder and a record with another or missing machine, then runs and
checks both output tables. A missing UUID, an old machine identity or a
reused PID still makes a restart wait for expiry. Other systems keep
their previous checks.

Without the overlay, 12 copies of the fixed race binary passed 20 runs
each (240 total). The live-process, second-engine and concurrent-claim
tests also passed under the race detector.

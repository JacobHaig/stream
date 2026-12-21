# Experiment 01: many pipelines watch one folder

December 18, 2026. First run. The results are exploratory. They are not a
benchmark result, because each size ran once and the machine was loaded.

Against AGENTS.md rule 12 (five or more alternating runs per side,
medians with ranges, the limiting cost named), only candidate 1 is a
measured claim: its A/B ran five alternating rounds per side. Candidates
2, 3 and 4 ran once per size, and their before and after numbers come
from runs made at different times under different load. Read them as
leads to confirm with an A/B, not as speedups.

## Setup

- Harness: `go run ./bench/cmd/watchers -layout shared` (see its package
  comment). Each size runs in its own child process.
- Each pipeline has its own name, output table and checkpoint. All
  pipelines read the same folder, which holds one seed file with id 1.
  Trigger: every 10s. Idle window: 30 intervals. No dashboard client.
- Host: Apple silicon, 10 cores, darwin/arm64, Go 1.27.4, GOMAXPROCS 10,
  default GOGC. Scratch on the system disk (255 GiB free).
- Revision: `62856c8`, which is the first harness commit on this branch.
  `meta.json` says `modified: true` because the results folder was
  untracked when the binary was built. No Go file was changed.
- Load: other work ran on the machine. The 1-minute load average was
  between 7 and 124 during the runs. Do not compare the timings of the
  1,000 size with a later run.

## Results

Raw data: `results.jsonl` (the ramp), `diag-*.jsonl` and
`diag-10000-default-console.txt` (the diagnostic runs).

| Pipelines | Idle CPU (cores) | Checks done / asked | CPU per check | p50 / p99 arrival | Restart to ready | Peak RSS | Result |
|---:|---:|---:|---:|---:|---:|---:|---|
| 10 | 0.007 | 300 / 300 | 7.2 ms | 5.1 s / 5.1 s | 21 ms | 30 MiB | pass |
| 100 | 0.053 | 3,000 / 3,000 | 5.3 ms | 6.1 s / 6.2 s | 75 ms | 71 MiB | pass |
| 1,000 | 0.87 | 29,620 / 30,000 | 8.8 ms | 17.0 s / 18.0 s | 4.6 s | 482 MiB | pass, falls behind |
| 10,000 | — | — | — | — | — | 2.4 GiB | fail at first commits |

At each size that passed, every destination held ids 1 and 2 exactly
once. No update ran and no version moved in the idle window. After the
restart every output was the same at the same version.

Largest size that passed: **1,000**. First size that failed: **10,000**.
After candidates 1 to 4 below: largest size that passed **3,000**, with
the limits set. 10,000 is still the first size that fails.

## What limits it

1. **The event log is read for every pipeline every second.** The
   service follows each pipeline's event log to update the run model.
   It reads every log once per second, and again each time any engine
   flushes. The idle calls show this. Checkpoint listings run at about
   11 per pipeline per second at 10 and 100 pipelines, and at about 23
   per pipeline per second at 1,000. The rate does not depend on the
   trigger interval. At 1,000 pipelines that is about 23,000 listings a
   second while nothing happens. The watched folder costs only 2
   revision checks per check. At startup each commit wakes a read of
   every log, so the startup work grows with the square of the number of
   pipelines: first commits took 0.8s at 100 and 15s at 1,000.

2. **There is no default limit on how many updates run at once.** At
   startup all first updates start together. Each update that waits on
   a file call holds an OS thread. At 1,000 pipelines the runtime made
   1,012 threads. macOS allows 6,144 threads in one process
   (`kern.num_taskthreads`). At 10,000 pipelines one run crashed with
   `runtime: failed to create new OS thread`. In another run, 9,996 of
   10,000 first updates failed. That run did not record why.

3. **When the checkpoints are overloaded, the service loses its lease.**
   With `-max-updates 64` the thread count stayed at 1,317. But the run
   did not finish its first commits in 30 minutes. 640 updates failed
   with `the checkpoint location is in use by another engine: lost the
   hold ... it was not renewed for 30s`. The lease is renewed by a write
   to the same checkpoint storage that the log reads load. All
   pipelines in the service share one lease, so losing it stops all of
   them. This is the likely cause, not a proven one.

Shared folder listing did not limit this run. The step-4 change (one
listing for each compatible source in each cycle) is not the next thing
to test.

## Candidate 1: read only the event logs that changed

Commit `7ff1161`. The engine's flush hook names the pipeline that wrote,
and every write to a log is followed by it. The service now reads only
the woken logs. After an update it reads only that pipeline's log.

Five alternating runs of each build at 1,000 pipelines, shared folder,
10s trigger, 6 idle intervals, no restart. Baseline `6f2b3ad`. Raw data in
`ab-event-log/`. The load average was between 3 and 12.

| Measure | Baseline, median [range] | Candidate, median [range] | Verdict |
|---|---|---|---|
| Idle CPU, cores | 0.87 [0.82–0.89] | 0.20 [0.13–0.29] | 4.4x less |
| CPU per check | 9.7 ms [8.2–10.5] | 2.0 ms [1.3–2.9] | 4.9x less |
| Checkpoint listings per second | 11,400 [1,100–16,900] | 100 [100–100] | 114x fewer |
| Checks done / asked | 90% [84–100] | 100% [100–100] | all checks run |
| Oldest check at end of window | 9.9 s [9.7–10.0] | 6.5 s [5.1–8.8] | better |
| First commits | 15.0 s [14.9–24.5] | 15.7 s [15.0–18.0] | no difference |
| Arrival p50 | 8.4 s [7.4–16.1] | 13.4 s [11.3–15.0] | inconclusive (ranges overlap) |
| Arrival p99 | 11.9 s [9.8–16.7] | 15.1 s [13.1–16.7] | inconclusive (ranges overlap) |
| Peak RSS | 301 MiB [263–304] | 319 MiB [268–396] | no difference |

The idle cost no longer grows with the event logs. The first commits and
the arrival latency did not improve. 1,000 updates still take about 15s
to finish, about 15 ms each, so something serializes the updates. That is
the next limiter to find.

## Candidate 2: one lock for each event log

Commit `694bfbf`. A profile of the first commits of 1,000 pipelines with
candidate 1 showed half the blocked time on the one lock that covered
every event log, and about one core busy. Each log now has its own lock.
A regression test checks that a slow read of one log does not delay
another. The lock no longer shows in the profile, but one run of the
first commits still took 16 to 18 s, so another limit remains (one run,
not an A/B).

## What limits the first commits now

The profile of 1,000 first commits with both candidates (one run with
`-profile`) shows about 1.1 cores busy, 85% of it in system calls: file
writes, renames, directory listings and syncs. `first_syncs` in the
results counts the sync calls. Each update made about 11 writes, 27
plain fsyncs, 2 barriers and 1 full flush:

| Pipelines | First commits | Writes | Plain fsyncs | Barriers | Full flushes |
|---:|---:|---:|---:|---:|---:|
| 100 | 0.74 s | 1,094 | 2,664 | 262 | 128 |
| 1,000 | 16.2 s | 11,001 | 27,000 | 2,187 | 1,140 |

A separate probe on the same disk made 4,000 small writes, each followed
by a sync. With plain fsync it ran 11,000 to 33,000 a second. With a full
flush (F_FULLFSYNC) it ran 210 a second from one goroutine and 324 a
second from 64. So full flushes barely run in parallel on this disk.

The storage layer already lets concurrent callers share one barrier or
full flush. But there were about as many flushes as updates, so few
were shared. The likely limiter is the file system work of each update
on one APFS volume, which runs at about one core. That is about 15 ms
for each update. This is a hypothesis: the profile does not show where
in the kernel the calls wait.

## Candidate 3: limits on concurrent checks and updates

Commit `2a8f7a7` adds `MaxConcurrentChecks` to the scheduler. The default
is no limit, as for `MaxConcurrentUpdates`. Raw data in `lease/` and
`check-limit/`.

At 3,000 pipelines with 64 updates at most and no check limit, the
service lost its lease. Its lease writes took at most 3.1 s, but the
listing of its lease folder took up to 20.5 s. A renewal must finish in
10 s. The listing reads one small folder; it waited behind the file calls
of thousands of concurrent checks, which also held 2,542 OS threads.

With 64 checks and 64 updates at most, 3,000 pipelines pass every check,
including the restart, with 143 threads and a slowest lease listing of
363 ms. 10,000 pipelines no longer crash or lose the lease, but each idle
check cost 38 ms of CPU and only 14% of the checks ran.

## Candidate 4: keep the entries of large directories

Commit `c41af8a`. An idle profile at 3,000 pipelines showed 81% of the
CPU in the listing that reads each pipeline's latest commit. It walked
the checkpoints from the top, a directory with one folder per pipeline,
on every check. A local directory of 1,024 entries or more now keeps its
sorted entries until its modification time moves. Raw data in
`dir-cache/`. One run per size, 64 checks and 64 updates at most:

| Pipelines | Idle CPU, cores | CPU per check | Checks done / asked | First commits | Arrival p99 | Result |
|---:|---:|---:|---:|---:|---:|---|
| 3,000 | 1.81 before, 0.29 after | 6.0 ms before, 0.96 ms after | 17,989 / 18,000 | 32 s | 37 s | pass, with restart |
| 10,000 | 5.46 before, 0.53 after | 38 ms before, 0.53 ms after | 60,000 / 60,000 | 480 s | — | fail: 5,884 did not commit the new file in 100 s |

The idle cost of 10,000 pipelines is now 0.53 cores. They fail on
throughput: about 48 ms of file system work per update, done about one
at a time, as measured at 1,000 pipelines above. 10,000 new files need
far more than ten intervals.

## Next steps

- Find why concurrent updates share so few flushes, and count the file
  operations of one update. Fewer operations per update is the lever.
  Any change must keep exactly-once output and durability (ADR-0011).
- Choose defaults for `MaxConcurrentChecks` and `MaxConcurrentUpdates`.
  Without them a service of 10,000 pipelines passes the macOS thread
  limit.
- Make the lease renewal independent of other checkpoint work, so that
  a busy disk cannot make it lapse.
- Then run the separate-folder control and experiment 02
  (`-layout separate -changed 100`).

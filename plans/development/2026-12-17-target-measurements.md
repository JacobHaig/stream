# The four speed and memory targets, measured

The [follow-up measurements](2026-12-17-recompute-cost.md) cover the
recompute fix and the release of generated events before measuring CDC.
The figures below describe the earlier candidate.

Roadmap items: M3 (the speed targets) and M4 (bounded memory), track D. This
is a report of results. It closes no milestone, changes no target and
ratifies nothing.

## In short

- **Recompute after an edit misses its target and got slower.** It takes
  810 ms against a target of 500 ms. The baseline took 454 ms and met it.
  Commit `a1c206e`, which recomputes in rounds to bound memory, brought
  the cost.
- **Full load meets its target:** 567 ms against 600 ms. It did not change.
- **+10k rows is on the line:** 24.5 to 25 ms against 25 ms, with runs on
  both sides of it. Do not count it as safely met.
- **AUTO CDC peak heap depends on how it is measured.** In a process of its
  own it is 322 MiB and meets the 500 MiB target. In the report, which the
  target was first measured with, it is 620 MiB and misses it. The report
  holds about 163 MiB of its own test data during that step.
- **Every check passed.** All inputs and tables had the same checksums on
  both sides in all trials.

All of this is one Mac with 8 of its 10 cores in use. The owner's targets were
set without a core limit, and their last figures came from Windows with 24
cores. Windows was not measured.

## Results against the targets

Baseline `59084e3`, candidate `12754f1`. 1M page views in 100 files, updates
of 10,000 rows, 1M users for AUTO CDC. Five alternating trials a side,
`GOMAXPROCS=8`, `GOMEMLIMIT=3GiB`. Medians and [ranges].

| Step | Target | Measured by | Baseline | Candidate | Candidate and target |
| --- | ---: | --- | ---: | ---: | --- |
| Full load, medallion, ms | 600 | suite | 568 [557–581] | 553 [540–584] | met |
| | | own process | 567 [550–577] | 567 [546–580] | met |
| +10k rows, running engine, ms | 25 | suite | 24 [24–25] | 25 [25–26] | on the line |
| | | own process | 24.6 [22.6–25.3] | 24.5 [22.1–27.1] | on the line |
| Recompute by difference, ms | 500 | suite | 463 [457–466] | 815 [800–844] | **missed** |
| | | own process | 454 [449–463] | 810 [808–816] | **missed** |
| AUTO CDC alone, peak heap, MiB | 500 | suite | 655 [613–688] | 620 [585–620] | **missed** |
| | | own process | 454 [427–467] | 322 [315–322] | met |

"Suite" is `bench/ab.py` over `bench/cmd/report`, the test M3 names. It
rounds times to whole milliseconds. "Own process" is `bench/targets.py`, which
runs each step in a separate process. A +10k figure is the median of the five
updates of one trial. Of the 25 single updates on the candidate, 7 took more
than 25 ms, and the slowest 30.6 ms. On the baseline it was 11 and 29.9 ms.

By the rule of the handoff (ranges apart and medians 10% or more apart), the
changes from the baseline are:

- Recompute: 1.8 times slower.
- AUTO CDC: faster, 500 to 417 ms in its own process, with 29% less peak heap
  there. In the suite its peak heap shows no measurable difference.
- Full load and +10k rows: no measurable difference.

## Peak memory of each process

Resident set of the whole process of one step, in MiB, from the operating
system. It includes compiling the pipeline and restoring its state. The Go
limit is a soft target and caps nothing. No step came near 3 GiB, and at two
cores none passed 768 MiB.

| Step | Baseline, 8 cores | Candidate, 8 cores | Baseline, 2 cores | Candidate, 2 cores |
| --- | ---: | ---: | ---: | ---: |
| Full load | 663 [635–738] | 687 [603–705] | 681 [611–686] | 656 [618–669] |
| +10k rows | 166 [158–167] | 161 [158–165] | 139 [139–141] | 140 [140–143] |
| Recompute | 616 [608–649] | 546 [532–576] | 618 [593–642] | 455 [425–457] |
| AUTO CDC | 514 [499–518] | 384 [353–435] | 510 [446–516] | 367 [329–405] |

The suite runs every step and its checks in one process, which took 2,081
[1,849–2,247] MiB on the baseline and 1,917 [1,851–2,262] MiB on the
candidate. That says nothing about a single step.

## What limits each step

Stage times are medians of the five 8-core trials. Profiles are one run each,
so their shares are rough.

- **Recompute: the write stage, 453 ms against 20 ms before.** The new
  contents go to staged files and are then compared with the stored table,
  split by hash, instead of in memory. Reading takes 61 ms more. Compute fell
  from 366 to 231 ms, because the comparison moved out of it. The step writes
  71 objects instead of 20, uses 2.9 s of processor time instead of 2.0 s, and
  allocates 2.0 GiB instead of 1.2 GiB.
- **+10k rows: the checkpoint,** 7.5 ms, then compute (5.4 ms), table writes
  (3.2 ms), planning (1.9 ms) and the offset log (0.8 ms). Each update
  writes 17 objects and does one full flush. The
  [write-ahead prototype](2026-12-17-write-ahead-commit.md) took 27.6 ms
  where the shipping protocol took 28.9 ms, so it alone would not give much
  room.
- **Full load: processor time and memory growth.** It uses 2.7 s of processor
  time, about 4.8 cores. About 40% of the samples are in the system call that
  gives memory to or takes it from the Go heap (`madvise`).
- **AUTO CDC: compute,** 152 ms, then planning (69 ms) and the checkpoint
  (45 ms). `madvise` has about 37% of the samples. What is live at the moment
  of the peak was not profiled.

**Where recompute got slower.** 300,000 page views, 2 cores, five rounds, with
no quiet window. The medians were 230 ms at the baseline, 229 ms at
`17a8bb7`, 364 ms at its child `a1c206e`, and 346 ms at the candidate. The
ranges of the two before and the two after do not overlap, except for the
first round, in which every build was slower.

What it bought is memory: at two cores the resident set of a recompute fell by
26%, at eight cores by 11%. One thing to try is to compare in memory when the
contents fit the memory target, and in parts only when they do not. That
was not tested.

## Bounded runs at two cores

The same trials at `GOMAXPROCS=2` and `GOMEMLIMIT=768MiB`. **These do not
judge the targets.** They show how the steps behave under the limits that
workers use.

| Step | Baseline | Candidate |
| --- | ---: | ---: |
| Full load, ms | 1,075 [1,065–1,096] | 1,053 [1,038–1,077] |
| +10k rows, ms | 30.8 [27.5–31.3] | 30.8 [27.8–36.6] |
| Recompute, ms | 777 [757–784] | 1,196 [1,176–1,212] |
| AUTO CDC, ms | 754 [738–764] | 625 [601–651] |
| AUTO CDC, peak heap, MiB | 439 [416–456] | 318 [289–328] |

## One file under a memory limit

Candidate only. One JSON file of 192 MiB with 2,017,394 rows, kept in a table
and added up per user, without a join. Two cores, `GOMEMLIMIT=768MiB` on both
sides, five alternating trials with `engine.MemoryLimit` off and at 48 MiB.

| | Limit off | Limit 48 MiB |
| --- | ---: | ---: |
| Peak resident set, MiB | 670 [669–670] | 58 [58–60] |
| Peak heap, MiB | 498 [498–551] | 37 [37–38] |
| Time, s | 1.65 [1.64–1.67] | 1.62 [1.61–1.63] |

Both tables had the same rows and checksums in all ten runs. The resident set
is above the limit, because the limit is a target for the engine and not a cap
on the process.

This is not the M4 test. The file is far smaller than the 24 GiB of this
machine, and equal checksums of the rows do not show byte-identical files.
State of a join, declared keys and sinks without staging can still go over the
limit.

## How comparable this is

- **The two sides ran the same work.** The generator, the steps of the suite
  and the table protocol did not change between the commits. Only the names of
  the table readers did.
- **Cores.** 8 of 10, agreed for this window so that the machine stayed usable.
  The load and the recompute use several cores, so an unrestricted run
  may be faster. The baseline shows that 500 ms is in reach at this limit.
- **AUTO CDC peak heap.** The report keeps the events it generated until its
  last check, about 163 MiB that the pipeline never uses. The garbage
  collector also lets the heap grow with what is live, so the peak rises by
  more than that. The owner has to say which measurement the target means. The
  name "alone" fits the separate process. The history (507 MiB on the Mac,
  642 MiB on Windows) comes from the report.
- **The recompute in its own process** reads the same 1.11M page views as the
  suite, less the ten rows of its one-row updates.

## How it was run

- Apple M5 (4 fast and 6 efficient cores), 24 GiB, macOS 26.7.3, Go 1.27.4,
  on mains power, internal drive.
- 2026-12-17, 19:05 to 19:16 UTC. Builds and tests of other workers were on
  hold, and one measured process ran at a time. Desktop programs stayed open.
  Before a trial of `bench/targets.py`, other processes used 21% [11–146] of
  one core at 8 cores and 19% [9–47] at 2. The load average was 1.6 to 3.3.
- The baseline has no `bench/cmd/targets`, so the folder was copied into its
  tree. It uses nothing that differs between the commits.
- Both scripts got stricter after the runs: they now refuse to replace existing
  data, use a fresh folder for each trial, and fail on a missing step or
  checksum. What they measure did not change. The saved samples were checked
  again by the new rules: all 12 steps and 8 checks in each suite run, and all
  4 steps and 11 checksums in each trial.

```sh
git archive 59084e3 | tar -x -C /tmp/base
cp -R bench/cmd/targets /tmp/base/bench/cmd/
(cd /tmp/base && go build -o /tmp/report-base ./bench/cmd/report && go build -o /tmp/targets-base ./bench/cmd/targets)
go build -o /tmp/report-head ./bench/cmd/report
go build -o /tmp/targets-head ./bench/cmd/targets
export GOMAXPROCS=8 GOMEMLIMIT=3GiB
python3 -I bench/ab.py --keep /tmp/suite /tmp/report-base /tmp/report-head 5
python3 -I bench/targets.py /tmp/targets-base /tmp/targets-head 5 /tmp/steps --rest 2
```

The memory trials ran `bench/cmd/memorylimit` with
`-pipelines 1 -join=false -size 192` and `-limit 0` or `-limit 48` under
`/usr/bin/time -l`.

The samples are in [bench/results/2026-12-17-m3-m4](../../bench/results/2026-12-17-m3-m4).

## Still open

- The recompute regression. M3 cannot close while it stands.
- A decision on how the AUTO CDC target is measured.
- +10k rows with room to spare.
- All four targets on Windows, and without a core limit.
- The M4 test with a source file larger than memory and a byte-for-byte
  comparison of the output.

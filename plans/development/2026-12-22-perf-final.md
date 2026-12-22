# M3 after the performance pass

**2026-12-22.** On a quiet Mac in Low Power Mode, **only AUTO CDC met
its target**. The full load took 22% less time in Go and 25% less in
SQL than the [release candidate](2026-12-20-release-candidate.md#2-the-m3-speed-targets)
in the same series. Neither got below 600 ms. The update and recompute
ranges overlapped the candidate's. All benchmark checks and replay passed.

## The machine and the comparison

Apple M5, 10 cores, 24 GiB, macOS 26.7.3, Go 1.27.4 darwin/arm64.
All runs used `GOMAXPROCS=8 GOMEMLIMIT=3GiB`. The Mac was on AC power
with `lowpowermode 1` in `pmset -g`. The December 20 report did not
record that setting. The same candidate that took 575 ms to load in Go
then took 1005 ms here. Compare builds within each series. We cannot
attribute the gap between days to a code change or quantify the effect
of the power setting.

I held `bench.lock` for each series. These are the starting load averages
from `uptime` and the first three entries of `ps -Ao pcpu,comm -r`
with names shortened. One core is 100%. I sampled the one-minute load
every four seconds and at exit. It stayed below 6 throughout, so no
series needed a rerun. The longer averages still include earlier work.

| Series (EST) | Load, 1 / 5 / 15 min | Peak 1 min | Top processes (% CPU) |
| --- | --- | ---: | --- |
| Candidate suite 07:48:09 | 3.89 / 4.93 / 8.34 | 3.90 | Finder 18.9, Python 13.3, codex 4.6 |
| Isolated 07:53:51 | 2.23 / 3.17 / 6.36 | 2.77 | Orca 28.9, fseventsd 17.0, Orca Agents 11.9 |
| Pre-pass suite 07:56:52 | 2.56 / 2.82 / 5.60 | 3.11 | WindowServer 2.6, claude 2.4, fseventsd 1.6 |
| Replay 08:02:33 | 2.36 / 2.61 / 4.58 | 2.36 | fseventsd 17.2, Finder 12.2, mds_stores 4.3 |
| CDC sweep 08:03:06 | 3.01 / 2.71 / 4.53 | 3.08 | WindowServer 2.3, Caffeine 1.5, fseventsd 0.5 |
| Poll 08:05:00 | 2.15 / 2.53 / 4.24 | 4.11 | Brave Helper 27.2, loginwindow 8.0, WindowServer 5.6 |
| Poll with idle time 08:05:39 | 3.94 / 2.92 / 4.30 | 4.26 | fseventsd 45.0, Finder 18.3, mds 6.0 |
| Go profile 08:06:18 | 2.73 / 2.75 / 4.18 | 3.15 | fseventsd 28.0, Python 13.2, Finder 5.0 |
| SQL profile 08:06:51 | 2.76 / 2.77 / 4.13 | 2.76 | fseventsd 16.5, mds_stores 5.9, mds 3.9 |
| Recompute profile 08:07:25 | 2.26 / 2.65 / 4.03 | 2.80 | fseventsd 20.5, mds_stores 4.5, mds 3.9 |

Each comparison gives the median [minimum–maximum] of five alternating
runs per side. A measurable change requires disjoint ranges and a median
ratio of at least 1.10 in either direction. The [M3 targets](2026-12-14-roadmap.md#m3-the-speed-targets)
apply to the head median. Both older builds also missed every time target
and met the heap target.

## Full suite

Each process ran the full suite on 1M page views in 100 files, 100,000
users and a separate AUTO CDC load of 1M users and 1.52M events. The
warm figure for each run is the median of five 10,000-row updates from
publication to commit, including the 5 ms poll.

### Release candidate against head

| Step | Target | Candidate `0dea015` | Head `8675710c` | Head vs target | Change |
| --- | ---: | ---: | ---: | --- | --- |
| Full load, Go | 600 ms | 1005 [971–1016] | 784 [774–829] | missed | faster |
| Full load, SQL | 600 ms | 882 [850–916] | 661 [647–811] | missed | faster |
| +10k rows, running engine | 25 ms | 30 [28–31] | 27 [26–30] | missed | overlap |
| Recompute by difference | 500 ms | 740 [730–762] | 742 [717–766] | missed | overlap |
| AUTO CDC peak heap | 500 MiB | 326.5 [300.8–340.1] | 339.7 [320.8–356.3] | met | overlap |

### Before the performance pass against head

The [busy-machine baseline](2026-12-22-perf-baseline.md) measured
`b2f7c43e`. This second series starts at `6741dddc`, which recorded
that baseline. It has its own five head runs. Only the Go load clears
the comparison rule here. One SQL head run took 908 ms.

| Step | Target | Pre-pass `6741dddc` | Head `8675710c` | Head vs target | Change |
| --- | ---: | ---: | ---: | --- | --- |
| Full load, Go | 600 ms | 1000 [976–1056] | 778 [767–888] | missed | faster |
| Full load, SQL | 600 ms | 910 [873–1147] | 682 [646–908] | missed | overlap |
| +10k rows, running engine | 25 ms | 29 [29–30] | 29 [26–30] | missed | overlap |
| Recompute by difference | 500 ms | 743 [737–802] | 731 [658–751] | missed | overlap |
| AUTO CDC peak heap | 500 MiB | 336.2 [300.8–356.2] | 335.1 [321.6–356.4] | met | overlap |

## Each step in its own process

`bench/targets.py` loads via Go and omits SQL and the ten single-row
updates. The edit therefore covers 1,110,000 rows. Before each trial the
one-minute load was 2.2 [2.0–2.8] and other processes used 26% [14–92%]
of one core. All ten input checksums matched, as did every table after
the load, the edit and AUTO CDC.

| Step | Target | Candidate `0dea015` | Head `8675710c` | Head vs target | Change |
| --- | ---: | ---: | ---: | --- | --- |
| Full load, Go | 600 ms | 968.1 [948.7–1004.3] | 756.3 [733.1–784.1] | missed | faster |
| +10k rows, running engine | 25 ms | 29.5 [28.2–31.2] | 29.0 [27.2–30.9] | missed | overlap |
| Recompute by difference | 500 ms | 737.7 [649.9–762.5] | 694.3 [635.7–746.3] | missed | overlap |
| AUTO CDC peak heap | 500 MiB | 329.9 [300.6–333.6] | 321.0 [313.6–328.7] | met | overlap |

## Where the time went

I profiled the head separately once per step with `-profile load`, `sql`
and `recompute`, each with `-cpuprofile`, then used `go tool pprof -top -cum`.
These shares describe CPU samples, including the forced collection before
the timer starts. Stage times below describe the last epoch of each
isolated trial. Their medians need not add up to the median wall time.

- **Full load.** In the candidate comparison, process CPU fell from
  4758 [4605–4880] to 3448 [3214–3623] ms in Go and from 4268
  [4062–4319] to 2948 [2858–3514] ms in SQL. Bringing heap pages into
  use (`runtime.sysUsed`) still took 28% of Go samples and 22% of SQL
  samples. File decoding took 18% and 14%, and encoding table rows took
  15% and 12%.
- **Warm update.** Process CPU in the same suite fell from 47 [47–48]
  to 38 [37–40] ms. The head epoch took 23.3 [22.4–26.2] ms before
  accounting for the poll. It wrote 15 objects, down from 17, with
  one full sync, five or six barriers and 22 plain fsyncs. In isolation
  compute took 8.65 [8.57–9.02] ms, writing 3.92 [3.82–4.03] ms and
  checkpointing 7.54 [6.43–9.91] ms. Compute and durable writes leave
  little of the 25 ms for polling and planning.
- **Recompute.** Compute was the largest stage at 353 [327–402] ms,
  followed by writes at 148 [115–187] ms and reads at 94 [86–100] ms.
  The profile showed scheduling and thread wake-ups alongside GC marking
  (11%), decoding row blocks (8%) and probing the join (4%). No single
  operator explains the miss.
- **AUTO CDC.** The state for 1M keys was 51 MiB. The heap also includes
  the batch being merged. Every trial stayed under 500 MiB.

## CDC sweep

I repeated the [watermark comparison](2026-12-21-cdc-watermarks.md#the-sweep-measured)
at its original commits. After loading 1M keys, the driver times 20 epochs
of 10,000 events each, with lag zero. The queue was faster for every
table with a watermark. All controls without a watermark overlapped.
The driver checked that both modes produced the same changes.

| Table | Scan `6a9991b`, ms | Queue `18be277`, ms | Scan without watermark, ms | Queue without watermark, ms |
| --- | ---: | ---: | ---: | ---: |
| SCD1, merge | 387 [375–391] | 342 [321–350] | 215 [194–225] | 216 [213–231] |
| SCD1 | 90 [79–91] | 58 [56–58] | 54 [46–56] | 55 [52–56] |
| SCD2 | 570 [559–579] | 435 [424–445] | 369 [364–372] | 367 [363–369] |
| SCD2, merge | 660 [626–673] | 462 [439–495] | 383 [373–391] | 380 [372–405] |

## File polling and warm updates

I used the [poll driver](2026-12-21-perf-file-source-poll.md#evidence)
on its original base and the final head. Other changes landed between
these builds, so the comparison includes more than polling. Times are
ms per operation, using the mean of 60 idle polls, 25 updates with 100
files or 12 updates with 1,000 files per run. The extra 100 ms of idle
polling makes the CPU saving clear. Wall times to commit overlap.

| Work | CPU `8691b7b0` | CPU `8675710c` | Wall `8691b7b0` | Wall `8675710c` |
| --- | ---: | ---: | ---: | ---: |
| Idle, 100 files | 0.433 [0.423–0.445] | 0.0062 [0.0050–0.0066] | 0.406 [0.405–0.419] | 0.0164 [0.0148–0.0168] |
| Idle, 1,000 files | 4.005 [3.988–4.028] | 0.0098 [0.0091–0.0121] | 3.765 [3.744–3.831] | 0.0200 [0.0196–0.0210] |
| Warm, 100 files | 49.14 [48.69–50.07] | 41.32 [40.76–41.57] | 34.11 [31.27–39.56] | 31.71 [29.91–37.66] |
| Source including read and decode | 14.68 [14.65–15.07] | 7.01 [6.86–7.07] | 3.68 [3.63–3.90] | 1.98 [1.90–2.01] |
| Warm, 1,000 files | 52.04 [51.84–52.41] | 49.20 [48.74–50.51] | 38.23 [37.62–39.58] | 37.56 [36.29–42.56] |
| Same including 100 ms idle | 97.89 [97.51–98.62] | 54.69 [53.87–55.89] | 138.36 [137.80–139.81] | 137.72 [136.49–142.80] |

## Replay and reproduction

`make replay-medium` on `8675710c` matched [all seven tables](../../bench/replay/testdata/medium.golden.json)
across 104 batches and 567,378 input rows with seed 1.

Start in a checkout of `8675710c` and hold the benchmark lock for each
series. These commands use a fresh directory for the archived trees,
binaries and results.

```sh
work=$(mktemp -d)
for revision in 0dea015 6741dddc 6a9991b 18be277 8691b7b0; do
  mkdir "$work/$revision"
  git archive "$revision" | tar -x -C "$work/$revision"
done
for command in report targets; do
  (cd "$work/0dea015" && go build -o "$work/$command-base" "./bench/cmd/$command")
  go build -o "$work/$command-head" "./bench/cmd/$command"
done
(cd "$work/6741dddc" && go build -o "$work/report-mid" ./bench/cmd/report)
(cd "$work/6a9991b" && go build -o "$work/cdc-scan" ./bench/cmd/cdcsweep)
(cd "$work/18be277" && go build -o "$work/cdc-queue" ./bench/cmd/cdcsweep)
mkdir -p "$work/8691b7b0/source/files/testdata"
cp -R source/files/testdata/poll "$work/8691b7b0/source/files/testdata/"
(cd "$work/8691b7b0" && go build -o "$work/poll-base" ./source/files/testdata/poll)
go build -o "$work/poll-head" ./source/files/testdata/poll
export GOMAXPROCS=8 GOMEMLIMIT=3GiB
python3 -I bench/ab.py --keep "$work/suite" "$work/report-base" "$work/report-head" 5 -size full
python3 -I bench/targets.py "$work/targets-base" "$work/targets-head" 5 "$work/isolated" --size full
python3 -I bench/ab.py --keep "$work/pre-pass" "$work/report-mid" "$work/report-head" 5 -size full
make replay-medium
python3 -I bench/ab.py --keep "$work/sweep" "$work/cdc-scan" "$work/cdc-queue" 5
python3 -I bench/ab.py --keep "$work/poll" "$work/poll-base" "$work/poll-head" 5
python3 -I bench/ab.py --keep "$work/period" "$work/poll-base" "$work/poll-head" 5 -period
```

This covers one Mac with eight Go processors. Unrestricted concurrency,
Low Power Mode off, Windows and Linux remain unmeasured in this pass.

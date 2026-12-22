# M3 after the 2026-12-21 merges

**2026-12-22.** The [release candidate](2026-12-20-release-candidate.md#2-the-m3-speed-targets)
at `0dea015` against `origin/main` at `b2f7c43e`. The
[targets](2026-12-14-roadmap.md#m3-the-speed-targets) apply to 1M rows.

**No measurable regression.** Every pair of ranges overlaps. Both builds
missed every time target and met the AUTO CDC heap target. Replay and all
benchmark checks passed. External builds kept the machine busy throughout,
so the quiet-machine baseline is still open.

## The machine and the comparison

Apple M5, 10 cores, 24 GiB, macOS 26.7.3, Go 1.27.4 darwin/arm64.
Both builds used `GOMAXPROCS=8` and `GOMEMLIMIT=3GiB`. I built the base
from a Git archive and the head from a clean worktree. I held `bench.lock`
through the measurements. The lock covers this repository only.

Rust builds outside the repository were still running after a 30-minute
wait. I proceeded under load. These are the load averages from `uptime`
and the first three entries from `ps -Ao pcpu,comm -r | head` before
each series. One core is 100%. I omitted paths and abbreviated the names
of unrelated build products.

| Series (EST) | Load, 1 / 5 / 15 min | Top processes (% CPU) |
| --- | --- | --- |
| Suite 00:41 | 110.25 / 79.61 / 61.71 | rustc 173, Rust build 118, rustc 88 |
| Isolated 01:07 | 31.57 / 42.14 / 55.91 | rustc 232, clippy-driver 100, rustc 93 |
| Replay 01:16 | 47.98 / 47.48 / 51.79 | rustc 187, 93, 46 |
| Bisect 01:17 | 58.26 / 50.02 / 52.51 | rustc 161, 82, 73 |
| Go profile 01:27 | 101.07 / 100.59 / 77.61 | rustc 208, rustc 97, clippy-driver 56 |
| SQL profile 01:28 | 77.70 / 93.44 / 77.08 | rustc 210, rm 84, clippy-driver 84 |
| Update profile 01:30 | 74.87 / 87.80 / 76.67 | Rust build 230, mediaanalysisd 90, git 77 |
| Recompute profile 01:32 | 70.93 / 83.09 / 76.27 | rustc 175, rustc 78, clippy-driver 68 |

The target tables give medians [minimum–maximum] of five alternating
runs per side. Each warm run takes the median of five 10,000-row updates,
from file publication to commit, including the 5 ms poll. The two scripts
require disjoint ranges and at least a 10% difference to call a change.

## Full suite

`bench/ab.py` ran all steps in one process per run, with 1M page views in
100 files, 100,000 users, and a separate AUTO CDC load of 1M users and
1.52M events. All checks passed in all ten runs. The one-minute load
average before runs ranged from 48.4 to 125.2.

| Step | Target | Base `0dea015` | Head `b2f7c43e` | Head vs target | Ranges |
| --- | ---: | ---: | ---: | --- | --- |
| Full load, Go | 600 ms | 2946 [1935–5362] | 2600 [2278–3390] | missed | overlap |
| Full load, SQL | 600 ms | 2614 [1997–5280] | 2831 [2370–4632] | missed | overlap |
| +10k rows, running engine | 25 ms | 59 [52–95] | 58 [48–68] | missed | overlap |
| Recompute by difference | 500 ms | 2089 [1553–2665] | 1876 [1719–3693] | missed | overlap |
| AUTO CDC peak heap | 500 MiB | 321.4 [300.8–328.6] | 327.5 [300.9–343.0] | met | overlap |

Every other step's wall-time ranges overlap too. Peak resident set for
the whole head process was 1902.9 MiB [1816.9–2039.1].

## Each step in its own process

`bench/targets.py` uses Go for the load and skips SQL. It skips the ten single-row
updates, so the edited pipeline has 1,110,000 input rows. The one-minute
load average before each trial was 43.8 [31.6–60.6]. Other processes
used 7.02 [5.89–7.56] cores. All ten input checksums matched, as did
each table after the load, the edit and AUTO CDC.

| Step | Target | Base `0dea015` | Head `b2f7c43e` | Head vs target | Ranges |
| --- | ---: | ---: | ---: | --- | --- |
| Full load, Go | 600 ms | 3119.3 [2092.7–4090.7] | 2888.4 [1926.3–3358.5] | missed | overlap |
| +10k rows, running engine | 25 ms | 50.2 [46.0–66.1] | 54.1 [46.3–70.6] | missed | overlap |
| Recompute by difference | 500 ms | 1966.5 [1472.4–3433.0] | 1994.5 [1674.4–2539.7] | missed | overlap |
| AUTO CDC peak heap | 500 MiB | 323.4 [300.9–380.3] | 318.2 [315.2–333.7] | met | overlap |

## Replay

`make replay-medium` passed on `b2f7c43e` with seed 1. Across 104 batches
and 567,378 input rows, all seven tables matched
[the golden file](../../bench/replay/testdata/medium.golden.json).

## Where the time went

The same `0dea015` that loaded in 575 ms in the release-candidate run
took 2946 ms here. Even its fastest Go load took 1935 ms. The suite's
median CPU times for the Go load were 6003 ms on the base and 6010 ms on
the head. For SQL they were 5994 and 5988 ms. The wall times varied much
more as the processes shared the machine.

### Bisect

`git rev-list --bisect --ancestry-path 0dea015..b2f7c43e` picked
`4b1d9f00`. I ran the full report in base, midpoint, head order twice.
These are individual diagnostic runs in ms, excluded from the five pairs.

| Step | Base | Midpoint | Head |
| --- | ---: | ---: | ---: |
| Full load, Go | 2855, 1993 | 2509, 4299 | 2476, 2033 |
| Full load, SQL | 2718, 1997 | 2090, 4319 | 2126, 1888 |
| +10k rows | 60, 63 | 56, 70 | 55, 45 |
| Recompute | 1519, 3145 | 1589, 1883 | 1873, 1636 |

Every run missed all four time targets. The midpoint ran at load averages
of 70 and 148. There is no passing base for a target bisect and no
separation between the endpoints in the five pairs. Neither half of
the history can be singled out. No merge can be blamed from this run.

### Head CPU profiles

I ran the full report separately with `-profile load`, `sql`, `warm`
and `recompute`, each with `-cpuprofile`, and read the cumulative sample
shares with `go tool pprof -top -cum`. The profiler includes a forced
collection in [bench.Run](../../bench/measure.go) before the wall timer
starts. CPU profiles omit time waiting
for the disk and time waiting to run.

- **Load.** Reading JSON rows took 24% of sampled CPU on Go and 33%
  on SQL. Encoding table rows took 19% and 17%. The Go profile also
  spent 26% bringing heap pages into use (`runtime.sysUsed`).
- **+10k rows.** The epoch took 53 ms [43.9–64] of the suite's 58 ms
  median. On the last epoch of each isolated head trial, median compute
  was 15.3 ms, writing 10.3 ms and checkpointing 8.3 ms. Each update
  wrote 17 objects with one full sync. The report replaces the CPU file
  on each update, so I saved each of the five profiles and combined
  them with pprof. Of 610 ms sampled, 34% went to GC marking and 18%
  to thread wake-ups. Parsing JSON and committing table rows took 8%
  apiece. The isolated head trials recorded zero collections during the
  timed updates. Compute and durable writes both matter at this load.
- **Recompute.** Decoding table row blocks took 15%, probing the join
  took 12% and GC marking took 11%. No single cost dominated.
- **AUTO CDC.** The state for a million keys was 51 MiB. Peak heap
  also includes the batch being merged. The step met its heap target
  in every trial, so I did not profile it.

## Reproduction and limits

From a clean checkout of `b2f7c43e`, with the benchmark lock held and
a new temporary directory for the binaries and results, run

```sh
work=$(mktemp -d)
mkdir "$work/base"
git archive 0dea015 | tar -x -C "$work/base"
for command in report targets; do
  (cd "$work/base" && go build -o "$work/$command-base" "./bench/cmd/$command")
  go build -o "$work/$command-head" "./bench/cmd/$command"
done
export GOMAXPROCS=8 GOMEMLIMIT=3GiB
python3 -I bench/ab.py --keep "$work/suite-8-cores" \
  "$work/report-base" "$work/report-head" 5 -size full
python3 -I bench/targets.py "$work/targets-base" "$work/targets-head" \
  5 "$work/isolated" --size full
make replay-medium
```

The [raw results](../../bench/results/2026-12-22-perf-baseline) follow
the [recompute comparison](../../bench/results/2026-12-17-recompute-cost).
A quiet rerun of both series is needed to judge the time targets.
These measurements cover only this Mac with eight Go processors.
They cannot rule out a smaller regression, or establish performance on
Windows, Linux or with unrestricted concurrency.

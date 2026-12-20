# Release-candidate evidence, the docs check and the draft 1.0 promise

- **Status:** Report for the owner. It ratifies no ADR and tags nothing.
- **Written:** 2026-12-20, for work stream E7 of the
  [MVP milestone](2026-12-20-mvp-milestone.md).
- **Candidate:** `0dea015`, `origin/main` when the work started. No code
  changed in this stream, so the evidence holds for that commit. Waves
  still to merge (E1 to E6) change the code, so repeat sections 1 and 2 on
  the commit that is tagged.

## In short

| E7 "done when" | Result |
| --- | --- |
| `make replay-medium` matches on the candidate | **Matches.** 104 batches, 567,378 rows in 306 files, every number equal to the golden file |
| `bench/ab.py` reruns the M3 targets | **Rerun at full size (1M rows).** All four targets met by the medians, two of them on the line. The isolated per-step trials (`bench/targets.py`) ran under too much load to count |
| README, KICKSTART and AGENTS.md match the code | **Fixed** where they did not, and docs/ARCHITECTURE.md too (section 3). Four faults in the code are listed in section 4, not fixed |
| A draft ADR replaces ADR-0023 with a compatibility promise | **ADR-0046, Proposed.** Section 5 lists the decisions the owner must make |

## 1. The replay oracle

`make replay-medium` runs `go run ./bench/cmd/replay -size medium`. I built
the same command and ran it from the repository root.

```
input       65.5 MiB in 306 files, 567378 rows, 104 batches
wall time   8.294s total, 2.92s in updates (194339 rows/s)
per batch   median 25.3 ms, fastest 16.5 ms, slowest 88.0 ms
heap        peak 239.2 MiB during an update
golden: matches bench/replay/testdata/medium.golden.json
PASS
```

The load average was 4.4 before the run and 4.7 after it, on 10 cores. The
oracle checks the rows, so load cannot change this result; it can change
only the times. The last recorded match was at `12754f1` (roadmap, M15).

## 2. The M3 speed targets

### The machine

- Apple M5, 10 cores, 24 GiB of memory, macOS 26.7.3, Go 1.27.4,
  darwin/arm64. It is the owner's laptop, not a separate machine.
- `GOMAXPROCS=8` and `GOMEMLIMIT=3GiB`, as in the
  [2026-12-17 measurements](2026-12-17-recompute-cost.md), so the numbers
  compare.
- **Other agents loaded the machine during every run.** Other streams of
  wave 5 ran engine test suites and Rust builds at the same time. The load
  average before each run is in the tables. Nothing here is a clean,
  quiet-machine measurement.

### `bench/ab.py`, full size

Base `83bbb88` (the candidate of the 2026-12-17 recompute follow-up),
head `0dea015`. Five alternating runs a side, at full size: 1M page views
in 100 files, 10,000-row updates, 1M users and 1.52M events for AUTO CDC.
One run takes about 23 s, so the whole comparison took 3.5 minutes. Full
size fits easily in the hour, so no smaller size was needed.

```sh
git archive 83bbb88 | tar -x -C /tmp/e7/base
(cd /tmp/e7/base && go build -o /tmp/e7/report-base ./bench/cmd/report)
go build -o /tmp/e7/report-head ./bench/cmd/report
GOMAXPROCS=8 GOMEMLIMIT=3GiB python3 -I bench/ab.py --keep /tmp/e7/ab1 \
  /tmp/e7/report-base /tmp/e7/report-head 5 -size full
```

Load average before the runs: 4.3 to 10.4 (on 10 cores). Every check
passed in all ten runs (5 of 5 a side). Medians and [ranges]:

| Target step | Target | Base `83bbb88` | Head `0dea015` | Head against target |
| --- | ---: | ---: | ---: | --- |
| Full load, medallion, Go API | 600 ms | 573 [544–682] | 575 [569–1445] | met |
| Full load, medallion, SQL | 600 ms | 589 [545–654] | 600 [545–1196] | met, on the line |
| +10k rows, running engine | 25 ms | 25 [24–30] | 25 [24–63] | met, on the line |
| Recompute by difference after an edit | 500 ms | 525 [445–573] | 458 [447–546] | met |
| AUTO CDC alone, peak heap | 500 MiB | 326 [315–336] | 322 [301–357] | met |

Other steps of the head: +1 row, running engine, 12 ms [12–43]; +10k rows
with a new engine per update, 97 ms [95–170]; +10k rows with a new field,
109 ms [107–199]; the same edited pipeline from scratch, 592 ms [562–692].
The peak resident set of the whole report process was 1,996 MiB
[1,898–2,153].

`ab.py` found no measurable difference between base and head on any step:
every pair of ranges overlaps. The high ends of the head's ranges come from
its fifth run, which started at a load average of 10.4 (all 10 cores
busy); in that run the +10k update took 63 ms. In the other four head runs
it took 24 to 26 ms.

**What limits each step.** I did not profile again. The reports and the
earlier measurements say:

- +10k rows: the durable commit. Each update writes 17 objects with one
  full device flush, 5 or 6 ordering barriers and 26 plain fsyncs; the
  epoch itself takes 19 to 22 ms of the 25. The write-ahead prototype
  (track D4) did not get under 25 ms either.
- Recompute: comparing the staged rows of the changed tables with the
  stored ones ([recompute follow-up](2026-12-17-recompute-cost.md)).
- Full load: processor time to decode JSON and encode the tables; the
  load uses about 5 cores for its 575 ms.
- AUTO CDC peak heap: the state of 1M keys (51 MiB) and the batch being
  merged; the report holds its own test data during the step.

### `bench/targets.py`, each step in its own process: not usable

`bench/targets.py` runs each step in a process of its own, which is how the
2026-12-17 figures for the update were taken. I ran it with the same two
commits, five trials a side, at full size. Before the trials, the load
average was 9.3 to 117.2 (median 67.7) and other processes used 4.3 to 8.3
cores. The times are therefore not evidence: they read 2.5 s for the load
and 1.8 s for the recompute, three to four times the `ab.py` figures from
a few minutes before. I do not claim any target from them. Two results do
hold under load: every input and every table had the same checksum in all
ten trials, and AUTO CDC's peak heap in its own process was 345 MiB
[321–408] on the head, under its 500 MiB target.

### What is not measured

- The isolated per-step times on a quiet machine. Rerun `bench/targets.py`
  when no other agent runs.
- Any run without the 8-core limit, any Linux run, and any Windows run.
  The owner's targets came from Windows with 24 cores; Windows has not
  been measured since 2026-12-11.
- A profile of each step on the candidate.

## 3. The docs check

I checked README.md, docs/KICKSTART.md, docs/ARCHITECTURE.md and AGENTS.md
against the code. Every `stream` command and flag in the README was checked
against `stream <command> -h`, every `make` target against the Makefile, and
every `go run ./examples/...` path against `examples/`. The commands in the
README's "Quick start", "Command line", versions, settings, backfill and
server sections ran against a project from `examples/sql-medallion`, and a
server on `127.0.0.1:18123`. All passed, apart from the two failures the
README itself predicts. Skipped: the S3 target and the S3 example (they need
credentials), `stream mcp` (it needs an MCP client), and the container
scripts.

What was wrong, and is now fixed:

- **README.** `--target` is not on every command (`check`, `diff`, `tag`
  and `contract` do not take it). The `stream serve` sample printed a
  trigger the binary does not print. The "Status" section listed Kafka as
  not built, called the Parquet library a reader of its own, linked the
  superseded handoff, and gave speeds from an older build. The paragraph
  on what the design makes possible promised byte-identical output and
  answers about any earlier date; it now says what holds and its limits
  (the raw files must still be there; clean-up keeps a week of versions by
  default). `stream lineage --write` writes under `_catalog/_lineage/`.
  `stream run` makes no freshness check in either mode. Join state can be
  on disk.
- **KICKSTART.** It said the module has no third-party dependencies, and
  it sent readers to the superseded handoff and to a work tracker that
  does not exist.
- **ARCHITECTURE.** It said no package imports a third-party module. Its
  package map missed `budget`, `freshness`, `notify`, `source/kafka`,
  `source/delta`, `source/manual`, `storage/adls` and the test helpers. It
  gave the operator state format as version 2 (it is 3) and called all
  dynamic state binary (aggregates are gob). It missed four error kinds,
  the ADLS backend and the `_tags/` folder. Its dependency sentence and its
  "Later phases" were out of date.
- **AGENTS.md.** "Start here" sent every agent to the 12-15 handoff. It
  called the repository private: it is public, with no licence file. Its
  package and command lists were short.
- **Makefile and `scripts/check.sh`.** The `check` help said "no modules",
  and the script said GitHub Actions builds the code once a day. Neither
  is true.

The direction review's other items were already fixed: the README says
`stream run DIR` runs until stopped and `--once` stops it, and KICKSTART no
longer names a variable no test reads.

## 4. Faults found in the code, not fixed here

This stream changes no code. Each of these needs a small change and a test:

1. `config.Trigger.String` prints `on_arrival 0` for `trigger: on_arrival`
   with no interval, not the defaults it runs with (250ms, settle 1s).
   `stream serve` shows that line at start.
2. `check`, `diff`, `tag` and `contract` refuse `--target`, although each
   loads a project.
3. The help of `stream lineage --write` says the snapshots go under
   `<storage>/_catalog/`; they go under `_catalog/_lineage/`.
4. `internal/sql/funcs/catalog.go` tells a user that "event-time windows
   and watermarks are planned but not built". Watermarks are built (E2 may
   change this message when it adds `window()`).

## 5. ADR-0046 and the decisions only the owner can make

[ADR-0046](../architecture/2026/2026-12.md) (Proposed) promises, from 1.0,
semantic versions; within a major version the Go API, SQL, `stream.yaml`
and saved settings, the HTTP API, the CLI and every stored format stay
compatible, and every newer release reads what an older one wrote, with no
full refresh. Removal waits for a major version and a deprecation of at
least one minor release and six months. `internal/`, experimental
features, text for people, speed and downgrades are not covered. It
replaces ADR-0023 only when the owner accepts it and tags `v1.0.0`.

What it rests on, measured on `0dea015`:

- `go run ./internal/tools/apisurface` lists **4,265 exported names in 29
  public packages** (3,308 in 23 on 2026-12-17). The largest: `observe`
  875, `plan` 517, `engine` 482, `config` 315, `table` 291, `inspect` 270.
- **16 public names use an internal type**: 15 from `internal/dataflow`
  (14 signatures and the field `plan.TableInfo.Gates`) and
  `server.Secrets`, which takes `*secrets.Store`. The ADR lists them.
- **Stored formats:** the table protocol is at reader and writer version 4,
  data files at 2, the state manifest at 3 (reads 2 and 3 and the older
  gob layout), operator state at 3 (reads 1 to 3), and the graph snapshot,
  event log, read-set segments, saved settings, editor documents and
  webhook body at 1. **Source offsets (files, table feed, Delta, Kafka) and
  tags carry no version number.** The file-source offset refuses its old
  layout by a field name. Typed operator state is gob of the user's types.

The decisions:

1. **Accept, change or reject ADR-0046.** It needs the module path decided
   first (MVP decision 2): moving the path after 1.0 is a major version.
2. **The 16 public names that use internal types**, including
   `typed.Pipeline.Build` and `plan.Program.NewGraph` (they return
   `*dataflow.Graph`), and the `Read`, `Commit` and `StageEpoch` methods of
   the file and table sources and sinks. Options: (a) a small public
   package for the graph, batch and gate types; (b) move these methods
   behind `internal/`, so users run pipelines only through `engine` and
   `stream`; (c) public type aliases, which freeze the internal type's
   whole method set. Option (b) keeps the promise smallest.
3. **The test-helper packages** (`typed/typedtest`, `storage/storagetest`,
   `storage/s3/s3test`, `storage/adls/adlstest`): covered, or marked as
   outside the promise.
4. **The size of the surface.** `observe` and `inspect` (1,145 names) are
   mostly the JSON shapes of the HTTP API. Promise them as Go types, or
   move them behind `internal/` and promise only the JSON.
5. **Metrics names and MCP tool names**: covered or not. The draft leaves
   them out of the list; the HTTP API and the webhook body are in.
6. **A version in the HTTP path** (`/api/v1/...`) before the tag, or none.
7. **Old readers.** Remove the readers of pre-1.0 formats before the tag
   (the gob checkpoint layout, state manifest 2, operator state 1 and 2),
   and restart the version numbers at 1, or keep them.
8. **A version number on every stored format**, offsets and tags
   included, before the tag. The draft makes this follow-on work.
9. **Downgrades.** The draft promises none beyond a patch release of the
   same minor release.
10. **The deprecation period.** The draft says one minor release and six
    months.
11. **Correctness fixes.** The draft lets a fix that changes stored
    results refuse that state and name a full refresh inside 1.x. The
    alternative is to promise no full refresh at all inside a major
    version.
12. **What is experimental at 1.0.** Candidates: the Delta copy (E1), the
    Kafka and Delta sources, ADLS (read-only), `stream mcp`, the editor's
    documents and backfills.
13. **Typed state in gob.** Accept that a change to a user's Go type may
    need a full refresh, or move typed state to a versioned format.
14. **Platforms** in the promise: Linux and macOS, or Windows too (MVP
    decision 5).
15. **`stream.yaml` has no version key.** Add `version: 1` before the tag,
    or rely on the strict parser, which refuses a key it does not know.

Also urgent, outside the ADR: **the repository is public and has no
licence file** (`gh repo view` on 2026-12-20). Public code with no licence
cannot be reused by anyone. This is MVP decision 1.

## 6. What is left before the tag

- Repeat section 1 and the `ab.py` run on the commit that is tagged, after
  E1 to E6 merge, and run `bench/targets.py` on a quiet machine.
- The owner's decisions above and in the MVP plan.
- The follow-on work of ADR-0046, once accepted.
- The four code faults in section 4.

# Scalar and membership subquery memory

2026-12-21 task, measured 2026-12-22. Extends the
[scalar](2026-12-21-sql-lag-scalar.md) and
[membership](2026-12-21-sql-topn.md) rewrites of ADR-0043.

The 1% append used about 1.3 MB for the global scalar, 1.2 MB for
the correlated scalar and 1.1 MB for each OR. Peak heap fell by 23–38%.
In all four cases the ranges for allocation counts, bytes and peak
heap are disjoint. Process CPU ranges overlap for the global scalar
update and separate for the other seven comparisons.

## Changes

- A scalar left join applies changes on the right to old outer rows,
  then pairs the outer delta with the new right side. A replacement
  emits both signs in one pass. No right delta means no probe of old
  outer rows. The first large single-key insert builds the position map
  first and sizes its row slice with a quarter to spare. An exact fit
  made the first append copy the entire bag.
- The [warm update](2026-12-21-perf-warm-update.md) let the join log
  adopt the first key slice after a save. Each batch now transfers its
  own slice after its last write. The log clips capacity to length and
  appends only a slice header for the next batch. Delta encoding and
  replay order stay the same.
- For a plain predicate OR one positive IN or correlated EXISTS, a
  semi join passes TRUE rows directly. Only FALSE and UNKNOWN rows
  enter its index. A later match cannot emit a passing row twice.
  The plan fingerprint includes the predicate.
- When these joins drop unused outer columns, combine equal projected
  rows in first-seen order. Clear the scratch map at 4,096 distinct
  rows. Each retained row owns its bytes so it cannot pin an arena.

## Evidence

The unchanged `TestPortedSQLMatchesReference` checks against recomputation
through retractions and restores. `TestScalarProbeAndDelta` counts reads
and checks weighted replacements after replay. `TestScalarInitialBag`
checks order after deletion against replay. `TestSingleMembershipFilter`
and `TestSemiJoinPassIf` cover the plan, overlap, NULL, residual conditions
and loss of the last match. `TestNarrowSubqueryChanges` checks cancellation
across several resets of the scratch map. `TestJoinLogAdoptsEachKeySlice`
checks both sides for copies and spare capacity. `TestJoinDeltaAfterSeveralSteps`
checks restoration after three steps between saves.

## Five alternating pairs

Base `6c683ebe` with the same heap sampler versus this branch. Apple M5,
Go 1.27.4, GOMAXPROCS=8, GOMEMLIMIT=3GiB. Under `bench.lock`,
`bench/ab.py` alternated wrappers around `go test -c ./internal/sql/bind`
binaries. Each case ran in its own process with `-test.run='^$'`,
`-test.benchtime=1x -test.benchmem` and
`-test.bench='^BenchmarkOperators$/^Scalar$/^Update1pct$'`, substituting
the case and size below (use `1000000` for the initial load). The
one-minute load average ranged from 36.4 to 64.6.

The update appends 10,000 rows to 1M with 500 fixed lookup keys.
Each entry is median [min–max]. B/op, allocs/op and wall ms cover
the measured graph step. Wall time is **under load, not a claim**.
CPU ms are user plus system time from the change in
`getrusage(RUSAGE_CHILDREN)` around the test process. CPU and peak heap
include input generation and the initial load. Peak samples Go heap
object bytes every 2 ms and at the end, so it can miss short spikes.

### 1% append

| Query and measure | Base | Head |
|---|---:|---:|
| Scalar B/op | 22,232,128 [22,179,024–22,341,792] | 1,287,744 [1,178,560–1,342,336] |
| Scalar allocs/op | 20,118 [20,114–20,127] | 10,285 [10,277–10,289] |
| Scalar peak MiB | 236.5 [231.9–247.2] | 176.1 [175.4–179.3] |
| Scalar CPU ms | 1165.7 [1096.0–1321.7] | 1005.0 [917.0–1113.9] |
| Scalar wall ms | 19.7 [7.8–39.7] | 3.8 [3.7–6.9] |
| Correlated B/op | 22,533,568 [22,533,568–22,538,080] | 1,211,088 [1,211,088–1,211,088] |
| Correlated allocs/op | 20,170 [20,170–20,178] | 10,277 [10,277–10,277] |
| Correlated peak MiB | 259.6 [254.3–261.7] | 200.7 [200.3–201.7] |
| Correlated CPU ms | 1340.6 [1320.9–1376.8] | 1001.6 [912.6–1114.0] |
| Correlated wall ms | 20.5 [8.9–37.0] | 10.4 [5.1–37.4] |
| OrIn B/op | 1,878,656 [1,878,656–1,878,656] | 1,080,728 [1,080,728–1,080,776] |
| OrIn allocs/op | 10,104 [10,104–10,104] | 5,186 [5,186–5,187] |
| OrIn peak MiB | 227.5 [194.9–249.2] | 141.9 [141.6–145.6] |
| OrIn CPU ms | 1071.9 [1064.1–1138.6] | 802.4 [762.5–820.7] |
| OrIn wall ms | 4.0 [3.6–7.2] | 3.5 [3.2–7.5] |
| OrExists B/op | 1,878,656 [1,878,656–1,878,704] | 1,080,728 [1,080,728–1,080,776] |
| OrExists allocs/op | 10,104 [10,104–10,105] | 5,186 [5,186–5,187] |
| OrExists peak MiB | 194.9 [194.9–230.7] | 145.1 [141.8–146.4] |
| OrExists CPU ms | 1047.8 [1030.8–1187.6] | 814.3 [787.7–838.4] |
| OrExists wall ms | 4.3 [3.4–8.9] | 2.9 [2.6–16.3] |

### 1M initial load

| Query and measure | Base | Head |
|---|---:|---:|
| Scalar B/op | 274,284,544 [274,011,936–274,344,264] | 158,430,240 [158,212,896–158,484,352] |
| Scalar allocs/op | 1,504,534 [1,504,513–1,504,546] | 1,029,296 [1,029,283–1,029,300] |
| Scalar peak MiB | 239.0 [227.6–245.6] | 173.9 [172.8–179.1] |
| Scalar CPU ms | 1185.0 [1146.7–1264.4] | 985.5 [958.5–1049.0] |
| Scalar wall ms | 1865.4 [1066.7–2199.9] | 2099.3 [1879.2–2853.5] |
| Correlated B/op | 304,737,872 [304,736,352–304,748,256] | 180,262,088 [180,260,248–180,263,992] |
| Correlated allocs/op | 1,780,549 [1,780,540–1,780,558] | 1,055,218 [1,055,210–1,055,232] |
| Correlated peak MiB | 257.6 [239.8–287.9] | 199.6 [195.1–200.7] |
| Correlated CPU ms | 1345.9 [1302.5–1387.7] | 989.0 [952.1–1069.6] |
| Correlated wall ms | 1422.1 [720.1–1491.0] | 1198.3 [526.8–2643.9] |
| OrIn B/op | 224,346,528 [224,344,080–224,351,192] | 126,466,712 [126,464,136–126,472,480] |
| OrIn allocs/op | 1,022,954 [1,022,942–1,022,956] | 535,585 [535,577–535,590] |
| OrIn peak MiB | 199.9 [193.4–213.6] | 142.3 [140.1–147.1] |
| OrIn CPU ms | 1032.3 [1019.3–1090.1] | 792.7 [761.4–880.4] |
| OrIn wall ms | 600.7 [498.9–1316.8] | 866.2 [484.1–1399.9] |
| OrExists B/op | 224,351,536 [224,340,832–224,355,096] | 126,465,656 [126,461,480–126,467,144] |
| OrExists allocs/op | 1,022,960 [1,022,936–1,022,967] | 535,581 [535,576–535,587] |
| OrExists peak MiB | 215.2 [193.0–222.3] | 145.5 [140.8–146.2] |
| OrExists CPU ms | 1084.6 [1027.9–1193.3] | 794.3 [734.1–828.1] |
| OrExists wall ms | 1026.6 [517.8–1471.9] | 699.2 [537.1–1077.9] |

## Limits

State still grows with distinct live outer rows. A changed global value
can require two output rows per distinct outer row. The emitted batch,
the integrated index and the current checkpoint delta still take space.
The benchmark drops a timestamp that distinguishes pairs of rows.
Unique projected rows benefit less and still pay for probing the scratch
map. Separate membership tests, uncorrelated EXISTS, NOT IN and general
boolean trees can still use the disjoint UNION ALL rewrite.

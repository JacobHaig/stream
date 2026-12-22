# Scalar and membership subquery memory

2026-12-21 task, measured 2026-12-22. Extends the
[scalar](2026-12-21-sql-lag-scalar.md) and
[membership](2026-12-21-sql-topn.md) rewrites of ADR-0043.

The 1% append used about 1.3 MB for the global scalar, 1.2 MB for
the correlated scalar and 1.1 MB for each OR. Peak heap fell by 27–29%.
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
- The join checkpoint log keeps the key slices of each batch. Extending
  one flat slice used to copy a million keys on the next append. Delta
  encoding and replay order stay the same.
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
across several resets of the scratch map.

## Five alternating pairs

Base `1ba54be9` with the same heap sampler versus this branch. Apple M5,
Go 1.27.4, GOMAXPROCS=8, GOMEMLIMIT=3GiB. Under `bench.lock`,
`bench/ab.py` alternated wrappers around `go test -c ./internal/sql/bind`
binaries. Each case ran in its own process with `-test.run='^$'`,
`-test.benchtime=1x -test.benchmem` and
`-test.bench='^BenchmarkOperators$/^Scalar$/^Update1pct$'`, substituting
the case and size below (use `1000000` for the initial load). The
one-minute load average ranged from 83.3 to 93.7.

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
| Scalar B/op | 22,294,912 [22,187,168–22,404,576] | 1,287,744 [1,178,560–1,342,336] |
| Scalar allocs/op | 20,122 [20,117–20,131] | 10,285 [10,277–10,289] |
| Scalar peak MiB | 246.4 [237.7–253.4] | 176.0 [174.5–179.3] |
| Scalar CPU ms | 1157.3 [1113.6–1298.0] | 993.2 [923.2–1155.6] |
| Scalar wall ms | 10.6 [10.2–16.3] | 4.3 [3.7–4.6] |
| Correlated B/op | 22,542,768 [22,539,360–22,547,232] | 1,211,088 [1,211,088–1,211,088] |
| Correlated allocs/op | 20,173 [20,165–20,180] | 10,277 [10,277–10,277] |
| Correlated peak MiB | 273.7 [273.1–295.1] | 200.5 [183.9–201.0] |
| Correlated CPU ms | 1372.9 [1277.7–1426.9] | 965.6 [890.3–1017.1] |
| Correlated wall ms | 14.1 [9.9–26.1] | 4.3 [3.7–18.1] |
| OrIn B/op | 1,878,656 [1,878,656–1,878,656] | 1,080,728 [1,080,728–1,080,728] |
| OrIn allocs/op | 10,104 [10,104–10,104] | 5,186 [5,186–5,186] |
| OrIn peak MiB | 196.0 [194.9–240.3] | 141.5 [141.2–144.1] |
| OrIn CPU ms | 1084.0 [1024.5–1251.2] | 734.8 [718.9–798.0] |
| OrIn wall ms | 5.0 [3.8–91.9] | 3.2 [2.5–3.8] |
| OrExists B/op | 1,878,656 [1,878,656–1,878,672] | 1,080,728 [1,080,728–1,080,728] |
| OrExists allocs/op | 10,104 [10,104–10,105] | 5,186 [5,186–5,186] |
| OrExists peak MiB | 195.7 [194.9–244.3] | 141.3 [139.8–142.9] |
| OrExists CPU ms | 1078.0 [1035.7–1162.1] | 748.6 [714.9–827.3] |
| OrExists wall ms | 4.9 [3.8–45.8] | 5.1 [2.8–30.1] |

### 1M initial load

| Query and measure | Base | Head |
|---|---:|---:|
| Scalar B/op | 290,243,752 [290,182,544–290,349,296] | 158,381,832 [158,332,704–158,551,520] |
| Scalar allocs/op | 1,504,542 [1,504,527–1,504,552] | 1,029,302 [1,029,290–1,029,318] |
| Scalar peak MiB | 225.2 [216.5–242.9] | 174.2 [173.1–175.8] |
| Scalar CPU ms | 1164.5 [1100.3–1300.4] | 959.1 [925.3–1017.4] |
| Scalar wall ms | 1698.9 [513.7–2272.5] | 672.3 [558.8–2131.7] |
| Correlated B/op | 320,753,552 [320,752,784–320,760,976] | 180,267,408 [180,260,952–180,272,104] |
| Correlated allocs/op | 1,780,552 [1,780,549–1,780,553] | 1,055,216 [1,055,213–1,055,228] |
| Correlated peak MiB | 271.1 [252.5–275.8] | 199.7 [198.8–200.1] |
| Correlated CPU ms | 1331.9 [1281.3–1504.5] | 993.8 [851.9–1037.1] |
| Correlated wall ms | 1111.5 [475.3–1911.7] | 443.6 [376.2–1198.7] |
| OrIn B/op | 224,347,552 [224,344,176–224,361,536] | 126,466,200 [126,463,160–126,480,080] |
| OrIn allocs/op | 1,022,954 [1,022,943–1,022,969] | 535,582 [535,578–535,598] |
| OrIn peak MiB | 214.2 [193.1–249.0] | 139.8 [138.9–142.4] |
| OrIn CPU ms | 1037.9 [1016.0–1239.4] | 738.5 [711.2–800.8] |
| OrIn wall ms | 407.6 [297.2–1088.4] | 267.2 [259.2–948.9] |
| OrExists B/op | 224,351,016 [224,343,376–224,355,496] | 126,469,104 [126,464,744–126,471,216] |
| OrExists allocs/op | 1,022,956 [1,022,944–1,022,963] | 535,584 [535,579–535,589] |
| OrExists peak MiB | 195.5 [192.9–213.0] | 140.6 [139.7–141.6] |
| OrExists CPU ms | 1099.9 [1015.9–1110.2] | 747.5 [711.3–777.5] |
| OrExists wall ms | 545.8 [320.7–670.0] | 271.0 [243.1–664.1] |

## Limits

State still grows with distinct live outer rows. A changed global value
can require two output rows per distinct outer row. The emitted batch,
the integrated index and the current checkpoint delta still take space.
The benchmark drops a timestamp that distinguishes pairs of rows.
Unique projected rows benefit less and still pay for probing the scratch
map. Separate membership tests, uncorrelated EXISTS, NOT IN and general
boolean trees can still use the disjoint UNION ALL rewrite.

# The cost of the new operators

Measured 2026-12-22 on the 2026-12-21 operators. Base `b2f7c43e` plus
the benchmarks, head `bb7c46a`. Apple M5, Go 1.27.4, GOMAXPROCS=8,
GOMEMLIMIT=3GiB. The 2026-12-22 performance baseline explains
the other builds on the machine. All wall times are **under load, not a claim**.

## Changes

- Ranking and lag/lead sort the incoming changes for each touched key,
  find the first affected position by binary search and merge from
  there. An ordered append skips the merge with old rows. Only the last few leads
  can change before the edit. A lag starts by walking back over weighted
  runs. The bounded insert-only row_number path still trims at each
  insert. State and checkpoint formats are unchanged.
- Sliding windows and explode write into the output batch directly.
  Each batch reuses a row builder. Explode evaluates fixed columns and
  projects any extra live columns once per input row. Each distinct
  output still needs its own encoded row.
- Delta already starts from the latest JSON snapshot. Size its maps
  and sorted action lists from known counts, share one array for the
  outer Parquet fields and size the clean-up set from the live files
  and tombstones. The writes, sync order and retention checks are unchanged.

## Measurements

Build the test binaries with `go test -c` in `internal/sql/bind`,
`internal/dataflow` and `internal/deltacopy`. Run each with
`-test.run='^$' -test.bench='^Benchmark(Operators|BoundedSweep|DeltaMaintenance)$' -test.benchtime=1x`.
Hold `bench.lock` for timing only.

SQL measures a compiled graph with parallelism one. Input cycles over
1,000 keys, with ascending timestamps and pairs tied in value per key.
The update appends 10k rows to 1M on a retractable source. The lookup
side holds 500 even keys. Both offsets run together. Windows overlap
twice. Construct builds an array, map and named struct. ElementAt and
Explode each include construction of a two-element array.

The bounded sweep advances a watermark over all tombstones or the
first 10k of 1M, with ingestion outside the timer. Delta counts file
actions, not data rows. Checkpoint reads the log, sorts the snapshot
and writes JSON, Parquet and the hint to an in-memory bucket. The update
has only a snapshot of 1M files and a 10k-action log suffix. Cleanup
lists data files and deletes old orphans, one in a hundred on the full
runs or 10k extra files alongside 1M live ones on the update.

## Five alternating pairs

`bench/ab.py` ran a wrapper for each build. Each wrapper ran one test
process per case, selecting the 1% append for the four ordered queries
and 100k inputs for the generators and Delta. CPU is the change in
`getrusage(RUSAGE_CHILDREN)` user plus system time around each process,
including setup and the initial load. Go's ns/op and allocation counts
exclude setup. Entries are median [min–max].


All eight allocation ranges fell below the base. Lag/lead had the
largest drop because unchanged rows no longer enter consolidation.
CPU ranges separated for the six SQL cases. The two Delta changes
earned their place on allocations alone.

| allocs/op | Base | Head |
|---|---:|---:|
| RowNumber | 22,054 [22,054–22,055] | 21,056 [21,056–21,056] |
| Rank | 24,054 [24,054–24,056] | 23,056 [23,056–23,056] |
| DenseRank | 26,054 [26,054–26,054] | 25,056 [25,056–25,056] |
| LagLead | 10,066,177 [10,066,175–10,066,179] | 45,082 [45,082–45,083] |
| Sliding | 1,110,572 [1,110,563–1,110,584] | 410,542 [410,542–410,548] |
| Explode | 1,680,145 [1,680,139–1,680,161] | 1,000,183 [1,000,177–1,000,187] |
| Checkpoint | 1,403,878 [1,403,867–1,403,908] | 1,303,825 [1,303,812–1,303,845] |
| Cleanup | 549 [549–549] | 275 [275–275] |

| B/op | Base | Head |
|---|---:|---:|
| RowNumber | 56,101,512 [56,101,512–56,101,528] | 2,194,744 [2,194,744–2,194,744] |
| Rank | 56,165,512 [56,165,512–56,165,656] | 2,258,744 [2,258,744–2,258,744] |
| DenseRank | 57,189,512 [57,189,512–57,189,512] | 3,282,744 [3,282,744–3,282,744] |
| LagLead | 546,465,840 [546,462,272–546,467,160] | 4,023,512 [4,023,512–4,023,560] |
| Sliding | 52,123,056 [52,117,416–52,133,696] | 18,037,888 [18,037,888–18,043,208] |
| Explode | 86,922,680 [86,922,008–86,939,424] | 60,043,240 [60,038,320–60,044,136] |
| Checkpoint | 388,562,544 [388,552,008–388,579,200] | 351,339,600 [351,329,416–351,351,248] |
| Cleanup | 13,431,248 [13,431,248–13,431,248] | 9,936,584 [9,936,584–9,936,584] |

| Process CPU in ms | Base | Head |
|---|---:|---:|
| RowNumber | 1524.85 [1362.72–1614.18] | 795.36 [757.23–867.99] |
| Rank | 1516.10 [1416.50–1662.45] | 812.76 [776.96–831.26] |
| DenseRank | 1438.24 [1374.60–1526.06] | 780.16 [746.31–828.44] |
| LagLead | 4139.03 [4029.39–4271.82] | 1549.20 [1504.84–1626.39] |
| Sliding | 182.02 [165.59–192.90] | 129.92 [122.72–158.21] |
| Explode | 243.64 [235.97–250.67] | 199.43 [198.38–206.68] |
| Checkpoint | 639.45 [609.14–787.67] | 629.39 [581.19–732.10] |
| Cleanup | 236.32 [214.18–255.95] | 235.20 [204.12–249.42] |

| Wall ms/op under load, not a claim | Base | Head |
|---|---:|---:|
| RowNumber | 350.97 [237.51–1163.46] | 7.96 [6.20–49.71] |
| Rank | 477.15 [244.75–1389.45] | 10.99 [7.33–19.70] |
| DenseRank | 519.30 [255.59–1472.93] | 14.31 [7.62–90.08] |
| LagLead | 2261.65 [1714.56–6768.71] | 11.02 [8.93–82.43] |
| Sliding | 131.60 [117.90–339.99] | 81.52 [70.39–223.29] |
| Explode | 149.11 [127.90–233.57] | 104.66 [101.69–189.40] |
| Checkpoint | 682.79 [509.83–1184.33] | 690.75 [447.01–1411.22] |
| Cleanup | 110.40 [72.16–299.26] | 99.32 [72.53–217.22] |

## Scaling on the head

Each cell is **ns/op / B/op / allocs/op** for one operation. The 1%
column starts with 1M rows. These are single observations under load.

| Operator | 10k | 100k | 1M | 1% |
|---|---:|---:|---:|---:|
| scd1 | 1,803,667 / 4,888 / 34 | 18,832,583 / 4,888 / 34 | 1,085,852,417 / 4,888 / 34 | 21,025,042 / 2,072 / 2 |
| scd2 | 1,688,833 / 128 / 1 | 71,965,625 / 128 / 1 | 1,405,199,749 / 128 / 1 | 31,676,751 / 0 / 0 |
| RowNumber | 5,553,042 / 3,025,512 / 39,130 | 28,746,625 / 12,658,992 / 132,175 | 1,193,265,792 / 92,992,600 / 1,035,170 | 11,493,624 / 2,194,744 / 21,056 |
| Rank | 13,671,708 / 3,131,632 / 44,123 | 36,962,501 / 12,762,808 / 137,164 | 1,269,839,875 / 93,102,712 / 1,040,164 | 7,094,958 / 2,258,744 / 23,056 |
| DenseRank | 8,091,542 / 4,495,576 / 61,128 | 49,116,374 / 14,127,856 / 154,168 | 1,301,271,124 / 94,465,360 / 1,057,163 | 12,560,708 / 3,282,744 / 25,056 |
| LagLead | 20,613,833 / 3,710,336 / 39,127 | 88,247,583 / 34,584,872 / 312,294 | 3,066,634,959 / 324,300,928 / 3,015,296 | 26,478,042 / 4,023,512 / 45,082 |
| Sliding | 18,551,209 / 2,939,112 / 50,189 | 157,221,750 / 18,032,680 / 410,537 | 2,911,382,208 / 175,689,368 / 4,029,267 | 9,776,126 / 2,439,920 / 42,101 |
| Scalar | 8,743,083 / 2,571,088 / 15,235 | 46,339,417 / 26,613,568 / 150,592 | 1,753,491,876 / 290,122,400 / 1,504,510 | 19,045,334 / 22,404,096 / 20,130 |
| Correlated | 10,304,792 / 3,228,144 / 28,826 | 114,898,750 / 27,510,592 / 193,785 | 1,427,479,875 / 320,748,592 / 1,780,535 | 38,788,291 / 22,542,768 / 20,173 |
| OrIn | 4,818,501 / 2,309,424 / 15,211 | 56,079,625 / 20,153,552 / 109,538 | 801,158,416 / 224,325,728 / 1,022,906 | 11,979,542 / 1,878,656 / 10,104 |
| OrExists | 8,194,043 / 2,309,584 / 15,213 | 73,920,041 / 20,149,440 / 109,531 | 751,020,709 / 224,331,952 / 1,022,919 | 4,241,626 / 1,878,704 / 10,105 |
| HavingIn | 1,941,916 / 1,066,448 / 9,239 | 18,401,250 / 1,591,760 / 9,303 | 496,794,375 / 6,895,152 / 9,949 | 1,903,667 / 425,936 / 1,079 |
| HavingExists | 2,657,666 / 1,066,448 / 9,239 | 22,203,375 / 1,591,760 / 9,303 | 308,511,708 / 6,895,152 / 9,949 | 1,507,042 / 425,936 / 1,079 |
| Construct | 17,106,624 / 8,021,128 / 233,985 | 80,387,584 / 80,578,912 / 2,371,077 | 1,699,629,209 / 808,001,816 / 23,929,672 | 58,590,625 / 8,143,320 / 240,004 |
| ElementAt | 20,421,208 / 2,095,480 / 70,027 | 25,554,833 / 20,863,544 / 700,131 | 421,541,709 / 210,940,248 / 7,000,129 | 3,793,876 / 2,143,560 / 70,024 |
| Explode | 12,811,791 / 5,657,240 / 100,069 | 229,942,917 / 60,022,296 / 1,000,148 | 2,562,447,125 / 590,229,224 / 10,000,158 | 34,300,791 / 5,739,560 / 100,063 |
| Checkpoint | 149,372,417 / 56,562,480 / 132,732 | 1,059,941,833 / 351,333,648 / 1,303,632 | 14,223,031,167 / 3,429,459,064 / 13,011,973 | 11,481,646,292 / 3,220,307,632 / 10,137,949 |
| Cleanup | 4,001,167 / 1,088,712 / 48 | 158,363,043 / 9,936,584 / 275 | 3,869,028,459 / 120,590,920 / 4,122 | 3,744,212,458 / 121,229,896 / 4,122 |

## What remains

- Late changes can still copy the suffix of a partition. A change at
  its front can revisit every lag/lead result. The ordered append
  measures a favourable case. Rank ties at the cutoff can exceed N.
- The unchanged subquery plans retain the outer side of a scalar join.
  A new global scalar can change every output. Even with the lookup
  side fixed, the 1% scalar and correlated appends allocate about
  22 MB each. OR splits the query into branches. The two OR cases use
  about 224 MB each at 1M inputs, versus 6.9 MB after grouping in HAVING.
- At 1M inputs, building three collections costs 23.9M allocations.
  ElementAt includes constructing the array and costs 7M. Explode
  still materializes every output and costs 10M. The row codecs and
  shared join implementations are outside this change.
- The heap already visits only due CDC entries. Expiring 10k of 1M
  tombstones took two allocations for type 1 and zero for type 2.
  This case excludes ingestion and does not trigger compaction.
- The next Delta checkpoint still rewrites every live action and keeps
  one Parquet row group in memory. The 1% case allocated 3.22 GB in
  total. Finding orphans still requires listing the data files and
  cost 121 MB. Neither figure measures peak memory or remote I/O.

## Checks

The unchanged SQL recomputation and restore tests, weighted offsets,
top-N bounds, CDC watermark tests and Delta retention and deterministic
checkpoint tests passed under the race detector. The new
`TestOrderedAppendBoundary` checks a lag inside a weighted run and
guards against comparing every old row on append. `make replay-medium`
matched the golden file. A package run hit Go's default ten minutes
in dataflow and plan. Both interrupted tests passed in isolation and
both packages passed under the repository timeout. The first
`make check` reached the engine's 40-minute timeout during
`TestRecomputeFailsWhole`. That test passed in isolation in 11.6 s.
The full repeat of `make check` passed, including the engine race suite.

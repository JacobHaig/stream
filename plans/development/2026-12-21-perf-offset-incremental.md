# Late edits in ordered windows

Measured 2026-12-22 against `1ba54be9`, following the
[new operators](2026-12-21-perf-new-operators.md).

## What changed

An AVL tree holds each partition in the plan's total order, including
the existing tie break on all input columns and the row encoding.
Each distinct row has one weight. Subtrees count copies and, for
dense_rank, peer groups. A first load builds a balanced tree from
sorted runs. An ordered append joins a new tree to the old one.

- Lag and lead seek to each changed run in both versions. A lead of
  distance k can change the k copies before it, a lag the k copies
  after it. Merge overlapping intervals, walk each once by runs, then
  consolidate. For a fixed number of columns a single edit takes
  O(log n + k), with k the largest absolute distance.
- Top-N finds the first affected rank. A change below the cutoff updates
  only the candidates on a retractable input. A change in one peer
  group leaves its own rank intact. We can skip even the later groups
  when their ranks stay the same. Insert-only row_number also bounds
  the incoming candidates by N.
- Checkpoints still contain sorted weighted rows and last-touch times.
  Restore builds a fresh tree. No format change or new ADR.

## Checks

`TestOrderedLocalEdits` counts evaluations on a move between distant
positions and comparisons below the cutoff and inside a 4,096-row tie.
`TestOrderedCheckpoint` reads the existing DISTINCT layout and checks
delta restore and expiry with the same codec. The state-bound and
billion-copy tests inspect the new index. The SQL reference tests and
tie-order tests are unchanged.

## Measurements

The [baseline](2026-12-22-perf-baseline.md) describes the machine.
Use Go 1.27.4, GOMAXPROCS=8, GOMEMLIMIT=3GiB. Build both versions
with `go test -c` for `./internal/dataflow` and `./internal/sql/bind`,
copying only `ordered_bench_test.go` to the base. Under `bench.lock`,
`bench/ab.py` alternated five runs per side with wrappers running
the test binaries with `-test.run='^$' -test.benchmem`.

- `-test.bench='^BenchmarkOrderedEdit$'` alternates an insert and its
  deletion at three positions in one retractable partition. Both
  offsets have distance one. Top-N keeps five places. Use
  `-test.benchtime=2x` on base and `10000x` on head to amortize timer
  resolution on the short edits. Each iteration checks the delta size.
  CPU is process user plus system time from getrusage over the loop,
  excluding setup. The two-iteration base is noisy for short operations.
- The existing SQL cases use `-test.bench='^BenchmarkOperators$/^LagLead$/^Update1pct$'`
  and likewise RowNumber, Rank and DenseRank, each in a separate
  process at `-test.benchtime=1x`. As in the previous report, CPU
  includes the initial 1M rows (child getrusage). Wall and allocation
  figures cover only the 10k-row append over 1,000 partitions.

Each cell is the median [min–max], with one value for a constant.
Wall time is **under load, not a claim** (load averages 76.5–99.7).
The wrapper initially put a space before the CPU unit. All ten
runs passed. I replayed the saved reports through `bench/ab.py`
with the space removed so its parser could read the CPU column.

### CPU and wall time in µs per operation

| Case | Base CPU | Tree CPU | Base wall | Tree wall |
|---|---:|---:|---:|---:|
| 10k LagLead Front | 7,461.50 [6,481.00–11,876.50] | 4.50 [4.40–5.08] | 6,613.12 [5,607.48–32,875.08] | 5.24 [4.11–12.20] |
| 10k LagLead Middle | 3,040.50 [2,588.50–3,899.50] | 5.73 [5.04–6.89] | 2,367.00 [2,203.52–34,896.73] | 6.15 [4.35–23.55] |
| 10k LagLead End | 24.00 [15.50–177.50] | 4.25 [4.05–4.83] | 6.52 [4.00–106.71] | 4.60 [3.62–34.63] |
| 10k TopN Front | 65.00 [48.00–110.50] | 7.28 [6.17–8.76] | 42.92 [35.92–64.00] | 13.63 [5.22–27.50] |
| 10k TopN Middle | 60.50 [33.50–247.50] | 1.64 [1.45–1.71] | 24.88 [17.73–41.15] | 7.66 [2.77–17.63] |
| 10k TopN End | 30.00 [19.00–113.00] | 1.58 [1.51–1.80] | 6.08 [3.62–15.56] | 5.42 [1.73–16.54] |
| 1M LagLead Front | 1,119,412.50 [984,902.00–1,239,294.50] | 5.42 [5.09–5.74] | 5,730,932.83 [3,907,660.88–8,817,519.85] | 51.13 [40.27–62.95] |
| 1M LagLead Middle | 533,090.00 [500,304.50–546,181.50] | 6.33 [5.31–6.74] | 2,816,398.56 [2,042,239.81–4,693,678.21] | 58.45 [23.62–68.99] |
| 1M LagLead End | 72.50 [27.50–476.50] | 4.18 [3.87–4.62] | 16.52 [12.65–606.40] | 32.17 [28.08–44.30] |
| 1M TopN Front | 5,265.50 [3,533.00–45,100.00] | 5.94 [5.51–6.08] | 6,772.06 [2,951.40–255,332.17] | 52.07 [46.57–68.71] |
| 1M TopN Middle | 3,184.00 [2,924.00–3,791.00] | 2.25 [2.16–2.39] | 3,041.85 [2,505.65–3,560.96] | 13.54 [3.10–25.71] |
| 1M TopN End | 57.00 [24.00–552.00] | 2.31 [2.19–2.69] | 13.15 [10.21–31.62] | 15.01 [9.82–33.21] |
| SQL LagLead | 1,523,368.00 [1,481,488.00–1,601,405.00] | 1,802,688.00 [1,775,583.00–1,812,917.00] | 18,822.38 [10,576.79–47,244.54] | 70,147.17 [11,017.21–219,946.42] |
| SQL RowNumber | 768,701.00 [745,337.00–791,560.00] | 976,854.00 [924,678.00–1,014,890.00] | 7,272.87 [6,835.67–202,915.33] | 8,620.38 [5,458.71–30,632.88] |
| SQL Rank | 801,879.00 [706,189.00–822,810.00] | 969,974.00 [915,704.00–986,139.00] | 8,191.12 [5,952.83–152,900.50] | 19,009.37 [6,332.46–123,789.38] |
| SQL DenseRank | 786,673.00 [722,186.00–874,790.00] | 1,065,804.00 [1,002,946.00–1,246,622.00] | 9,522.92 [8,218.33–13,693.12] | 61,333.25 [10,360.33–243,581.50] |

### Bytes and allocations per operation

| Case | Base B | Tree B | Base allocs | Tree allocs |
|---|---:|---:|---:|---:|
| 10k LagLead Front | 3,912,468 [3,909,800–3,918,132] | 1,016 [1,016–1,017] | 40,038 [40,035–40,048] | 23 |
| 10k LagLead Middle | 1,796,864 [1,796,864–1,799,524] | 1,352 | 20,036 [20,036–20,039] | 28 |
| 10k LagLead End | 532 | 1,032 [1,032–1,033] | 19 | 23 |
| 10k TopN Front | 247,896 | 2,408 | 55 | 56 |
| 10k TopN Middle | 123,848 | 120 | 9 | 2 |
| 10k TopN End | 980 | 120 | 8 | 2 |
| 1M LagLead Front | 421,508,496 [421,507,008–421,510,880] | 1,448 | 4,000,117 [4,000,115–4,000,122] | 25 |
| 1M LagLead Middle | 213,329,392 [213,325,744–213,331,324] | 1,536 | 2,000,119 [2,000,114–2,000,121] | 28 |
| 1M LagLead End | 540 | 1,184 | 19 | 23 |
| 1M TopN Front | 24,004,696 [24,004,696–24,004,704] | 2,520 | 55 | 56 |
| 1M TopN Middle | 12,002,248 | 120 | 9 | 2 |
| 1M TopN End | 980 | 120 | 8 | 2 |
| SQL LagLead | 4,023,512 [4,023,512–4,023,528] | 4,984,088 [4,984,088–4,984,136] | 45,082 | 55,088 [55,088–55,089] |
| SQL RowNumber | 2,194,744 | 2,258,744 [2,258,744–2,258,856] | 21,056 | 25,056 [25,056–25,057] |
| SQL Rank | 2,258,744 | 2,258,744 [2,258,744–2,258,968] | 23,056 | 25,056 [25,056–25,058] |
| SQL DenseRank | 3,282,744 [3,282,744–3,282,968] | 2,258,744 | 25,056 [25,056–25,058] | 25,056 |

## Limits

- Across 100 times as many rows the largest increase in median CPU per
  edit was 1.46× and in bytes 1.43×. The cost now comes from tree
  searches, cursor paths and building the changed output. For example,
  a middle edit below the top-five cutoff uses 120 bytes and two
  allocations at either size. A front edit still replaces all five
  ranks. In general a change can renumber every winner, including ties.
- The old end edit already skipped the long suffix. Lag/lead uses
  more scratch space there. The base CPU on short edits includes
  timer bookkeeping amortized over only two operations. Do not infer
  an end-edit speedup from those numbers.
- Trees cost more to build and store than a sorted slice. Each distinct
  row needs a node. All four SQL process CPU ranges rose, including
  initial load. The lag/lead append uses about 0.96 MB more for 10k
  new rows. Dense rank saves about 1 MB by skipping the winning prefix.
- The measurements cover the operator step. A delta checkpoint still
  materializes and writes all runs of each dirty partition. Watermark
  and TTL sweeps still visit keys when due. The separate top-one
  DISTINCT optimization is unchanged.

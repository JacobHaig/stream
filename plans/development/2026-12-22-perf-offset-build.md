# Building ordered windows in blocks

Follow-up to [late edits](2026-12-21-perf-offset-incremental.md).
The old version here is the per-row AVL tree at `6007e9d6`.

## What changed

One sorted slice holds up to 128 distinct rows. Larger partitions have
an AVL index over these blocks. Each block owns its backing array so
a surviving row cannot keep a large deleted partition alive. Build
the index from sorted runs, counting weights and storage from the
leaves up. A small append reuses the last block if it fits. A larger
append joins a new subtree. An edit moves at most one block and
updates its path to the root. A seek and a walk of k neighbours
still take O(log n + k) for a fixed block size.

Dense ranks need exact counts only below the cutoff. A block stops
counting after N groups. If a group crosses a boundary, the two
counts include it twice, so subtract one. Even if one side was
capped at N, the other side adds at least one before subtraction.

Partitioning saves a destination index per change so it can allocate
each incoming batch once, except for bounded insert-only row_number.
Lag/lead reserves space for one result per distinct run on first load.
The plan's ordering and tie break, weighted output, key expiry and
checkpoint layout stay the same. No new ADR.

## Correctness

`make check` passed, including all 29 dashboard pages, the browser
walkthroughs and the full race suite.

- `TestOrderedBlocks` compares integrated results with a fresh evaluation
  on expanded copies over 16 epochs. It covers two dense cutoffs, a
  lag of 311 and lead of three, splits, retractions, restore and
  deleting every row.
- `TestOrderedBlockAppends` checks that small appends fill blocks and
  that a larger join followed by a partial-run trim preserves every copy.
- The existing SQL recomputation, tie-order, weighted runs, local edit,
  checkpoint and top-N state-bound tests are unchanged.

## Measurement

Apple M5, Go 1.27.4, GOMAXPROCS=8, GOMEMLIMIT=3GiB. Build test
binaries with `go test -c` in `internal/dataflow` and `internal/sql/bind`.
Each series used `bench/ab.py` under `bench.lock` for five alternating
runs per side. Each wrapper ran the following with
`-test.run='^$' -test.benchmem`.

- `-test.bench='^BenchmarkOrderedEdit$' -test.benchtime=10000x`
  alternates one insert and its deletion, excluding setup. Lag and
  lead have distance one. Top-N keeps five ranks. CPU uses getrusage
  around the edit loop.
- `-test.bench='^BenchmarkOperators$/^LagLead$/^1000000$' -test.benchtime=1x`
  measures the load. Replace 1000000 with Update1pct for a 10k-row
  append to 1M rows. Repeat for RowNumber, Rank and DenseRank. Each
  case has its own process. CPU is child getrusage user plus system
  time including setup. Wall and allocations are Go's timed operation
  only. Compare Update1pct CPU with the previous report.

Each cell is the median [min–max], with a single value for a constant.
Wall time is **under load, not a claim**. Load averages ranged from
52.4 to 60.7 in the main comparison.

## SQL at 1M rows

The append cases include initial load in process CPU. Their CPU ranges
separated for all four queries. The new medians were at or below the
upper ends of the [original slice ranges](2026-12-21-perf-offset-incremental.md)
of 1,601, 792, 823 and 875 ms respectively. On load alone, Rank CPU
ranges overlap. All load and append allocation ranges separated.
The lag/lead append saves 1,189,808 bytes at the median, recovering
the earlier 0.96 MB increase. Load still pays for input grouping,
sorting and, for lag/lead, encoding an output for every input.

Times in ms, bytes and allocations per operation.

| Case | Old CPU | New CPU | Old wall | New wall |
|---|---:|---:|---:|---:|
| LagLead load | 1,841.1 [1,733.2–1,895.2] | 1,437.7 [1,351.3–1,539.2] | 4,176.5 [1,661.2–7,747.7] | 3,974.7 [1,201.8–5,920.4] |
| LagLead append | 1,786.8 [1,670.8–1,949.3] | 1,483.8 [1,396.0–1,593.3] | 26.9 [15.9–76.4] | 32.0 [11.2–98.0] |
| RowNumber load | 971.7 [925.1–1,002.9] | 756.2 [722.1–834.1] | 1,552.0 [672.5–2,675.1] | 1,820.7 [433.6–3,307.7] |
| RowNumber append | 998.5 [903.7–1,051.3] | 688.1 [645.8–811.3] | 12.0 [6.1–46.5] | 7.5 [6.8–55.5] |
| Rank load | 960.5 [837.1–984.1] | 766.4 [668.2–873.6] | 2,123.4 [694.9–2,880.9] | 1,331.9 [356.6–2,043.6] |
| Rank append | 987.5 [851.3–1,047.2] | 756.7 [631.4–796.8] | 7.4 [6.8–41.0] | 7.1 [5.8–8.3] |
| DenseRank load | 1,086.3 [973.8–1,122.7] | 713.9 [694.5–803.1] | 2,334.9 [1,025.5–4,720.2] | 1,989.6 [404.3–2,740.9] |
| DenseRank append | 1,094.5 [1,002.6–1,121.6] | 813.0 [692.5–861.3] | 16.0 [9.6–106.7] | 8.7 [8.1–51.0] |

| Case | Old B | New B | Old allocations | New allocations |
|---|---:|---:|---:|---:|
| LagLead load | 420,422,056 [420,421,048–420,424,216] | 219,733,032 [219,729,880–219,734,216] | 4,015,347 [4,015,342–4,015,350] | 3,028,310 [3,028,304–3,028,314] |
| LagLead append | 4,984,088 | 3,794,280 [3,794,280–3,794,328] | 55,088 | 43,089 [43,089–43,090] |
| RowNumber load | 189,182,640 [189,182,528–189,198,472] | 92,354,528 [92,354,512–92,354,752] | 2,036,191 [2,036,190–2,036,208] | 1,049,190 [1,049,190–1,049,192] |
| RowNumber append | 2,258,744 [2,258,744–2,258,792] | 1,069,176 | 25,056 [25,056–25,057] | 13,057 |
| Rank load | 189,294,208 [189,294,080–189,299,400] | 92,466,176 [92,466,176–92,466,272] | 2,041,191 [2,041,190–2,041,196] | 1,054,191 [1,054,191–1,054,192] |
| Rank append | 2,258,744 [2,258,744–2,258,856] | 1,069,176 | 25,056 [25,056–25,057] | 13,057 |
| DenseRank load | 190,657,800 [190,657,688–190,658,248] | 93,830,008 [93,829,880–93,835,216] | 2,058,192 [2,058,191–2,058,197] | 1,071,194 [1,071,193–1,071,199] |
| DenseRank append | 2,258,744 | 1,069,176 | 25,056 | 13,057 |

## One-row edits

Times in µs, bytes and allocations per edit. From 10k to 1M, median CPU
grew by at most 1.62× and bytes by at most 1.17×, with the same
allocation counts. The tradeoff is a bounded scan and shift in a
leaf. The 1M middle top-N edit takes 0.48 µs more median CPU. It
still skips the winners. The other single-edit CPU ranges overlap.

| Case | Old CPU | New CPU | Old wall | New wall |
|---|---:|---:|---:|---:|
| 10k LagLead Front | 4.94 [4.13–5.95] | 4.64 [4.22–6.80] | 4.80 [4.41–19.60] | 6.74 [4.19–9.72] |
| 10k LagLead Middle | 6.95 [6.03–8.03] | 6.11 [4.80–8.13] | 12.36 [7.21–27.95] | 8.11 [4.48–21.33] |
| 10k LagLead End | 5.09 [4.67–6.70] | 3.28 [3.14–7.04] | 9.60 [7.04–21.48] | 3.35 [2.98–18.96] |
| 10k TopN Front | 7.68 [7.50–9.18] | 6.75 [5.49–8.08] | 10.34 [8.07–39.36] | 7.83 [5.18–19.09] |
| 10k TopN Middle | 1.51 [1.45–1.73] | 1.74 [1.64–1.95] | 3.97 [1.59–13.98] | 3.47 [1.78–28.12] |
| 10k TopN End | 1.49 [1.39–1.75] | 1.51 [1.36–1.67] | 1.88 [1.41–13.88] | 3.24 [1.80–12.89] |
| 1M LagLead Front | 5.08 [4.77–5.66] | 5.51 [5.17–5.54] | 25.22 [6.44–66.38] | 32.31 [10.95–44.94] |
| 1M LagLead Middle | 6.18 [5.24–6.48] | 6.48 [6.16–6.62] | 35.59 [17.56–48.06] | 21.08 [9.83–75.66] |
| 1M LagLead End | 4.03 [3.88–4.45] | 4.01 [3.75–4.62] | 21.78 [4.57–41.86] | 17.29 [4.93–34.85] |
| 1M TopN Front | 5.54 [5.23–5.90] | 6.01 [5.62–6.20] | 21.21 [12.04–40.33] | 31.27 [11.70–55.79] |
| 1M TopN Middle | 2.20 [2.03–2.29] | 2.68 [2.58–2.87] | 4.53 [2.87–10.08] | 8.13 [6.84–19.95] |
| 1M TopN End | 2.33 [2.12–2.48] | 2.44 [2.35–2.52] | 3.85 [2.05–5.92] | 4.96 [3.71–16.00] |

| Case | Old B | New B | Old allocations | New allocations |
|---|---:|---:|---:|---:|
| 10k LagLead Front | 1,016 [1,016–1,017] | 905 [904–905] | 23 | 23 |
| 10k LagLead Middle | 1,352 [1,352–1,353] | 1,240 | 28 | 28 |
| 10k LagLead End | 1,032 | 920 | 23 | 23 |
| 10k TopN Front | 2,408 | 2,280 | 56 | 56 |
| 10k TopN Middle | 120 | 88 | 2 | 2 |
| 10k TopN End | 120 | 88 | 2 | 2 |
| 1M LagLead Front | 1,448 | 1,048 | 25 | 23 |
| 1M LagLead Middle | 1,536 | 1,424 | 28 | 28 |
| 1M LagLead End | 1,184 | 1,072 | 23 | 23 |
| 1M TopN Front | 2,520 | 2,376 | 56 | 56 |
| 1M TopN Middle | 120 | 88 | 2 | 2 |
| 1M TopN End | 120 | 88 | 2 | 2 |

## Choosing a block size

I also alternated 32 and 512 runs per leaf with the same benchmarks
for edits and the DenseRank load, using Go source overlays to set
`orderBlock`. Load averages ranged from 27.8 to 37.9. The 128 figures
come from the main series after adding small-append packing. Compare
the outer sizes directly. The middle size is a separate measurement.
I chose 128 to keep the load within 2% of the largest block's bytes
and allocation count while limiting how many runs an edit can move.
The smaller size used less CPU on the 1M middle top-N edit.

DenseRank load times in ms, middle edits at 1M in µs.

| Case | Runs | CPU | Wall | B | Allocations |
|---|---:|---:|---:|---:|---:|
| DenseRank load | 32 | 815.9 [769.9–820.3] | 1,116.5 [417.1–1,809.3] | 99,485,992 [99,485,768–99,496,632] | 1,143,194 [1,143,192–1,143,206] |
| DenseRank load | 128 | 713.9 [694.5–803.1] | 1,989.6 [404.3–2,740.9] | 93,830,008 [93,829,880–93,835,216] | 1,071,194 [1,071,193–1,071,199] |
| DenseRank load | 512 | 772.7 [677.6–810.6] | 1,108.7 [313.9–2,083.9] | 92,661,880 [92,661,512–92,661,992] | 1,053,193 [1,053,192–1,053,194] |
| Top-N middle | 32 | 2.07 [2.02–2.43] | 2.61 [2.02–18.02] | 88 | 2 |
| Top-N middle | 128 | 2.68 [2.58–2.87] | 8.13 [6.84–19.95] | 88 | 2 |
| Top-N middle | 512 | 2.99 [2.78–3.32] | 9.45 [3.56–14.48] | 88 | 2 |
| Lag/lead middle | 32 | 5.65 [5.54–6.00] | 8.61 [5.73–22.28] | 1,472 | 28 |
| Lag/lead middle | 128 | 6.48 [6.16–6.62] | 21.08 [9.83–75.66] | 1,424 | 28 |
| Lag/lead middle | 512 | 6.32 [5.82–6.92] | 16.76 [6.43–33.70] | 1,376 | 28 |

As before, a delta checkpoint writes the whole touched partition.
Deleting runs can leave sparse blocks until they empty or the next
restore rebuilds the index. A top-N change can still affect all winners.

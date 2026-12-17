# The slower recompute, fixed

Roadmap item: M3 (the speed targets). This follows the
[target measurements](2026-12-17-target-measurements.md), which found that
`a1c206e` made a recompute 1.8 times slower. It reports a change and its
results, and closes no milestone.

## In short

- A recompute after an edit takes **449 ms instead of 811 ms** in the suite,
  and 445 ms instead of 810 ms in a process of its own. The target is 500 ms.
- It also takes less memory: the peak resident set of the process fell from
  559 to 488 MiB.
- No other step shows a measurable difference in time.

## The cause

After a recompute, each table is compared with its new contents. The
comparison held the rows of both sides until all of them were there, and only
then cancelled the equal ones. Each table may hold a share of the node's
memory bound: at `GOMEMLIMIT=3GiB`, with five tables, about 154 MiB. The two
sides of the silver table together are over that, so nearly every row of both
was written to temporary files and read back, to find that most were equal.

## The change

- Only the new contents are held, with an index. The stored rows are read past
  them, and an equal row lowers a weight. What is held is the new contents and
  the difference.
- When that is over the share, only as many of the 16 parts as necessary go
  to files. Before, all of them did.

Rows are compared whole, never by a hash alone. The share of each table, the
order of the commit, and what is synced are as they were. The code is in
`table/merge.go` and `table/rowindex.go`.

## Results

Base `12754f1`, candidate `83bbb88`. 1M page views, five alternating trials a
side, `GOMAXPROCS=8`, `GOMEMLIMIT=3GiB`. Medians and [ranges].

| Step | Measured by | Base | Candidate |
| --- | --- | ---: | ---: |
| Recompute, ms | suite | 811 [804–870] | 449 [442–458] |
| | own process | 810 [805–811] | 445 [436–464] |
| Recompute, peak resident set, MiB | own process | 559 [540–570] | 488 [447–501] |
| Full load, ms | suite | 547 [545–560] | 550 [527–566] |
| | own process | 552 [546–587] | 552 [543–568] |
| +10k rows, running engine, ms | suite | 24 [22–27] | 23 [22–25] |
| | own process | 24.1 [20.1–26.1] | 25.1 [24.6–25.6] |
| AUTO CDC, ms | suite | 416 [401–423] | 406 [397–455] |
| | own process | 411 [401–427] | 413 [395–429] |
| AUTO CDC, peak heap, MiB | suite | 620 [541–643] | 301 [301–327] |
| | own process | 321 [315–323] | 321 [300–342] |

- Of the recompute, the write stage fell from 446 to 82 ms. The others did not
  change. The step writes 23 objects instead of 71, uses 1.9 s of processor
  time instead of 2.9 s, and allocates 1.2 GiB instead of 2.0 GiB. Compute,
  227 ms, is now the largest stage.
- The AUTO CDC heap in the suite fell because the candidate includes
  `3843007`, which releases the benchmark's own events. This change did
  not cause it: in its own process the figure is the same on both sides.
- +10k rows is still on the line. This change does not touch that path.
- Every check passed, and inputs and tables had the same checksums in all
  trials. No process passed 4 GiB.

The samples are in
[bench/results/2026-12-17-recompute-cost](../../bench/results/2026-12-17-recompute-cost).
The machine and the method are those of the target measurements. The run was on
2026-12-17 from 19:43 to 19:48 UTC, with other builds and tests on hold.

## Still open

- A table whose new contents are over its share still goes through files in
  part. Development runs of 300,000 rows at two cores, with no quiet window,
  show the order of it. With the silver table about 1.2 times its share, the
  medians were 330 ms before `a1c206e`, 539 ms after it and 426 ms now. At
  about 1.8 times, the gain was too small to tell from the noise.
- All tables of the pipeline count when the bound is shared, also those that
  are kept and hold little. A share by need could let larger tables fit, but
  it has to give the same files at any timing.
- The two-core trials at full size, Windows, and a run without a core limit
  were not repeated.

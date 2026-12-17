# Partitions 1, 2, 4 and 8 on one machine, 2026-12-17

Evidence for check 1.5 of the distributed compute plan. **8 partitions are
4.42 times as fast as 1, and 3.38 times with storage. The plan wants the
result to come close to 8 times before phases 2 and 3. This machine does not
show that.**

## How it was measured

- Apple M5, 4 performance and 6 efficiency cores, macOS, go1.27.4.
- 300,000 orders and 50,000 customers in the state, then 6 epochs of 100,000
  changes, one third of them retractions. A join, the sums of each customer,
  and the sums of each region over the join. 16 slots.
- Each trial is a process with `GOMAXPROCS` equal to its partitions and
  `GOMEMLIMIT=768MiB`. 7 trials of each variant without storage, 5 with it,
  and the variants took turns. Numbers are medians, with the range.
- Other builds were held. The load average was still 2.8 before the start.
- All 76 trials made the same tables (checksum `caa93a3cd058958e`). The
  largest resident set was 364 MiB.

```
partitionexec -partitions 1,2,4,8 -trials 7 -fill 300000 -rows 100000 -customers 50000 -regions 2000 -max-rss 1024
partitionexec -partitions 1,2,4,8 -trials 5 -store -fill 300000 -rows 100000 -customers 50000 -regions 2000 -max-rss 1024
```

The measured code is `3b06cdb` in the integration tree: this harness and the
partitions, with the exact SUM and AVG. The binary says that the tree was
modified, because a test file and a local journal were untracked. Neither is
part of the binary. Its SHA-256 is
`cba3261431c3af54fa9315b8d8b4f436adf8f0aa937fbca200aa808614b8062e`.

## Partitions against one partition

| Partitions | ms an epoch | Speedup | ms with storage | Speedup |
|---|---|---|---|---|
| 1 | 92.5 (88.3 to 95.8) | 1.00 | 166.3 (163.5 to 168.1) | 1.00 |
| 2 | 47.2 (46.0 to 48.7) | 1.96 | 94.0 (93.6 to 95.8) | 1.77 |
| 4 | 29.3 (27.5 to 29.8) | 3.15 | 61.6 (60.0 to 67.3) | 2.70 |
| 8 | 20.9 (18.0 to 21.3) | 4.42 | 49.2 (48.7 to 51.2) | 3.38 |

## Partitions against the ordinary graph

The ordinary graph is the pipeline as the engine runs it. It uses its cores
too. This was measured without storage only.

| Cores | Graph, ms an epoch | Partitions, ms an epoch | Partitions are faster by |
|---|---|---|---|
| 1 | 70.0 (67.9 to 71.9) | 92.5 | 0.76 |
| 2 | 41.8 (40.9 to 48.0) | 47.2 | 0.89 |
| 4 | 29.0 (28.3 to 33.4) | 29.3 | 0.99 (the ranges overlap) |
| 8 | 26.9 (26.0 to 28.3) | 20.9 | 1.28 |

So partitions pay only above 4 cores here. 8 partitions are 3.34 times as
fast as the graph on one core.

## What limits it

**Without storage: waiting, then slower operators.** An epoch on 8 partitions
uses 167 core-ms, and on 1 it uses 92. Of the 75 more:

- About 40 are partitions that wait for others at an exchange. The busiest
  partition has 1.14 times the work of an average one over an epoch.
- About 30 are more work for the same rows, most of it in the operators (47
  to 70 core-ms). Up to 4 partitions the work stays the same.

The work grows when there are more partitions than performance cores, so the
slower efficiency cores are the likely reason for it, and for a part of the
waiting. This run does not prove that: memory bandwidth would look the same.

**With storage: saving the state.** On 8 partitions, 27 of the 49 ms are
outside the partitions: 17.4 save the state, 8.2 commit the tables one after
another, and 1.6 read. Saving the state became only 3 times as fast.

**On any number of partitions:** putting deltas in commit order costs 22 to 29
core-ms an epoch. It is the largest part that the ordinary graph does not have.

## What this does not say

- The plan names `bench/cmd/report` and a large join. That command has no
  partitions yet, and this state is small.
- One machine with two kinds of cores. A machine with 8 equal cores would
  show whether the cores are the limit.
- No hot key was measured (`-hot`). A key is never split, so it would limit
  the speedup to what its slot allows.

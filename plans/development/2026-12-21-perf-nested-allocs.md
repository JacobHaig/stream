# Fewer allocations for nested SQL values

Measured 2026-12-22 against `1ba54be9`. The [nested SQL rules](2026-12-21-nested-functions.md)
and ADR-0044 encoding stay the same.

## What changed

- `row.NestedBuilder` writes the existing count and encoded items into one
  allocation. Each result owns its bytes. SQL constructors reuse scratch
  space across calls and clear input references before returning it to a
  pool. A concurrent call gets its own scratch space.
- Indexing and exploding a direct array constructor read its widened
  elements without encoding the array. Even a discarded element can
  raise an error, so evaluation still runs left to right before the index.
- Explode reserves the output batch when the constructor gives the
  cardinality. It reads parent fields once, including new columns under a
  live star. Each output still needs a contiguous row. No retained row
  shares a scratch buffer or a new arena block.

## One million inputs

Five alternating pairs under `bench.lock`, Apple M5, Go 1.27.4,
`GOMAXPROCS=8 GOMEMLIMIT=3GiB`, load averages 47.6–51.4. All ten runs
passed. The tables give medians [minimum–maximum].

| Query | Base allocs/op | Head allocs/op |
| --- | ---: | ---: |
| Construct | 23,929,687 [23,929,679–23,929,702] | 4,000,510 [4,000,499–4,000,630] |
| ElementAt | 7,000,157 [7,000,151–7,000,169] | 1,000,153 [1,000,152–1,000,161] |
| Explode | 10,000,185 [10,000,179–10,000,193] | 4,000,144 [4,000,143–4,000,145] |

| Query | Base B/op | Head B/op |
| --- | ---: | ---: |
| Construct | 808,007,168 [808,005,296–808,012,856] | 185,443,776 [185,441,640–185,454,304] |
| ElementAt | 210,953,320 [209,901,736–211,999,000] | 67,878,008 [66,829,368–68,927,576] |
| Explode | 592,337,544 [590,245,856–592,338,840] | 243,559,208 [241,461,448–245,656,200] |

| Query | Base process CPU ms | Head process CPU ms | Reduction |
| --- | ---: | ---: | ---: |
| Construct | 2589 [2562–2630] | 1757 [1618–1840] | 32% |
| ElementAt | 975 [927–1033] | 556 [551–575] | 43% |
| Explode | 1969 [1965–1989] | 1384 [1371–1482] | 30% |

Wall time under load, not a claim. All three ranges overlap.

| Query | Base process ms | Head process ms |
| --- | ---: | ---: |
| Construct | 2684 [2148–10277] | 2217 [2058–13725] |
| ElementAt | 1348 [841–1997] | 976 [692–2389] |
| Explode | 4818 [3673–6302] | 2613 [2286–6589] |

I built each side with `go test -c ./internal/sql/bind`. Each side of
`bench/ab.py` used a wrapper that ran each query in its own process with
`-test.run=^$ -test.bench='^BenchmarkOperators$/^Construct$/^1000000$' -test.benchtime=1x -test.benchmem`,
substituting ElementAt and Explode in turn. The wrapper reported elapsed
time and the change in child user plus system time from `getrusage`.
Process times include input setup. Allocation and byte counts cover
graph execution only. Construct still writes three values and a projected
row per input. ElementAt writes the projection and may need scratch
storage beyond eight elements. The lateral query writes two expanded
rows and projects each of them again.

## Checks

`TestNestedBuilderEncoding` compares flat and nested bytes with fixtures
from the base. A separate byte comparison matched at string sizes 0, 1,
127, 128, 255, 256, 65535 and 65536. `TestNestedBuilderAllocations` checks
the three warmed constructors. `TestDirectArrayAccess` checks widening,
bounds, NULLs and errors. `TestDirectArrayExplode` checks positions,
weights, retractions and a new column after a live star.

The focused race run passed, including the unchanged
`TestNestedMatchesRecompute`, `TestLateralMatchesRecompute`,
`TestACIDCrashMatrix/nested`, Delta Parquet readback and
`TestNestedCopySurvivesACrashAtEveryWrite`.

After correcting a short parameter name, `make check` passed, including
the browser checks and the full race suite.

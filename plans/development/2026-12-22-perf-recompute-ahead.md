# Recompute: read the next piece while computing one

Roadmap item: M3 (the speed targets). This follows the
[quiet Mac rerun](2026-12-22-perf-final.md), where recompute missed 500 ms.

## In short

- A recompute allocates **1.01 GiB instead of 1.15 GiB** in every run.
- **No speedup is claimed.** On the quietest run the median fell from 462 to
  437 ms, but the ranges overlap and the difference is under 10%.
- With Low Power Mode off, recompute alone meets 500 ms with and without
  this change. In the suite `main` took 516 ms.

## The change

- The next piece of an input is read while the graph computes on the one
  before it. A recompute could already hold two pieces of an input. Closing
  the reader waits for the piece under way, so nothing reads staged files
  that are being thrown away.
- The row batches of a data file are used again. The consumers already
  copied the rows out, and `eachRowBlock` now says that they must.
- A chunk of stored rows is sized once, from the row counts of the files,
  instead of growing.

Pieces keep their order, so the output does not change.

## Results

M5 Mac on AC power, Low Power Mode off, 1M rows, `GOMAXPROCS=8`,
`GOMEMLIMIT=3GiB`. Medians and [ranges].

`main` at `bf451d23` against the release candidate `0dea015`, suite, five
alternating pairs, load average 3.3 to 5.9:

| Step | Target | Candidate | `main` |
| --- | ---: | ---: | ---: |
| Full load, Go, ms | 600 | 620 [589–643] | 523 [485–562] |
| Full load, SQL, ms | 600 | 633 [622–671] | 515 [495–526] |
| +10k rows, running engine, ms | 25 | 25 [24–49] | 24 [24–24] |
| Recompute, ms | 500 | 478 [463–508] | 516 [479–574] |
| AUTO CDC peak heap, MiB | 500 | 320.6 [299.0–336.9] | 321.8 [320.5–333.9] |

This change against `main`, each step in its own process, seven alternating
pairs, load average 3.2 to 5.7:

| Step | `main` | Change |
| --- | ---: | ---: |
| Recompute, ms | 462.4 [460.8–529.1] | 436.9 [424.5–469.1] |
| Recompute, peak resident set, MiB | 461.0 [448.9–489.9] | 479.9 [467.5–503.1] |
| Full load, ms | 522.5 [505.7–554.4] | 527.1 [508.9–578.3] |
| +10k rows, running engine, ms | 24.8 [21.6–25.4] | 24.6 [23.6–25.6] |

All checksums matched. Three other comparisons ran while other work loaded
the machine (load average up to 43) and showed no measurable difference.

## Still open

- Recompute in the suite needs a quiet rerun against 500 ms.
- Mapping fresh heap memory (`madvise`) was the largest single cost in the
  recompute profile, at 17% of the samples.

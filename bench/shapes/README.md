# Shape matrix

The same rows, arranged differently. A hundred thousand rows can arrive as
one file, as a hundred files, as a hundred thousand files, as one full
load, or as one epoch each. Those are not the same work, and this says how
they differ and why.

```sh
make shapes                                     # 100k rows, nothing on disk
go run ./bench/cmd/shapes -rows 1000000 -runs 5
go run ./bench/cmd/shapes -shapes "full load,100 epochs" -runs 5
go run ./bench/cmd/shapes -store disk -source disk -keep
go run ./bench/cmd/shapes -store disk -source disk -partition 100   # a folder per 100 files
go run ./bench/cmd/shapes -source s3            # list and read over HTTP, from a fake server
go run ./bench/cmd/shapes -json out.json        # to diff between commits
```

Nothing is stored. The input is a bucket whose files do not exist: it makes
a file's bytes from the seed and the file's index when something reads them,
and the same seed and index always give the same bytes, so a re-read gives
the same rows and the source's size and ETag check passes. The tables and
the checkpoints are in memory unless `-store disk`, and peak disk is
reported either way so the disk cost is visible rather than hidden.

A run with `-partition` writes its folders as it goes. The source does not
vouch for a folder changed in the last two seconds, so a short run never
skips a finished one. `BenchmarkPlanOneNewFile` in `source/files` starts
from a history that has settled, and is the one to compare listings with.

Each shape prints a checksum of the table it built. They must not change
with `GOMAXPROCS`, and the full-load shape and the hundred-epoch shape over
the same files must agree with each other.

## Findings

2026-12-10, go1.27.5, Windows, 24 cores, 100,000 rows of 128 bytes as JSON
Lines, tables and checkpoints in memory, 5 runs a shape (median, range).

| shape | wall ms | rows/s | B/row | objects/row |
| --- | ---: | ---: | ---: | ---: |
| 100 files x 1k rows, 1 epoch | 25.6 [24.1–26.8] | 3,912,531 | 729 | 1 |
| 1k files, 1 epoch (full load) | 29.5 [28.8–31.2] | 3,388,900 | 1,333 | 2 |
| 1 file x 100k rows, 1 epoch | 48.1 [46.8–56.1] | 2,077,288 | 790 | 1 |
| 10k files x 10 rows, 1 epoch | 110.3 [100.2–118.6] | 906,772 | 7,673 | 6 |
| 1k files, 100 epochs | 191.5 [184.8–193.2] | 522,201 | 2,408 | 9 |
| 100k files x 1 row, 1 epoch | 576.3 [571.2–579.9] | 173,524 | 71,318 | 49 |
| 1 row per epoch | 12,297,580 (extrapolated) | 8 | 345,800 | 1,561 |

All seven built the same table on one core and on 24. The full load and the
hundred epochs over the same thousand files have the same checksum,
`22a203f21744322d`: the same answer for 6.5 times the time.

### One big file is not the fastest shape

A hundred files of a thousand rows beat one file of a hundred thousand by
1.9x. The source decodes files speculatively in parallel, and the report
shows it: decoding is 528% of wall time for the hundred files, so five
cores' worth overlapped. One file cannot be split, so it decodes on one
core and the rest of the machine waits. The fitted model is 41% wrong about
this shape for exactly that reason, which is why the command prints how far
off the fit is instead of only the three coefficients.

### The fixed cost of an epoch is a thousand files

Over the six measured shapes, `time = a*files + b*rows + c*epochs` fits
with R² 0.977 at

    a      5.91 us a file
    b     0.266 us a row
    c  1589.36 us an epoch

An epoch costs as much as 269 files or 5,975 rows. That is the number to
reach for when a pipeline is slower than its row count says it should be.

### Small files and small epochs both end at the offset

The source's own split (listing, fetching, decoding, offset) says where
each shape goes:

| shape | list | fetch | decode | offset |
| --- | ---: | ---: | ---: | ---: |
| 1 file x 100k rows | 0.0% | 7.5% | 92.5% | 0.0% |
| 100k files x 1 row, 1 epoch | 1.0% | 7.5% | 87.2% | 4.2% |
| 1k files, 100 epochs | 11.0% | 9.8% | 37.5% | 41.6% |
| 1 row per epoch | 2.9% | 0.0% | 4.7% | 92.5% |

Many files in *one* epoch is a decoding cost, and it is paid per file: 100k
files of one row allocate 71,318 bytes and 49 objects a file, the same per
file as 10k files of ten rows. The work does not grow with the rows, it
grows with the files.

These figures predate the watermark. At the time, a `Rows` source
kept its offset as JSON holding every file it had processed and
rewrote the whole thing every epoch. A thousand files over a hundred
epochs write 21.9 MiB of offset; one row per epoch writes 4.75 GiB of it,
92.5% of the source's time. The cost per epoch rises as the offset grows —
over 200 sampled epochs it went from 0.24 to 0.56 ms — so the quoted 8
rows/s is a lower bound and the real figure is worse. Listing is the same
shape of problem: 200 epochs over 100k files visited 20.1M directory
entries.

The current source keeps a watermark and recent entries in the offset,
with the older read set beside the checkpoint. On local storage it can
skip unchanged partition folders between full checks. A flat folder or
a source without reliable change tokens still needs a full listing.
Use `BenchmarkPlanOneNewFile` to measure this part of planning separately.

### What to do with a slow shape

Read the source's four columns, not the engine's five steps. A `Rows`
source does most of its work inside `Latest`, which the engine counts as
planning, so "plan" holds the cost of listing, fetching and decoding and
tells you nothing about which of them it was.

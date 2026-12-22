# Encode table rows with one dictionary per worker

Measured on 2026-12-22 against `b2f7c43e`, the starting point of the
[performance baseline](2026-12-22-perf-baseline.md). The goal is to
reduce the CPU and allocations of the 1M-row full load while keeping
every version 2 byte and all write and recovery rules.

## What cost most

I profiled the Go load with `bench/cmd/report -profile load -cpuprofile
cpu -memprofile mem` and read the CPU and allocation profiles with
`go tool pprof` (subtracting `mem.base` for allocations). Of 5.41 s
sampled, 830 ms went to encoding. Text coding took 470 ms, including
390 ms in map lookup and insertion. Transposing the rows took 170 ms
and checking them against the schema took another 100 ms. The writer
uses column coding without a separate compression pass.

The allocation profile attributed about 111 MiB to encoding, including
52 MiB to text coding and 22 MiB to loading columns. The large costs
were growing buffers and dictionaries. The pooled block encoder already
avoids allocating an object per row in this workload.

## Changes

- `row/row.go` exposes the stored kind tags through `Row.Kinds`.
  `table/rows.go` checks the same schema rules without decoding payloads.
- `table/internal/rowblock/encode.go` shares a linear-probing index,
  dictionary and encoded indices across text columns. Each value gets
  one lookup. Collisions compare the whole string. Only first occurrence
  determines the dictionary order. Plain coding still wins ties.
  Integer and text columns without nulls skip compaction.
- `table/internal/rowblock/file.go` writes directly into the output
  buffer, reserving space for the length and closing the gap in place.
  `table/rowsfile.go` reserves space for the kept changes once per part.
  Block boundaries, ordering, sync and commit paths are unchanged.

## Measurement

Apple M5, Go 1.27.4 darwin/arm64, `GOMAXPROCS=8 GOMEMLIMIT=3GiB`.
Each series used `bench/ab.py --keep DIR BASE HEAD 5` under `bench.lock`.
Numbers are medians [minimum–maximum] per million rows. CPU is process
user plus system time from getrusage. Wall time is **under load, not a claim**.

For the full loads, a temporary driver generated `bench.Full` with
`bench.NewLake`, then ran Go and SQL in that order with fresh targets,
`bench.FullDef` and `bench.Run` around `bench.RunOnce`. It printed the
unrounded measures and checked `CheckGold` after each load. For the
encoder alone, a second driver decoded the two raw page view files from
the baseline bronze load before measurement, then ran `AppendFile` with
one fresh encoder and preallocated destinations. It measured allocations
by subtracting runtime memory counters and compared both files byte for byte.

| Full load | Base | Changed |
| --- | ---: | ---: |
| Go CPU ms | 6728 [6505–6907] | 6396 [6253–6613] |
| Go allocations | 6,196,088 [6,186,775–6,196,239] | 6,183,766 [6,182,444–6,192,740] |
| Go bytes | 1,004,452,520 [984,979,648–1,019,539,408] | 996,934,816 [972,235,096–1,001,579,176] |
| Go wall ms | 14497 [6747–17386] | 16294 [6258–19541] |
| SQL CPU ms | 6746 [6278–6811] | 6655 [6374–6990] |
| SQL allocations | 6,195,935 [6,194,519–6,196,356] | 6,191,761 [6,183,339–6,193,587] |
| SQL bytes | 999,603,600 [976,214,640–1,004,055,048] | 995,454,960 [975,762,064–1,005,858,936] |
| SQL wall ms | 13359 [6943–14307] | 16942 [7159–21121] |

All 20 loads passed the generator checks. Each wrote nine files with the
same combined SHA-256, computed over the concatenated sorted lowercase
hex SHA-256 values of the `.srb` files, ignoring random file names:
`ed17a641c1621ba947234226665fd2041d041126f63fe2dbbf5c1d2fef887341`.

| Encode 1M raw rows | Base | Changed |
| --- | ---: | ---: |
| CPU ms | 646 [642–713] | 515 [506–544] |
| Allocations | 266 [266–266] | 43 [43–43] |
| Bytes | 5,237,752 [5,237,752–5,237,752] | 1,357,344 [1,357,344–1,357,344] |
| Wall ms | 6580 [4753–9009] | 4190 [3259–5240] |

Both raw files matched byte for byte in all ten trials. Encoding alone
used 20% less median CPU and made 223 fewer allocations. The full SQL
load also made fewer allocations in every changed run than in any base
run. The other full-load ranges overlap. The median CPU reductions of
4.9% for Go and 1.3% for SQL need confirmation on a quiet machine.
JSON reading and work outside the table writer still account for most
of the load. These runs do not establish a wall-time improvement.

## Checks

`TestRowKinds` in `row/row_test.go` compares tags with decoded values
at all three offset widths. `TestTextCoding` in
`table/internal/rowblock/encode_test.go` checks late repeats, a two-byte
dictionary index, first occurrence order and a size tie.

`go test -race -timeout 40m ./row ./table/...` passed, including
`TestRowsBodyIsTheSequentialEncoding`, `TestMaintenanceCrashMatrix` and
`TestCrashAfterDataFileBeforeLog`. `make replay-medium` matched the
golden file for all seven tables after 104 batches and 567,378 rows.
`make check` passed, including the browser checks and the full race suite.

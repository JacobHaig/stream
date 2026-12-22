# Reading JSON rows on the full load

**2026-12-21.** Compare with `b2f7c43e` on the 1M-row load. Keep the
same rows, schema changes and errors, including their line numbers.

## Where the work goes

`source/files/rows.go` opens `format.JSONRows` once per file or piece.
It already sizes the row slice by counting newlines. The reader in
`format/rows_json.go` resolves repeated field names by position and
sets the values directly on `row.Builder` in `row/builder.go`. There is
no map or reflection per row.

In a Go load profile on the base, JSON reading took 1.12 s of 6.50 s
sampled. Building the result took 310 ms, jsontext.ReadValue 290 ms
and compacting nested values 90 ms. Across the process, runtime.sysUsed
took 1.70 s. Filtering the allocation profile to JSON rows attributed
1.11 million objects and 149.52 MiB to row.newEncoder. The load
includes the schema sample as well as the million input rows.

## Change

The JSON reader now saves the quoted field names that jsontext validated.
On a compact line it matches each name and the punctuation in place.
It handles plain ASCII strings, short unsigned integers and nulls directly.
It lets jsontext validate a shallow object or array without whitespace
and stores that text as is. A mismatch at any point resets the builder
and gives the original line to the full decoder. Only that decoder can
evolve the schema, rescue fields or report an error.

The reader builds rows in a private `row.Arena` from `row/arena.go`.
Rows stay immutable and independent of the input buffer. Keeping one
small row can retain up to 16 KiB of neighbours. Use `Row.Clone` for
a sparse long-lived selection. Large rows still allocate separately.

## Tests

`format/rows_json_test.go` compares a reader that knows the field order
with a fresh reader at the same schema and line number. It checks the row,
schema, changes and error text. `format/alloc_test.go` measures the
allocation slope from 2,000 to 8,000 rows. The arena gave 0.012 allocations
per narrow row, 0.050 per wide row, 0.005 with shuffled fields and 1.000
for strings too large for the arena.

The race tests for `./format` and `./source/files` passed, including
6,809 executions of the new fuzz comparison in a separate run.
`make replay-medium` matched the golden file.

The first `make check` hit the engine package's 40-minute timeout
during `TestNewDataOnlyAfterAHalfCommittedRecompute`. Every other
package passed. The whole engine package passed in isolation with
`go test -race -timeout 40m ./engine` (1,805 s). The second
`make check` passed, reusing that result.

## Isolated Go load

Five alternating pairs under `bench.lock`, Go 1.27.4 darwin/arm64,
`GOMAXPROCS=8 GOMEMLIMIT=3GiB`. Medians [min–max] per 1M-row load.
Wall times are under load, not a claim.

| Metric | Base | Change |
| --- | ---: | ---: |
| Process CPU ms | 6,363 [6,223–6,565] | 5,246 [5,008–5,291] |
| Allocations | 6,194,546 [6,186,998–6,194,928] | 5,114,773 [5,106,405–5,116,464] |
| Bytes | 1,000,626,736 [987,748,104–1,025,493,272] | 1,007,467,512 [982,879,288–1,070,848,088] |
| Wall ms | 7,806 [5,672–15,047] | 7,150 [4,374–11,111] |

Median process CPU fell 17.6% and allocations fell 17.4%. Bytes
overlap. Sharing the allocation still requires storage for each row.

I used a scratch copy of `bench/cmd/targets` that also prints
`Measure.AllocObjects` and `Measure.AllocBytes`. CPU is user plus system
from getrusage. For the separate profile I wrapped the load in pprof
and wrote the allocs profile after GC. Each timed `-do load` used a
fresh copy of the same `-do make` input and empty output directories.
After timing, `-do sum` checked the result against the generator.
All ten runs matched the profiled base on row counts and checksums
for all five tables.

## Full suite

Five alternating pairs under the same lock and settings, using
`python3 -I bench/ab.py --keep suite BASE HEAD 5 -size full -save records`.
All checks passed in all ten reports. The recorded load averages ranged
from 46 to 242. Medians [min–max] from the saved samples follow.
Wall times are under load, not a claim.

| Metric | Base | Change |
| --- | ---: | ---: |
| Go CPU ms | 6,295 [6,058–6,526] | 4,962 [4,700–5,486] |
| Go allocations | 6,192,945 [6,185,647–6,194,376] | 5,112,720 [5,103,906–5,112,921] |
| Go bytes | 979,370,496 [923,479,888–1,025,127,112] | 1,003,849,400 [1,000,011,568–1,018,676,016] |
| Go wall ms | 3,715 [2,607–9,346] | 3,553 [2,383–10,960] |
| SQL CPU ms | 6,190 [5,899–6,405] | 4,885 [4,730–5,840] |
| SQL allocations | 6,192,105 [6,186,451–6,195,071] | 5,114,383 [5,113,615–5,115,127] |
| SQL bytes | 988,430,024 [974,594,200–996,004,904] | 996,965,936 [989,057,240–1,012,729,832] |
| SQL wall ms | 4,086 [2,662–9,974] | 3,825 [2,431–12,681] |

Both loads used about 21% less median process CPU. Wall ranges overlap
and the 600 ms target needs a quiet machine. Every row still needs a
copy into immutable storage. Lines that change shape late can pay for
a partial scan before the full decode.

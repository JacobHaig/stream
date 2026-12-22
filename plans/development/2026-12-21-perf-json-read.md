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

## Follow-up on rows that outlive an epoch

The [earlier arena work](2026-12-17-key-encoding.md) protects computed
keys. An operator can also keep an input row, a key that is the whole
row or a string sliced out of it. On `ebc91461`, retaining just one
row from each of 160 JSON files of 1,000 rows grew the live heap by
2,671 KiB in DISTINCT and 2,843 KiB across the combined graph. The
preview test also failed on that commit.

Both the file source and the lazy read_files wrapper now report
`SharesRows`. Graph construction follows this property through filters,
unions, plain tables and projections. An expression projection that
always builds fresh rows ends it. A simple projection can return its
input unchanged. At the first stateful operator on each branch,
`RowNode.Step` gives the operator an independent copy of each row
from a shared input. This covers DISTINCT, join and lookup indexes,
aggregates including grouped time windows, top-one, top-N, lag/lead
and AUTO CDC history and merge stages, including stored events. Copying at entry
also covers keys and values extracted inside the operator. It costs
a batch slice and one copy per incoming row on that edge, including
rows the operator ultimately discards. Custom source wrappers need
to forward `SharesRows` if they forward rows from an arena.

In a first version plain SCD1 copied the whole input too. With JSON
events one of five runs reached 551.7 MiB. Now `scd1.finishShard`
copies only the final winning event of each changed key once all
chunks have been applied, including a winning tombstone. The shard
already owns its keys. `TestSCD1CopiesOnlyWinners` covers late,
superseded and delete events with an output projection.

Expectations and admission leave their quarantined rows on the table
until the next step. The table now clones those rows. Auditor holds
are epoch-local, flushed per piece or encoded into fresh quarantine
rows before commit. Previews copy the requested prefix out of the
arena and never append the unused file tail.

`TestSparseJSONState` reads one file per epoch and measures after two
collections with the graph still live. DISTINCT held 109 KiB in the
combined test run. The same 160 rows sent through a streaming table to
DISTINCT, a self-join, MIN, both CDC modes, top-one, top-two, lag/lead
and quarantine held 305 KiB including the saved quarantines.
`TestJSONPreviewDropsUnusedRows` checks the clipped spans and unused
slice capacity when the second file exceeds the preview limit.

### Measurements after the retention fix

Five alternating rounds under `bench.lock`, in the column order below,
with the same Go settings. Scratch builds of `bench/cmd/targets` used
Go overlays of the changed files for the two earlier revisions. Each
step ran in a fresh process on its own copy of the generated input.
The standard CDC target reads CSV. For the JSON variant I converted
the same ten CSV files to JSON Lines with numeric id and sequence,
kept the order and changed the reader to JSON. Both cover 1M users
and 1.52M events. The load steps call GoPipeline and SQLPipeline
respectively on 1M page views. Medians [min–max] follow. Wall times
are under load, not a claim.

| Metric | Base b2f7c43e | First JSON change ebc91461 | With retention fix |
| --- | ---: | ---: | ---: |
| CSV CDC peak MiB | 321.8 [301.4–328.3] | 321.2 [318.2–329.0] | 322.4 [320.5–330.1] |
| JSON CDC peak MiB | 405.2 [346.0–452.3] | 388.7 [371.1–430.6] | 419.9 [343.8–424.8] |
| CSV CDC CPU ms | 3,802 [3,530–3,847] | 3,584 [3,382–3,751] | 3,676 [3,500–3,797] |
| JSON CDC CPU ms | 4,587 [4,541–4,796] | 2,767 [2,633–2,952] | 2,855 [2,763–2,921] |
| Go CPU ms | 6,318 [6,183–6,746] | 5,281 [5,098–5,526] | 5,166 [5,072–5,250] |
| SQL CPU ms | 6,296 [6,014–6,391] | 5,230 [4,994–5,322] | 5,117 [5,091–5,200] |
| Go allocations | 6,194,409 [6,186,604–6,196,230] | 5,113,941 [5,105,710–5,115,275] | 5,114,179 [5,106,581–5,114,617] |
| SQL allocations | 6,197,430 [6,197,003–6,197,835] | 5,115,833 [5,108,671–5,117,706] | 5,108,224 [5,107,774–5,115,523] |
| CSV CDC wall ms | 9,076 [5,557–10,685] | 6,916 [5,784–7,226] | 7,839 [5,849–10,480] |
| JSON CDC wall ms | 2,657 [2,505–3,189] | 1,912 [1,685–2,796] | 1,649 [1,367–7,584] |
| Go wall ms | 7,297 [5,714–14,931] | 6,862 [5,253–8,813] | 6,889 [4,382–8,094] |
| SQL wall ms | 3,471 [2,367–6,978] | 2,941 [2,357–4,092] | 3,483 [2,434–4,512] |

Every final CDC peak was below 500 MiB. The heap ranges overlap,
as do the CPU ranges before and after the retention fix. Compared
with the original base the final load used 18% less median CPU on
Go and 19% less on SQL. The CDC target is a sampled peak for this
input, not a general bound on memory.

After timing, all 60 results passed the generator and checksum
comparisons. Both CDC inputs gave the same 980,000 surviving users
(checksum `352853cce2303bc1`). The Go and SQL loads agreed on all
five tables. Medium replay matched the golden file again.

On the final revision the first `make check` timed out after 40 minutes
in the engine package during `TestNeverHeldCrashMatrix`. All other
packages passed. With `GOMAXPROCS=4` the isolated engine race suite
passed in 1,607 s and the subsequent `make check` passed.

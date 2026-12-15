# The spine prototype

This is prototype **P1** of
[the distributed compute plan](../../plans/development/2026-12-09-distributed-compute-plan.md),
§5. It answers one question: does the phase 0 design hold — sorted
immutable runs of `(key group, key, row, weight)`, merged as Z-set
addition, with the runs serving as the checkpoint?

It is standalone. Nothing in `engine` or `internal/dataflow` imports it,
and it imports nothing of theirs. Wiring it into an operator is prototype
P4, not this.

Standard library only, no compression module (ADR-0015 is not signed off
for one), no C.

## What it does

- `Add` buffers a change. The write buffer is a byte arena plus a slice of
  `(offset, weight)` records, so a buffer of millions of changes costs the
  collector two slice headers.
- Passing the memory budget sorts the buffer, adds the weights of equal
  triples, drops the zeros, and writes one sorted immutable run.
- A level holding `Fanout` runs is merged into one run of the next level.
  Merging is Z-set addition, so a compaction never changes what the spine
  holds.
- `Get` sums a key's rows over the buffer and every run. It finds the
  buffer's rows through a hash chain over `(key group, key)`, kept in a
  bucket table of plain integers and a link in padding each record was
  already paying for, so the buffer still holds no pointer. `Scan(lo, hi)`
  merges the buffer and the runs over a range of key groups.
- `Checkpoint(epoch)` syncs the runs, then writes the manifest naming
  them. The runs **are** the checkpoint; nothing is copied.
- `Open` reads the newest manifest that is intact and whose runs are all
  present, so a crash leaves the last completed epoch.

Run and manifest formats are documented at the top of `run.go` and
`manifest.go`.

## Three things worth knowing before building phase 0

1. **A point lookup cannot stop early.** In an LSM the newest run that
   holds a key wins. In a Z-set every run's weight counts, so `Get` reads
   every run that can hold the key. Reading "each level newest first", as
   the plan's read path puts it, is not wrong but the order buys nothing.
   What does buy something is the per-run Bloom filter (`bloom.go`): a
   lookup skips a run whose filter says the key is absent, so it probes
   the runs that hold the key and under 1% of the rest. The filters are
   held inside the block cache's budget, at most half of it.
2. **Sorting the write buffer is the write path's largest cost** in the
   measurements so far, larger than encoding, writing and fsyncing a run.
   The comparator decodes two varint-prefixed triples per comparison.
   Keep it off the read path. A bulk load sorts the buffer once and then
   reads; an operator reads and writes the same buffer all through an
   epoch, so a lookup that sorted first would sort once a row and cost the
   square of the buffer. Sorting a buffer this operator fills takes a join
   of three million rows from 0.12 seconds to 31.9 (E1, 2026-12-12).
3. **A range read must bound its read-ahead.** A scan of one key group out
   of a large run that allocates and fills a megabyte of read-ahead is no
   longer proportional to the group. `openScan` sizes the buffer from the
   block index.

## Running it

Tests, including a crash test that kills twenty real processes at random
points and reopens each spine:

    make spine-test
    go test -race -count=1 ./internal/spine/...

Measurements, all from one command:

    make spine-bench                     # small, seconds
    make spine-bench-full                # P1 correctness and throughput, 50M changes
    make spine-bench-state-over-memory   # P1 memory, latency and GC, state 32x the budget

`go run ./internal/spine/cmd/spinebench -h` lists every flag. The two full
runs are separate because the correctness run holds an in-process oracle,
which would be counted in the resident set the memory check is about;
`-verify=false` leaves it out.

`-gomemlimit auto` derives the runtime memory limit from the spine's own
budget, as a worker would: `spine.Options.Footprint` plus the resident set
the process already held plus the collector's room above both. The memory
run uses it, and the ceiling it is judged against comes from the same
`Footprint` call, so the limit and the ceiling cannot drift apart. Pass a
size instead to set the limit by hand. `GODEBUG=gctrace=1` prints the
collector's own trace next to the harness's figures.

The harness generates its changes in this process from `-seed`, so it
reads no input file, and it removes the spine directory when it ends, on
success, on an error and on Ctrl-C. Pass `-keep` to keep it. The report
says what the run held on disk at its peak and what is left after it.

## Why the memory run shrinks the budget instead of growing the data

The plan's memory, latency and GC checks name a 20 GiB spine. The size is
not what they test. What they test is a spine larger than the memory the
process may use, and the same thing is proved by making the budget small:
`make spine-bench-state-over-memory` puts 2.04 GiB of state behind a
64 MiB write buffer, a ratio of 32, against the 4 the plan's check 0.1
asks for. It runs in about three minutes and leaves nothing, where the
20 GiB target needed about 50 GB of disk and left it.

It still wants disk while it runs. The state is 2.04 GiB, but writing it
costs 3.10x in write amplification, and a compaction holds the old runs
and the merged run at once, so the measured peak is 20.87 GiB with 5.70
GiB left at the end, all of it removed when the run ends. Keep 25 GB
free.

## What the ratio run measured

2026-12-11, go1.27.5, Windows, 24 cores, five runs on a machine held for
the series, medians with the range across the five:

| | median | range | the plan asks for |
| --- | ---: | ---: | --- |
| state against the write buffer | 32.6x | — | 4x or more |
| state against buffer plus cache | 21.7x | — | — |
| peak resident set | 129.59 MiB | 106.45 .. 131.24 | within the budget |
| against its ceiling | **1.20x** | 0.98 .. 1.21 | under 1.25x, 5 of 5 |
| GC CPU share | 0.28% | 0.21 .. 0.52 | under 15% |
| GC cycles | 199 | 192 .. 209 | — |
| GC pause p99 | 0.655 ms | 0.524 .. 0.655 | — |
| cold lookup p50 / p99 | 20.8 / 69.7 us | — | — |
| load | 281,886 changes/s | 254,009 .. 297,622 | — |

The ceiling is 108.36 MiB: the resident set the process already held
(6.66 MiB), everything the spine may hold (`Options.Footprint`, 98.88
MiB), and the one batch of changes the harness holds beside it (2.83
MiB). `GOMEMLIMIT` is derived from the same `Footprint` call, so the
limit the run sets and the ceiling it is judged against cannot drift
apart.

Two of the numbers above replace numbers that were wrong rather than
merely older.

The **GC share** was 0.14%, divided by `/cpu/classes/total`, which is the
CPU the process could have used: 24 cores for the whole wall clock,
idle cores included. The spine's write path is one goroutine, so that
divisor was mostly idle and scaled the answer down by about the core
count, and it would have moved with the size of the machine, against
rule 10. Against the CPU the process actually spent the same shape of run
reads 0.28%. Still a thirtieth of the fail condition, so the conclusion
holds; the number did not.

The **ceiling** was 105.26 MiB and left out the read-ahead of a scan or a
merge entirely, so it understated what the spine was allowed to hold
while the code was free to hold one scan buffer per run. The ceiling
above counts it, and the code is bounded to match.

The limiting cost of the load is merging runs, 44% of it. That is the
number to improve next, not the lookups.

Where the peak falls is worth reading with the figure. Two of the five
runs peaked while loading, at 0.98x and 0.99x. The three that went over
1.20x peaked in a bursty phase — emptying the block cache before each of
a hundred thousand lookups, or a full compaction — where the resident set
the operating system reports runs above what the runtime has mapped. The
harness prints the phase and the runtime's own accounting at the peak for
that reason.

Growing the data was the wrong way to prove it for two reasons. The ratio
of state to memory is what the write path, the block cache and the
collector all respond to, and that ratio does not need a large spine. A
20 GiB target also costs more than the answer is worth: the machine the
prototype runs on has 56 GB free, so the run could not be repeated, and
rule 12 asks for five runs or more.

The sizing arithmetic is in the Makefile above the target. One entry
costs `keysize + rowsize + 5` bytes on disk, 221 for a 16-byte key and a
200-byte row, and 32M changes over 12.8M cells leave 77% of the cells
with a weight that is not zero.

## What the small run says so far

`results/` holds the output of two small runs. They were taken while a
performance benchmark had the machine, at a size far below the plan's, so
they are **indicative only** and say nothing about a 20 GiB spine. Two
things in them are about shape rather than size, so they are worth
reading now:

- Sorting the write buffer took about 70% of the load, against 11% for
  encoding, writing and fsyncing the runs. The write path is bounded by
  the comparator, not by the disk.
- Peak resident memory was 2.25x the write buffer plus the block cache,
  and setting `GOMEMLIMIT` brought it to 1.53x. The budget bounds what
  the spine holds; the collector's own headroom is what overshoots it, so
  phase 0 needs `GOMEMLIMIT` to meet check 0.1 and not only a budget.
  Both runs predate `-gomemlimit auto` and the bounded merge buffers, so
  their memory figures are the shape of the problem, not of the fix. The
  ratio run's table above has the figures that stand.

## Memory model

What the spine may hold at once is `spine.Options.Footprint`:

    write buffer + block cache + the read-ahead of one scan or merge
    + (fanout + 2) blocks + the run writer's output buffer

The write buffer is the whole of what `MemBudget` says, hash chains
included: two thirds of it to the triples and a third to the records and
their buckets, which is the split that fills both at the same moment for
an entry of about forty-eight bytes. Nothing the buffer holds sits outside
`Footprint`, because `Footprint` is what a worker derives `GOMEMLIMIT`
from and what the resident set is judged against; a byte that escapes it
comes straight off the 1.25x the plan's check 0.1 allows.

The read-ahead is the read-ahead of *one* scan or merge however many runs
it reads: `ScanBuffer` is split across its sources, so a compaction over
twelve runs reads ahead as far as a scan over one. Without that split the
footprint above is a guess and the resident set grows with the number of
runs a level happens to hold.

The run format holds no Go pointer: a cached block is one `[]byte`, and
keys and rows handed out share it instead of being copied, as
`internal/dataflow/state.go` already does for node state. A scan reads each
run through one reused block buffer for the same reason: reading the 2 GiB
spine the memory run builds would otherwise hand the collector 20 GiB of
freed blocks, and a freed span stays resident until the scavenger returns
it. The entry a scan yields is therefore valid only until its next step;
`merger` copies the triple it is about to yield into its own arena, which
is what makes adding the weights of equal triples safe across a block
boundary.

**A budget alone does not bound the resident set.** The budget bounds what
the spine holds; the collector decides what the process holds. At the
default GOGC it lets the heap reach twice the live data, so a spine told
to hold 96 MiB sat at 252 MiB resident, 2.40x its ceiling. A runtime
memory limit is what turns the budget into a resident set, and the limit
has to be derived from the budget: set below the live heap it cannot be
met, the collector runs without stopping, and the resident set settles
above the limit anyway.

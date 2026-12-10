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
- `Get` sums a key's rows over the buffer and every run. `Scan(lo, hi)`
  merges them over a range of key groups.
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
   the plan's read path puts it, is not wrong but the order buys nothing;
   what would buy something is a per-run filter that says a key is absent.
2. **Sorting the write buffer is the write path's largest cost** in the
   measurements so far, larger than encoding, writing and fsyncing a run.
   The comparator decodes two varint-prefixed triples per comparison.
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

Set `GOMEMLIMIT` (or `-gomemlimit`) for the memory run, as a worker would.
`GODEBUG=gctrace=1` prints the collector's own trace next to the
harness's figures.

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

2026-12-10, go1.27.5, Windows, 24 cores, one run, with a replay benchmark
of another agent sharing the machine:

| | measured | the plan asks for |
| --- | ---: | --- |
| state against the write buffer | 32.6x | 4x or more |
| state against buffer plus cache | 21.7x | — |
| peak resident set | 135.4 MiB | within the budget |
| against its ceiling | 1.29x | — |
| GC CPU share | 0.14% | under 15% |
| GC pause p99 | 0.655 ms | — |
| cold lookup p50 / p99 | 27.3 us / 73.3 us | — |
| load | 292,959 changes/s | — |

The ceiling is the start RSS plus the write buffer, the block cache and a
few block buffers: 105.26 MiB. The process stayed within 1.29x of it
while holding 32 times that much state, and the collector cost 0.14% of
CPU against a fail condition of about 15%. A cold lookup, with the block
cache emptied first, is 27 us at the median.

The limiting cost of the load is merging runs, 42% of it. That is the
number to improve next, not the lookups.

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

## Memory model

Resident bytes are about

    write buffer budget + block cache budget + (fanout + 2) blocks + the process baseline

The run format holds no Go pointer: a cached block is one `[]byte`, and
keys and rows handed out share it instead of being copied, as
`internal/dataflow/state.go` already does for node state. That is what the
plan's GC risk turns on, and the harness measures the collector's CPU
share directly from `runtime/metrics`.

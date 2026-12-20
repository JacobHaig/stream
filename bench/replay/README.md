# Replay suite

The replay suite pushes many batches of input through the engine, some of
them late, out of order or twice, and checks every update against an
oracle written in plain Go. It answers four questions:

1. Does the bronze table read each delivered file exactly once?
2. Does AUTO CDC give the right answer however events arrive?
3. Are the gold materialized views right?
4. Does every update do work in proportion to what changed, not to the
   size of the tables?

The package documentation (`go doc ./bench/replay`) describes the
scenario, the pipeline, each check and the efficiency bound.

## Running it

```sh
make replay            # small: 28 batches, 6.5 MiB, a few seconds
make replay-medium     # 104 batches, 66 MiB, about 30 s
make replay-large      # about 1 GiB of input
make replay-memory     # the same, with what each step and layer allocates

go run ./bench/cmd/replay -size medium -keep -dir /tmp/replay   # keep the folder
go run ./bench/cmd/replay -size medium -continuous              # one continuous engine
go run ./bench/cmd/replay -size medium -update                  # rewrite the golden file
go run ./bench/cmd/replay -size 1g -full                        # the whole input in one load
go run ./bench/cmd/replay -size 1g -measure                     # what each step and layer allocates
go run ./bench/cmd/replay -size 1g -input disk                  # input as real files
go run ./bench/cmd/replay -size small-money                     # with exact DECIMAL prices
```

`small-money` is the small size with a decimal measure: every view has an
exact price, read as `DECIMAL(10, 2)`, and the gold view
`revenue_per_page` sums and averages it per page. It has a golden file of
its own; the other sizes are as before.

## The data

Nothing is kept that the run does not need. Every file is generated from
the seed just before the engine needs it and deleted once the update that
read it has committed, so the input never piles up: a 1 GiB run holds the
few files in flight, not a gigabyte. By default the input does not touch
the file system at all (`-input mem`); `-input disk` puts it in the run
folder, which is the one to use when the comparison is about the read
path. The run folder is removed at the end, after a failure and on
Ctrl-C too, unless `-keep` is given.

The report says peak disk, peak input held at once, and what is left when
the run ends, so the cost is stated rather than hidden.

## Two ways to deliver

`-full` delivers every file before the first update, so the engine loads
the whole input at once instead of batch by batch. It must end in the
same tables as a batched run of the same seed, and is checked against the
same golden file. What differs is what it costs, and the report says so.

## Memory

Every run reports what it allocated, in bytes and objects, per input row,
with the peak and live heap by quarter of the run. `-measure` adds two
tables: allocations per step of an epoch (plan, offset_log, read, compute, write,
checkpoint) and per layer of the pipeline (bronze, AUTO CDC SCD1 and
SCD2, gold). It runs the operators one at a time, which is what makes an
operator's share its own, so a `-measure` run measures memory and not
speed.

Two limits are worth knowing. The runtime's counters move a span at a
time, so a step or operator that allocated a few hundred bytes can report
0. And they are the whole process's, so the figures hold because one
pipeline runs at a time.

`go test ./bench/replay` runs the small size, checks the checks (a file
the oracle does not know about must be caught), and runs the first
batches in continuous mode.

The runner never waits: it writes a batch, runs one update, and writes the
next batch as soon as the update returns. The 15-minute slots are event
time only. Every few batches it closes the engine and opens a new one from
the checkpoints.

A kept folder holds a `stream.yaml`, so the stream command opens it:
`stream run DIR --once`, `stream serve DIR`, and
`stream show TABLE --storage DIR/lake/tables`.

## The report

Each batch line shows the files and bytes delivered, the rows in and the
changes committed, the update's time and rows per second, the batch's work
bound, the largest node input and its ratio to the bound, and the operator
state the update wrote to the checkpoints. The summary gives totals, the
worst ratio, the state written, the peak size of the tables and
checkpoints, and PASS or FAIL. Failures name the batch, the table and the
first rows that differ.

## Golden files

`testdata/<size>.golden.json` holds the final row count and checksum of
every table and a few totals, for seed 1. They change only when the
generator, the schedule, the pipeline or the engine's results change.
Rewrite one with `-update` after checking why it changed.

## Findings

### A full load and the same rows as incremental batches are not alike

Measured 2026-12-10 on Windows, 24 cores, the same 1.08 GiB of input and
the same seed, input as real files (`-input disk`), one run each. Both
runs match the same golden file, so the two end in exactly the same
tables; what they cost differs.

| | 206 incremental batches | one full load (9 epochs) |
|---|---:|---:|
| time in updates | 29.5 s | 10.4 s |
| rows per second | 313k | 888k |
| allocated | 24.11 GiB | 13.02 GiB |
| objects allocated | 135.9M | 90.0M |
| bytes per input row | 2808 | 1516 |
| objects per input row | 14.7 | 9.8 |
| peak heap | 4257 MiB | 3024 MiB |
| live heap at the end | 1418 MiB | 2033 MiB |
| collector share of CPU | 8.3% | 20.1% |
| peak input held at once | 15.9 MiB | 1.08 GiB |
| peak disk | 2.03 GiB | 1.78 GiB |

So the answer to "do they behave the same" is no. The full load is 2.8x
faster, allocates 46% fewer bytes and 34% fewer objects, and peaks 29%
lower in heap. What it costs instead is input: it needs the whole
gigabyte present before the first update, where the incremental run holds
15.9 MiB at a time.

The incremental run pays for the per-epoch fixed costs 206 times instead
of 9. In its time split, 39.8% goes to the checkpoint step and 30.4% to
the work outside epochs, which is restoring operator state after each
reopen; that share grows from 18.9% in the first quarter to 40.5% in the
last, because the state restored grows with the tables. The full load
spends 61.5% of a much shorter time in the checkpoint step and 1.3%
outside epochs.

The full load's higher peak heap would be the easy guess, and it is
wrong: the incremental run peaks higher, because its peaks are full join
snapshots of up to 446 MiB and the state it reads back at every reopen,
not the size of a batch.

### What a run costs per row

On 2026-12-09 (Windows, 24 cores) the suite found that the AUTO CDC
tables of a SQL pipeline write their whole state to the checkpoints at
every epoch, instead of the change since the last epoch. At medium size an
update writes about 16 MiB of state for a few thousand changed rows, 1.63
GiB over the run for 66 MiB of input. The cause is in
`internal/dataflow/incremental.go`: `deltaOf` looks inside a `*RowNode`
but not inside a `*RowTable`, which is how the SQL front end wraps an
AUTO CDC table, so the engine never sees that these tables can write
deltas. With `deltaOf` also unwrapping `*RowTable` (`n = rt.inner`), the
medium run passes with the same golden file and the checkpoints hold 69
MiB of state instead of 320 MiB. The report prints the state written so
the fix can be seen.

The 1g run shows what this costs at scale. On 2026-12-09 it was stopped
by the disk guard after 137 of 206 batches (0.69 GiB delivered), because
other work had filled the disk. By then an update of 45,000 rows took
1.2 to 1.9 s, up from 0.2 s at the start, and wrote 374 MiB of state; an
update of 3,000 rows still took about 1 s. The rows the nodes read stayed
within the bound (worst ratio 0.28): the time goes into writing state,
not into reading rows.

A later run on 2026-12-09 (go1.27.5, Windows, 24 cores) took the 1g run to
the end. Its golden file is now committed. Updates took 48.6 s (190k rows/s).
The median batch was 141 ms and the slowest 3.08 s. State reached 2.26 GiB
and peak heap 4.1 GiB. Normal batches stay flat as the tables grow. The slow
batches are reopens, where restoring state rises from 16% to 47% of update
time over the run, and full join snapshots of up to 446 MiB. After SCD1 state
was split into shards (394ba6d), updates took 37.5 s over 5 runs.

### Where the allocations go

`-measure` splits the heap a run allocates by step and by layer. On
2026-12-10 (go1.27.5, Windows, 24 cores, `-size 1g -input disk`, about
four cores busy with other work) the incremental run allocated 23.71 GiB
over 8.58 M input rows, in this shape. Attributing allocations to
operators forces the graph to run one node at a time, so a `-measure` run
is slower than the same run without it (11.9 s against 10.4 s for the
full load) and its totals are a few percent apart; the shares are what to
read here, not the wall time.

| step | allocated | objects | share |
| --- | ---: | ---: | ---: |
| plan | 2575.2 MiB | 11.51 M | 10.6% |
| read | 34.0 MiB | 293.85 k | 0.1% |
| compute | 8341.4 MiB | 54.50 M | 34.4% |
| write | 396.2 MiB | 146.02 k | 1.6% |
| checkpoint | 4478.1 MiB | 66.87 M | 18.4% |
| outside an epoch | 8456.7 MiB | — | 34.8% |

"Outside an epoch" is almost all reopening: the run restores every node's
state from the checkpoints each time the pipeline is opened, and by the
end of the 1g run that state is gigabytes. The engine's own profile puts
`readNodeFile`, `scd1.reset` and `scd1.read` together at 7.4 GiB, which
is that line. It is the largest single cost in the run, and it is
architectural: a restore reads the whole state back into maps. The spine
is the path away from it.

By layer, the same run:

| layer | allocated | objects | rows in | per row |
| --- | ---: | ---: | ---: | ---: |
| bronze | 2.3 MiB | 9.54 k | 8.78 M | 0 B |
| cdc scd1 events | 5208.6 MiB | 4.55 M | 17.5 M | 311 B |
| cdc scd1 users | 204.8 MiB | 886.32 k | 1.1 M | 196 B |
| cdc scd2 history | 492.4 MiB | 6.62 M | 878 k | 588 B |
| gold | 2432.8 MiB | 42.42 M | 41.9 M | 61 B |

Bronze streaming ingest is free: it hands its rows through. The AUTO CDC
tables cost the most per row, and the gold views cost the most in
objects, about one per row they see.

### Is it one big allocation, or thrashing?

Both, in different places, and the answer is per step.

A full snapshot is one big allocation: `readNodeFile` reads a node's
state file into a single buffer of its exact size, and the rows handed
out point into it. A 446 MiB join snapshot is one 446 MiB allocation, not
millions of small ones.

The checkpoint step was the thrashing one. Writing a state snapshot
walked its keys through `codec.put`, which takes a pointer through a
function value; escape analysis cannot see through that, so the key and
the entry of every loop iteration went to the heap. That is two objects
per key, and this state holds millions of keys: 58.4 M objects, 14.4% of
every object the process allocated. Reusing one cell per loop (see
`TestSnapshotAllocationsDoNotGrowWithKeys`) took the SCD1 snapshot from
2.008 allocations per key to 0.009, and halved the objects a 1 GiB run
allocates per input row, from 14.7 to 7.5.

The compute step allocates one `row.Row` per row it produces, by design:
a row is an immutable byte string, so building one allocates it. At 5.91
objects per input row across the whole graph, that is the rows the
operators make, not waste.

### Pooling the delta buffer does not pay

A delta has to be measured before the epoch can decide to keep it, so
unlike a full snapshot it cannot stream into its file: `saveNode` encodes
it into a `bytes.Buffer`, and the profile charges 2.32 GiB of a 1g run to
that buffer doubling as it grows. Reusing the buffers through a
`sync.Pool` looks like the obvious fix, and it was measured:

| metric | fresh buffer | pooled |
| --- | ---: | ---: |
| allocated | 23162.9 [23081.0–23214.1] MiB | 22558.7 [22456.3–22620.2] MiB |
| bytes per input row | 2633 [2625–2640] | 2565 [2553–2572] |
| peak heap | 4192.7 [3415.3–4598.8] MiB | 4615.9 [3444.3–5075.2] MiB |
| updates | 26.4 [24.2–31.4] s | 24.4 [24.2–30.4] s |

It saves 2.6% of the bytes, which is under the 10% this repo needs before
it calls a difference, it saves no time, and the peak heap median moves
the wrong way by 10%: the pool holds its buffers live between epochs, and
a run whose peak heap is already 4 GiB does not want several multi-MiB
buffers kept against a 600 MiB saving. The change was reverted. The
profile was right that the bytes are allocated there; it was wrong that
they are worth pooling, because most deltas are small (median 4.2 MiB a
batch) and the large states take the streaming path already.

The general lesson for this engine: pool where the allocation is large,
short-lived and *uniform in size*. These buffers are none of the three.

### Allocations per row do not stay flat

The report prints bytes and objects per input row by quarter of the run.
Over the 1g incremental run they rise:

| quarter | B/row | objects/row | peak heap | live heap |
| --- | ---: | ---: | ---: | ---: |
| 1 | 1944 | 12.30 | 961 MiB | 559 MiB |
| 2 | 2831 | 15.90 | 1679 MiB | 887 MiB |
| 3 | 2392 | 14.63 | 2075 MiB | 1108 MiB |
| 4 | 3899 | 16.07 | 3037 MiB | 1761 MiB |

A row costs twice as much to ingest at the end of the run as at the
start, and the growth is not in the operators: it is the state each
reopen restores and each checkpoint writes, both of which scale with the
tables rather than with the batch. Per changed row the operators are
flat; per input row the run is not.

### Reading a heap profile of this harness

`-memprofile` covers the whole process, and the harness allocates more
than the engine it measures: the oracle, the generator and `compare`
together account for about 40 GiB of the 63 GiB a 1g run allocates.
`table.readBlock` and `table.decodeLines` at the top of the profile are
`compare` reading the tables back, and their stacks start at a goroutine,
so `-ignore=bench/replay` does not drop them. The per-step counters the
report prints do not have this problem: they measure the engine between
one stage boundary and the next. Use them for how much, and the profile
for where.

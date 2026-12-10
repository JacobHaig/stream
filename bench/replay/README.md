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
make replay-large      # about 1 GiB of input; needs 5 GB free disk

go run ./bench/cmd/replay -size medium -keep -dir /tmp/replay   # keep the folder
go run ./bench/cmd/replay -size medium -continuous              # one continuous engine
go run ./bench/cmd/replay -size medium -update                  # rewrite the golden file
```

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

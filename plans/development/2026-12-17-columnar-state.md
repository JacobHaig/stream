# Operator state in columns, and the AUTO CDC peak

Roadmap items: D5 (columnar state snapshots) and the AUTO CDC peak target
of track D. This is a report of results and a proposal. It ratifies
nothing: ADR-0009 still settles how state is saved.

## In short

- **AUTO CDC memory went down, with no change of format.** At 1M users the
  median peak heap fell from 431 to 327 MiB on this Mac. The recorded miss
  of the 500 MiB target (642 MiB) was on Windows with 24 cores. It was not
  measured again, so the target is **not yet shown to be met** there.
- **State in columns is an experiment that only tests can turn on.** It
  makes a snapshot 2.3 to 2.5 times smaller. It is 4 to 9 times slower to
  write and 4 to 5 times slower to read, and it does not lower the memory
  a node holds.
- **Compressing the state of today gives more for less.** `compress/flate`
  at its fastest level makes it 2.8 to 3.1 times smaller in about the same
  time as the columns take.
- **Recommendation: do not adopt the columns now.** If the size of
  checkpoints has to go down, compress the rows first. Both need a decision
  by the owner.

## The AUTO CDC peak

The state of an SCD type 1 table only grows, because a deleted key leaves a
tombstone. A Go map keeps free slots as large as an entry, and copies every
entry when it grows. The keys are now in an append-only table with 8-byte
hash slots. A parallel filter also allocates its output once now, which
lowered what is allocated but did not move the peak on its own.

`bench/cmd/cdcmemory`, 1M users and about 1.5M events, Apple M5, 10 cores,
default garbage collection, one process a run under `/usr/bin/time -l`.
Five runs a side, alternating; median and range. Run on 2026-12-17 from
16:58:01 to 16:58:07 UTC.

| | Before (ab6579a) | After (a81d8d2) |
| --- | ---: | ---: |
| Peak heap, MiB | 430.7 [387.0–466.2] | 326.9 [310.3–336.4] |
| Peak sampled live heap, MiB | 290.5 [272.5–308.1] | 219.4 [182.6–250.7] |
| Peak resident set, MiB | 490.1 [454.4–550.0] | 408.8 [401.3–444.8] |
| Wall time, s | 0.48 [0.46–0.48] | 0.39 [0.38–0.43] |
| Allocated, MiB | 1176.8 [1168.0–1184.4] | 710.5 [707.9–713.2] |

All ten runs gave 980,000 rows and the same checksum.

- **Limiting cost.** In an allocation profile at 200k users, building rows
  was 28%, the CSV reader 14% and the key table about 12%. What is live at
  the moment of the peak with 1M users was not profiled.
- **This is not a run of `bench/ab.py`**, which the roadmap asks for.
- The state on disk did not change. Each build opened the other's
  checkpoint and gave the same tables.

## The experiment

The following describes the experimental tree at `31a5d6e`. The shipping
build keeps the current row encoding. The experiment and its move of
the row block package are outside the release tree. They were on the local
branch `JacobHaig/stream-state`, which was not pushed and was retired on
2026-12-21, so this section is the only record of them.

`Graph.UseColumnState` in `internal/dataflow/columnstate.go` has the
format. It covers AUTO CDC tables of both types, joins and lookup joins over
dynamic rows. `DISTINCT`, semi-joins, aggregates and gates keep the format
they have.

- A block of state rows is stored by column, in the coding of the data
  files (`internal/rowblock`). A key column or a sequence that equals a
  column of the row is stored as a reference to that column.
- It has its own first byte, `0xB3`. It takes neither version 3 of the
  row format nor a version of the state manifest.
- A graph reads only the format it writes. Each format refuses the other
  with an error that asks for a full refresh (ADR-0023).
- The engine has an unexported setting that only its tests set.

### Results

`BenchmarkStateFormats`: 100k users, 2 processors, a Go memory limit of
768 MiB, five rounds that alternate the formats, on a Mac that other work
was using. Medians. Time is milliseconds for one snapshot. Compressed rows
are the time of the rows plus the time of `flate`, which were measured
apart.

| | Bytes a user | Write, ms | Read, ms |
| --- | ---: | ---: | ---: |
| SCD1, rows (today) | 48.8 | 1.4 | 4.2 |
| SCD1, rows and flate level 1 | 17.6 | 14.3 | 19.1 |
| SCD1, columns | 20.7 | 13.0 | 17.4 |
| SCD2, rows (today) | 70.4 | 3.4 | 6.6 |
| SCD2, rows and flate level 1 | 22.4 | 21.2 | 26.4 |
| SCD2, columns | 30.1 | 20.9 | 30.9 |
| Lookup join, rows (today) | 48.8 | 3.7 | 4.4 |
| Lookup join, rows and flate level 1 | 16.6 | 16.5 | 18.8 |
| Lookup join, columns | 19.7 | 13.6 | 23.2 |

The ranges of rows and columns do not overlap for any shape. An earlier set
of five rounds under more load, without `flate`, put rows and columns in the
same order.

- **Memory held** by the restored node is almost the same: 127 against 124
  bytes a user for SCD1, 181 against 180 for SCD2, 156 against 153 for the
  join. A restore from columns allocates 2.8 to 3.7 times as much.
- **Limiting cost.** A restore has to build each row again from its
  columns. The row format keeps each row as it is in memory, so a restore
  mostly copies. The columns also take one processor for each node.
- **Both together** are the smallest. Columns and then `flate` level 1
  take 10.3, 13.0 and 9.8 bytes a user. This is one measurement of size;
  the time was not measured.
- The names, countries and tiers in this data repeat. Data with less
  repetition will compress less, in both ways.

### What checks it

- Restored state equals the state that was saved, over random graphs, for
  snapshots and deltas.
- Damaged input gives an error. A fuzz run of 45 seconds and 1.8 million
  inputs found nothing.
- In the engine: restarts from a snapshot and its deltas equal a run from
  nothing, each format refuses the other and changes nothing, and the crash
  matrix passes for an AUTO CDC and a join pipeline.

## What a decision has to settle

1. Is the size of checkpoints a cost that matters? Deltas already keep an
   epoch's write near the size of its change.
2. If yes: compressed rows first. That is a small change, and the columns
   can still follow.
3. Which mark the new format gets, and that state in the old format is
   still read. The experiment refuses it, which is right for an experiment
   and wrong for a release.
4. A new ADR, because ADR-0009 describes the format.

## Still open

- The AUTO CDC target on Windows with 24 cores.

The later [key changes](2026-12-17-key-encoding.md) moved SCD type 2
keys to the append-only table used by type 1.

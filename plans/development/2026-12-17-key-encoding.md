# Keys without an allocation a row

Roadmap item D6. This is a report of results, and a draft for a decision
that only the owner can take. It ratifies nothing: ADR-0009 still settles
how state is saved.

## In short

- **Looking up a key costs no allocation now, with no change of format.**
  D6 was planned as a change of the state format. It does not need one.
- **A new key still costs one allocation** in a join or an aggregate, for
  the copy their state keeps. In AUTO CDC it costs none.
- **Memory held is the same,** and so is every output and saved state.
- **A new key encoding was tried as a prototype.** It can make checkpoints
  16% to 38% smaller by leaving the keys out. It has nothing to give in
  allocations or memory.
- **Recommendation: do not change the key encoding now.** If checkpoints
  have to shrink, compress them first.

## What changed

- `row.Arena` builds rows next to each other in blocks of up to 16 KiB. The
  garbage collector owns the blocks and no part of a block is written twice,
  so a key that is kept by mistake costs memory and is never wrong.
- An arena may be copied. The copies share one atomic count of the bytes
  taken, so none of them builds a row where another did. Before this, a copy
  could write over rows of the arena it came from. No operator copied one,
  but `row.Arena` is public.
- The key functions of a compiled plan build their keys in an arena.
- State that outlives a batch keeps a copy. Joins, semi joins and
  aggregates can lose keys, so each copy has memory of its own. AUTO CDC
  never loses a key, so its copies go into an arena of their own.
- A Go map takes the new key when a key with a string in it is assigned
  again. So SCD type 2 state, which did that for every event, moved to the
  key table of type 1. This closes that item of the
  [columnar state report](2026-12-17-columnar-state.md).
- The typed API is as it was, apart from that table. Its key functions
  are the user's.

## Results

`BenchmarkKeyShapes`: one batch of 10,000 rows, one operator, 2 processors, a
Go memory limit of 768 MiB, Apple M5. Five processes a side, alternating,
40 batches each. Base `bdd6a18`, head `bc14153`. Medians, with the range for
time. Other work was running on the machine.

| | Allocations a row | Time, ns a row |
| --- | ---: | ---: |
| Aggregate, 8 groups | 1.005 → 0.005 | 42.2 [39.0–42.8] → 34.4 [32.8–35.0] |
| Aggregate, 10,000 known groups | 2.022 → 1.016 | 250.5 [249.5–255.8] → 209.7 [201.1–214.5] |
| Aggregate, new groups | 5.030 → 5.024 | 301.2 [298.4–302.8] → 273.6 [263.7–276.1] |
| Inner join, known keys | 2.007 → 1.007 | 152.0 [149.6–165.7] → 150.4 [146.6–153.4] |
| Inner join, new keys | 4.015 → 4.016 | 228.7 [226.7–236.3] → 245.1 [241.1–250.6] |
| Left join, known keys | 2.028 → 1.028 | 316.3 [316.0–321.4] → 322.6 [320.6–324.9] |
| Semi join, known keys | 1.006 → 0.006 | 79.1 [78.6–81.0] → 75.7 [75.0–76.3] |
| AUTO CDC type 1, known keys | 1.044 → 0.044 | 81.1 [80.9–82.0] → 76.5 [75.5–79.1] |
| AUTO CDC type 1, new keys | 1.059 → 0.068 | 103.8 [103.5–106.6] → 106.9 [104.9–108.2] |
| AUTO CDC type 2, known keys | 3.012 → 2.012 | 160.9 [160.0–184.6] → 164.2 [163.9–165.1] |
| AUTO CDC type 2, new keys | 9.023 → 8.021 | 401.5 [398.2–401.7] → 378.2 [372.6–380.7] |

- **Only the aggregates of known groups got faster** by the rule of the
  handoff (ranges apart and 10% or more). Most of that is a map of the
  touched groups that a Step no longer builds.
- **A join in which every key is new got 7% slower.** Its key is built and
  then copied. That is below the 10% of the rule, but the ranges are apart.
- **What is left:** the output row of each operator, and for a new key its
  bag, its rows and its copy.

The table predates both the atomic counter and the integration change
to use Go type assertions for interface keys. The integrated code passes
the allocation ceilings and the copied-arena, disk cache and dirty-key
retention tests.

The atomic count of the arena came later and is not in the table. It costs
about 3 ns a key when only keys are built: 23.8 [22.7–26.6] → 27.1 [26.5–28.2]
ns, five runs a side, one side after the other. `BenchmarkKeyShapes` against
the commit before it shows the same allocations to within 0.01 a row, and
times whose ranges overlap in every case.

Memory, 100,000 keys of about 10 characters, each seen three times, one
process a run under `/usr/bin/time -l`, five alternating runs. "Held" is the
live heap after a collection.

| | Held, bytes a key | Peak resident set, MiB |
| --- | ---: | ---: |
| Join | 339.0 → 339.1 | 76.4 [76.0–76.5] → 75.9 [75.7–76.0] |
| Aggregate | 226.2 → 226.3 | 79.0 [77.1–79.7] → 76.3 [75.0–78.0] |
| AUTO CDC type 1 | 140.8 → 141.5 | 53.4 [50.1–56.4] → 52.2 [48.9–54.0] |
| AUTO CDC type 2 | 318.9 → 317.8 | 95.3 [88.0–99.5] → 82.8 [81.0–92.5] |

`bench/cmd/cdcmemory` with 100,000 users: peak resident set 54.0 [53.6–54.2]
→ 53.0 [52.4–54.2] MiB, 5.0 MiB of state on both sides, the same checksum.
None of this is a claim that the process needs less memory.

## What checks it

- The reference evaluator over random inserts and retractions, for every
  join kind, aggregates and unions.
- `TestStateRestoreProperty` has a run with shared keys: 240 random epochs, each
  compared with a copy restored from a snapshot and its deltas.
- `TestSharedKeysKeepOutputInOrder`: 16 tables, batches of 17,000 changes with
  retractions, NULL keys and a column that appears on the way. One core
  without a break equals two cores with a restart before every epoch,
  change for change.
- `TestStateDoesNotKeepPassingKeys` and `TestKeyGuardDoesNotKeepPassingKeys`:
  state does not hold the blocks of keys that left. Six of the copies were
  taken out in turn, and one of the two failed each time.
- `TestDiskCacheDoesNotKeepPassingKeys` and
  `TestDirtyKeysDoNotKeepPassingKeys` do the same for the disk cache and for
  the keys changed since a snapshot. They fail without the copies of the disk
  cache, of aggregates and of AUTO CDC type 2. The copy of type 1 was not
  taken out.
- `TestArenaCopiesKeepRowsImmutable` and `TestArenaCopiesBuildConcurrently`:
  rows built through copies of one arena stay as they were built. Both fail
  with a count in each copy.
- Allocation ceilings in `plan/alloc_test.go`. They fail on the base.
- Once, by hand: base and head ran the same four epochs of those 16 tables.
  The outputs were equal in order. Each build then went on from the state
  the other had saved, with equal outputs. The states had the same size.

Not run here: the engine's crash tests, the replay goldens and
`scripts/check.sh`. They belong to the integration.

## The prototype

`internal/proto/keylayout`. Nothing in the engine uses it. A saved key is a
row beside the row it came from. Two other layouts need a marker in each
node's state, because the bytes of a key do not say how it was stored: the
number 97 and the text `a` have the same payload.

- **Payload** stores only the bytes of a key's single column.
- **Derived** stores no key. The marker names the columns, and a restore
  builds the key again.

20,000 users, 2 processors, five processes, medians. Type 1 state: key,
sequence, delete flag, row. "flate" is `compress/flate` at level 1.

| Key | Layout | Bytes a key | After flate | Write, ns | Read, ns |
| --- | --- | ---: | ---: | ---: | ---: |
| int | stored (today) | 43.6 | 12.5 | 5.4 | 27.7 |
| int | payload | 39.6 | 12.6 | 11.5 | 56.6 |
| int | derived | 36.6 | 10.0 | 3.9 | 38.0 |
| UUID text | stored (today) | 111.6 | 22.0 | 7.3 | 22.5 |
| UUID text | payload | 107.6 | 20.1 | 11.1 | 35.1 |
| UUID text | derived | 70.6 | 19.1 | 4.6 | 35.8 |
| UUID text and int | stored (today) | 114.4 | 23.2 | 7.2 | 25.0 |
| UUID text and int | derived | 70.6 | 19.1 | 4.5 | 49.1 |

The UUIDs count up, so they compress better than random ones would. The
payload reader is not tuned.

**A payload as the key in memory.** It is a part of its row, so it needs no
allocation even when it is new. But it holds the whole first row of the key
after that row is replaced, which is what AUTO CDC does. After one update of
each of 50,000 keys such a table held 211 bytes a key, against 155 with keys
of their own. The peak resident set was 23.2 [23.1–23.7] against 22.7
[22.5–22.9] MiB; most of it is not the table.

## Draft for a decision

Not numbered and not in the decision log. The owner decides whether it
becomes an ADR.

**Question.** Does saved state say how its keys are stored, so that a node may
store them in another way than as a row?

| Option | For | Against |
| --- | --- | --- |
| A. Keep keys as rows (recommended) | No work. One layout to read and to test. A restore copies no key | State repeats the key: 16% of it for an int, 38% for a long key |
| B. Derived keys, with a marker for each node | 16% to 38% smaller, and faster to write | A restore is 37% to 96% slower in this step. The marker has to be checked against the plan. Computed keys and the NULL keys of joins are not columns of the row, so those nodes keep stored keys. Two layouts |
| C. Payload keys | Keys in memory need no allocation | 4 bytes a key on disk. Slower both ways. Holds rows that are gone. One column only |
| D. Compress the rows of today | 3 to 5 times smaller on this data, for every node | Slower to write and read: see the [columnar report](2026-12-17-columnar-state.md) |

B after D saves 2.5 to 4.1 bytes a key here, because the compressor finds the
repeated key by itself. So D comes first, and B has little left to do.

**What would change this:** checkpoints whose size matters, where
compression costs too much time, and whose keys are long.

**If B is chosen it has to settle:** the marker and the version that carries
it, which state versions are still read, what happens when an edit changes
the kind of a key column, and joins on disk, whose files are sorted by key
and so need the key in them.

## Still open

- The copy of a new key in a join or an aggregate. An arena would remove it,
  but after most keys of a block are gone the rest would hold all of it.
- Timing on a quiet machine, and the targets of track D at 1M rows.

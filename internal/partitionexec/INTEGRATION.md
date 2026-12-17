# Using partitions in the engine

Nothing in the engine uses this package yet. This is what it takes, and what
is not decided.

## Where it goes in

- `Executor.Step` takes the place of `Graph.Exec` in `executeNormal`
  (`engine/runner.go:1530`). It wants the batches by source name and gives the
  deltas in the order of `Program.Tables`. `Runner` is for tests and for the
  bench only: the engine keeps its own epoch protocol, lease and retries.
- `nodeManifest` (`engine/state.go`) needs the slot, the manifest needs the
  number of slots and of key groups, and the state keys need the slot. That is
  a new `manifestVersion`. State of today is of no slot, so a pipeline that
  starts to use partitions needs a full refresh, or a conversion that this
  package does not have.
- The number of slots is fixed for the life of a checkpoint. The number of
  partitions, and which slots each has, can change between any two epochs.
- After an error an `Executor` is broken. Restore a new one.

## Where it differs from the plan

- Operators and state are split into slots, and a partition owns a set of
  them. The plan has one instance for each partition. With slots, another
  number of partitions moves whole files and splits nothing.
- The commit order is (key group of the whole row, row). The plan takes the
  key group of the operator's key, but a projection can drop the key, and then
  equal rows come from several slots.
- The plan gives partition `p` the groups from `p*G/P`. When `P` does not
  divide `G`, rounding that down disagrees with `group*P/G`. The first group
  of a slot is rounded up here.

## What it refuses

`New` returns `ErrUnsupported` for gates, contracts, quarantine rules, sinks,
tables of Go types, keys that are not a function of the row, and AUTO CDC over
the output of a keyed operator. The engine must keep such pipelines on one
graph.

## What it does not have

- Recompute after a changed definition, a changed schema across a restart,
  lineage, epochs split to fit in memory, and the deletion of old state.
- State on disk (the spine) was not tested with partitions.
- One slot cannot run again alone in an open epoch. Either the whole epoch
  runs again, as here, or the other slots keep what they sent and send it
  again. Phase 2 has to choose.
- A key is never split. All rows with a NULL in a join key go to one slot, and
  so do joins without an equality and sums without a GROUP BY.

## Checks of phase 1

| Check | State |
|---|---|
| 1.1, 1.2 same bytes | shown for the tests of this package, not for the bench suite at 1, 2, 4 and 8 |
| 1.3 crashes on 4 partitions | shown with this package's runner, not with the engine |
| 1.4 1, then 4, then 2 partitions | shown with this package's runner, with the same data files |
| 1.5 speed on 8 partitions | 4.42 times, 3.38 with storage, not close to 8: see `bench/cmd/partitionexec/results` |
| 1.6 stable key groups | constants checked by another program, on one architecture |

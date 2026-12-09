# Benchmark results

Each file here is one run of the end-to-end suite, saved by

```sh
go run ./bench/cmd/report -repeat 5 -save bench/results
```

A file holds the commit, the time, the machine (system, processor, cores,
Go version), the data size, every sample of every step, and the result of
every correctness check (see `bench.Record`). Its name starts with the time,
so the folder lists runs in order:
`<time>-<commit>-<os>-<arch>-<size>[-<label>].json`.

Compare two runs, or print the history of every step:

```sh
go run ./bench/cmd/compare bench/results/A.json bench/results/B.json
go run ./bench/cmd/compare bench/results
go run ./bench/cmd/compare -metric heap bench/results   # wall, cpu, heap or alloc
```

Numbers from different machines do not compare; `compare` warns when they
differ. Save a record when something worth tracking lands (a release, a
speed-up, a new machine), from a clean tree and a quiet machine, at full
size. A commit marked `-dirty` ran with uncommitted Go changes. Records are
for the long view. To claim that a change is faster, run `bench/ab.py`,
which alternates the two builds on one machine.

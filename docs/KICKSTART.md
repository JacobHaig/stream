# KICKSTART.md

Onboarding for humans and agents.

## Setup

1. Install Go 1.27 or later (`go version` should print `go1.27` or higher).
   There is nothing else to install. Go downloads the two approved
   third-party modules (`franz-go` for Kafka and `parquet-go` for Delta
   data files) when it first builds; no C compiler is needed.
2. Clone the repo and turn on its git hooks (once per clone):

   ```sh
   git config core.hooksPath .githooks
   ```

## Run

`make help` lists every target. The ones used most:

```sh
make check      # every check, before you push: gofmt, vet, names, contrast, no-C build, approved modules, race tests
make hooks      # run make check automatically on every git push
make test-fast  # the tests without the race detector (the race detector needs a C compiler)
make demo       # build the demo project, then serve it at http://127.0.0.1:8081/
make build      # bin/stream; make release builds it for every platform into dist/
make bench-save # run the benchmarks 5 times and save a record in bench/results
```

On Windows, install GNU make (`scoop install make`) or use the
`mingw32-make` that comes with Strawberry Perl, and run it from Git Bash.

Run the examples (see [examples/README.md](../examples/README.md)):

```sh
go run ./examples/sql-one-file    # one .sql file, one table
go run ./examples/go-medallion    # bronze/silver/gold in Go
go run ./examples/storage-s3 -bucket demo -endpoint http://localhost:9000 -path-style   # on MinIO
go test -race ./examples/... ./e2e/...   # every example, and the end-to-end tests (local folder and fake S3)
```

## Renaming a pipeline

A pipeline's checkpoints are keyed by its name, so a renamed pipeline has
no offsets and reads its sources from the beginning. Writing the old
name's tables would store every row a second time, so the run stops with
a `*engine.ForeignTableError` instead. Rename it back, or keep the data
and take the tables over for one run with `engine.AdoptTables()`
(`stream run --adopt-tables`), or rebuild them with `engine.FullRefresh()`.

## Serve an example and open the dashboard

`go run ./examples/run-serve -wait` serves a small project with the
dashboard on `http://127.0.0.1:8081/` until Ctrl-C. The SQL examples also
leave a project folder that `stream serve` runs: its `.sql` files,
`landing/` with the input files, and `_lake/` with the tables.

```sh
make demo
```

That runs `examples/sql-medallion` into `_scratch/shop` and serves it. By
hand:

```sh
go run ./examples/sql-medallion -dir ./shop   # must be new or empty
go run ./cmd/stream serve ./shop
```

The folder must be named `shop`. `stream serve` names a pipeline after its
folder, and the checkpoints the example wrote belong to the pipeline
`shop`. Under another name, the pipeline starts over and adds its rows
to the tables a second time.

`stream serve` prints the dashboard URL (default `http://127.0.0.1:8081/`)
and runs until Ctrl-C. Open the URL in a browser. The folder has no
`stream.yaml`, so `shop` is one pipeline, named after the folder, that
checks its sources every 10 seconds. To see a new update, add a file to
`shop/landing/orders/`: write it elsewhere first and then move it
there, so that the pipeline never reads half a file. If port 8081 is
taken, `serve` fails; pick another port with `--addr 127.0.0.1:8090`.
Do not use port 8080 on the owner's machine.

Optional: `bash scripts/test-services.sh` runs the S3, ADLS and Kafka
tests against MinIO, Azurite and Redpanda in containers, and
`bash scripts/test-linux.sh` runs every test on Linux in a container (see
README.md, "Test on Linux, Windows and real services"). Without them the
S3 client is tested against an in-process fake server.

## Measure speed

```sh
go run ./bench/cmd/report -size small   # quick run
go run ./bench/cmd/report               # 1M rows in 100 files, as in the plans
```

To compare two commits, build `./bench/cmd/report` at each and run
`python3 -I bench/ab.py BASE_BIN HEAD_BIN 5`.

## Develop here

- Read the **[MVP milestone](../plans/development/2026-12-20-mvp-milestone.md)**
  for the state of the project and the open work, then the
  [release-candidate results](../plans/development/2026-12-20-release-candidate.md).
- Read **AGENTS.md** first (ground rules: stdlib by default, the generic-method rule,
  reference-evaluator tests, `-race`), then **[ARCHITECTURE.md](ARCHITECTURE.md)**.
- **Names say what the thing is.** No name of one or two characters, anywhere
  a value is declared: locals, parameters, named results, method receivers,
  range keys and values, package-level vars and consts, struct fields. A
  short name sends the reader back up the file to find out what it holds, and
  it gets worse the further the name travels. Write `for _, table := range
  tables`, not `for _, t := range tables`. The only exceptions are `_`, a
  three-clause `for` counter, a range key that really is an index, `ok` in
  the comma-ok idiom, and `t`/`b`/`f` for the testing types in test files.
  `make names` lists violations, `make names-check` is the gate inside `make
  check`, and `internal/tools/shortnames/README.md` has the rule in full.
- Plans live in `plans/development/`. There is no work tracker for this
  repo yet, so the status lives in the MVP milestone plan, the roadmap and
  the PRs.
- Decisions live in `plans/architecture/` (start at `DECISIONS.md`).
- Branch → PR → CodeRabbit + cross-review → human review.

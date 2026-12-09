# KICKSTART.md

Onboarding for humans and agents.

## Setup

1. Install Go 1.27 or later (`go version` should print `go1.27` or higher).
   There is nothing else to install: the module has no third-party
   dependencies so far.
2. Clone the repo and turn on its git hooks (once per clone):

   ```sh
   git config core.hooksPath .githooks
   ```

## Run

`make help` lists every target. The ones used most:

```sh
make check      # what CI runs: gofmt check, go vet, go test -race ./...
make test-fast  # the tests without the race detector (it needs a C compiler)
make demo       # build the demo project, then serve it at http://127.0.0.1:8081/
make build      # bin/stream; make release builds it for every platform into dist/
make bench-save # run the benchmarks 5 times and save a record in bench/results
```

On Windows, install GNU make (`scoop install make`) or use the
`mingw32-make` that comes with Strawberry Perl, and run it from Git Bash.

Run the examples (see [examples/README.md](examples/README.md)):

```sh
go run ./examples/medallion       # bronze/silver/gold over four days, written in Go
go run ./examples/medallion-sql   # the same pipeline as .sql files
go run ./examples/local           # three pipelines in one engine, on the local disk
go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style   # on MinIO
go run ./examples/typed           # the optional struct API
go test -race ./examples/... ./e2e/...   # smoke tests and end-to-end tests (local folder and fake S3)
```

## Serve an example and open the dashboard

`examples/medallion-sql` can make a project folder that `stream serve`
runs: its `.sql` files, `landing/` with four days of input files, and
`_lake/` with the tables.

```sh
make demo
```

That runs the example into `_scratch/medallion` and serves it. By hand:

```sh
go run ./examples/medallion-sql -dir ./medallion   # must be new or empty
go run ./cmd/stream serve ./medallion
```

The folder must be named `medallion`. `stream serve` names a pipeline after
its folder, and the checkpoints the example wrote belong to the pipeline
`medallion`. Under another name, the pipeline starts over and adds its rows
to the tables a second time.

`stream serve` prints the dashboard URL (default `http://127.0.0.1:8081/`)
and runs until Ctrl-C. Open the URL in a browser. The folder has no
`stream.yaml`, so `demo` is one pipeline, named after the folder, that
checks its sources every 10 seconds. To see a new update, add a file to
`demo/landing/page_views/`: write it elsewhere first and then move it
there, so that the pipeline never reads half a file. If port 8081 is
taken, `serve` fails; pick another port with `--addr 127.0.0.1:8090`.
Do not use port 8080 on the owner's machine.

Optional: S3 integration tests run against MinIO or LocalStack when
`STREAM_S3_TEST_ENDPOINT` is set. Without it they are skipped, and the S3 client
is tested against an in-process fake server.

## Measure speed

```sh
go run ./bench/cmd/report -size small   # quick run
go run ./bench/cmd/report               # 1M rows in 100 files, as in the plans
```

To compare two commits, build `./bench/cmd/report` at each and run
`python3 -I bench/ab.py BASE_BIN HEAD_BIN 5`.

## Develop here

- Read the **[handoff](plans/development/2026-12-08-project-state-and-handoff.md)**
  for the state of the project and the open work.
- Read **AGENTS.md** first (ground rules: stdlib by default, the generic-method rule,
  reference-evaluator tests, `-race`), then **ARCHITECTURE.md**.
- Plans live in `plans/development/`; work status lives in the work tracker
  and the PRs, not in a file.
- Decisions live in `plans/architecture/` (start at `DECISIONS.md`).
- Branch → PR → CodeRabbit + cross-review → human review.

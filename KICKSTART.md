# KICKSTART.md

Onboarding for humans and agents.

## Setup

1. Install Go 1.27 or later (`go version` should print `go1.27` or higher).
   There is nothing else to install: the module has no third-party
   dependencies.
2. Clone the repo and turn on its git hooks (once per clone):

   ```sh
   git config core.hooksPath .githooks
   ```

## Run

```sh
make check   # gofmt check + go vet + go test -race ./...
make test    # go test -race ./...
make fmt     # format all Go files
make cover   # tests with a coverage report (coverage.out)
```

Run the examples (see [examples/README.md](examples/README.md)):

```sh
go run ./examples/medallion       # bronze/silver/gold over four days, written in Go
go run ./examples/medallion-sql   # the same pipeline as .sql files
go run ./examples/local           # three pipelines in one engine, on the local disk
go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style   # on MinIO
go run ./examples/typed           # the optional struct API
go test -race ./examples/... ./e2e/...   # smoke tests and end-to-end tests (local folder and fake S3)
```

Optional: S3 integration tests run against MinIO or LocalStack when
`STREAM_S3_TEST_ENDPOINT` is set. Without it they are skipped, and the S3 client
is tested against an in-process fake server.

## Develop here

- Read **AGENTS.md** first (ground rules: stdlib only, the generic-method rule,
  reference-evaluator tests, `-race`), then **ARCHITECTURE.md**.
- Plans live in `plans/development/`; work status lives in the work tracker
  and the PRs, not in a file.
- Decisions live in `plans/architecture/` (start at `DECISIONS.md`).
- Branch → PR → CodeRabbit + cross-review → human review.

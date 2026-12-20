# Contract diff and quality dimensions, 2026-12-20

Item 20 of the [peer features](2026-12-18-peer-features.md), from
datacontract-cli: a diff of two contracts that fails on a change that
breaks readers, and quality dimensions on a contract. The decision is
[ADR-0038](../architecture/2026/2026-12.md#adr-0038--compare-contracts-from-the-readers-side-refuse-an-unannounced-break-and-sort-declared-rules-into-four-quality-dimensions).

## What existed

Contracts (ADR-0019) live in the `CREATE` statement. The catalog records
each version beside the table, and `stream validate` prints how the code
compares with the recorded version. That comparison (`plan.Compare`) is
the producer's: it says whether a change needs a full refresh. It never
failed validate, and it compares columns by position.

## What this change adds

- `internal/contracts`: the reader's diff (`Diff`, `DiffTable`,
  `DiffContracts`), the version rule (`Announces`, `NextMajor`), the
  comparison with the catalog (`AgainstRecord`), and the quality
  dimensions (`Declared`, `Measure`).
- `stream contract diff OLD NEW` for two `.sql` files, folders or
  `stream.yaml` files, and `stream contract diff DIR` against the catalog.
  `--json`; exit 1 on a break that no new major `VERSION` announces.
- `stream validate` prints the readers' verdict under each contract and
  fails on an unannounced break.
- `POST /api/editor/deploy` answers 409 for the same break.
- `stream contract quality DIR` (declared) and `--server URL PIPELINE`
  (measured); `GET /api/pipelines/{p}/quality`; `quality` in
  `GET /api/tables/{p}/{t}`; a Quality card on the table page.

## How to check it

```sh
go test -race -count=1 ./internal/contracts/ ./internal/cli/ ./server/ ./cmd/stream/
```

The table tests in `internal/contracts` cover every change kind. The CLI
tests run the diff on file pairs, folders and a project that has run, with
the exit codes. `server/quality_test.go` checks the API before and after an
update, and `server/contract_deploy_test.go` a refused deploy.

## Open

- The catalog records contracts only, so validate and deploy do not see a
  removed or weakened expectation; the file diff does.
- A single `.sql` file must bind on its own.
- When the check library of ADR-0034 lands, map its rules onto the
  dimensions (`range` and `outliers_iqr` to validity, `reconcile` to
  completeness).

# What happens when an orders pipeline exceeds its budget?

From the repository root, run the example in a new folder.

```sh
demo=$(mktemp -d)
go run ./examples/guarantees -dir "$demo"
```

The program runs the scheduler without opening a port. It copies the project
to the folder you chose and leaves it there for inspection. Omit `-dir "$demo"`
for a temporary copy that disappears on exit.

1. [orders.sql](sql/orders.sql) promises two non-null integers under contract
   1.0. A gate requires unique order IDs. A row rule sends order 102 to
   `orders_quarantine` because its amount is negative.
2. [stream.yaml](stream.yaml) allows two input rows per epoch. All three
   rows count, including the quarantined one. The first epoch commits in
   full and the scheduler pauses `shop`.
3. The program adds `second.jsonl` while the pipeline is paused. The service
   warns after one second and logs a `freshness_breach` error after two.
   This alert is expected. The program resumes the pipeline, which reads
   order 104 and returns to fresh.
4. File lineage records the input to each version. Trace the amount column
   to `orders_files.amount`, then see which files that source read.

```sh
go run ./cmd/stream validate "$demo" --changes
go run ./cmd/stream quarantine "$demo" orders --json
go run ./cmd/stream lineage "$demo" orders.amount --version 1
go run ./cmd/stream lineage "$demo" orders.amount --version 2
```

Validation reports `orders` unchanged. Quarantine history shows order 102
with weight +1 in epoch 1, even though the pipeline has committed epoch 2.
Version 1 names `orders.jsonl` and version 2 names `second.jsonl`.
The trace uses the current SQL. The file list covers the whole version,
including any reads that did not contribute to this column.

## Run the SQL directly

Use a fresh folder so the checkpoints start empty. Validation checks the
declarations before the run. The one-shot command processes the first file
and exits after the budget pause. The scheduler in the Go example handles
the freshness alert and recovery.

```sh
project=$(mktemp -d)
cp -R examples/guarantees/{stream.yaml,sql,landing} "$project/"
go run ./cmd/stream validate "$project"
go run ./cmd/stream run "$project" --once
```

## Reject an entire epoch

Run the two failure cases with `go test -race ./examples/guarantees -run TestRejectedOrders -v`.
Each starts with a fresh copy and adds one row to the first file.

| Extra row | Reason the update fails |
|---|---|
| `{"order_id":null,"amount":20}` | The contract requires a non-null ID. |
| `{"order_id":101,"amount":20}` | The gate finds a second order 101. |

In both cases the test checks that neither the orders table nor its
quarantine table has a commit.

## Recover

A refused epoch stays first in line. The pipeline fails again on every run,
and files that arrive later wait behind it. Correcting the file in place is
not enough: the epoch recorded the file as it was, so the run fails with
`changed after it was planned`.

| What stopped | How to go on |
|---|---|
| A contract or gate | Correct the file, then run `stream run DIR --once --full-refresh orders`. This rebuilds the table and its quarantine from all the files and starts their versions again at 1. |
| A contract, keeping the history | Change `ON VIOLATION FAIL` to `ON VIOLATION QUARANTINE`. The next run holds the bad row and commits the rest. |
| The budget | Resume the pipeline in the dashboard or the API, or raise the limit in `stream.yaml`. |
| Freshness | Nothing stopped. The alert ends when the waiting file is read. |
| Lineage capture | Nothing stopped. Turn capture on, or correct the write error in the log. Versions written in between keep `no recorded reads`. |

A gate has no quarantine, because it finds a fault in the whole table and
cannot say which row to hold.

## Read an old version

`stream lineage DIR orders.amount --version 1` joins three facts with
different scopes.

- **The column trace is today's SQL**, whichever version you ask for.
- **The files are those of the whole version.** A file is listed even when
  all of its rows went to quarantine. No report says which file a row of
  `orders` came from.
- **A quarantined row names its own file**, with the byte where its record
  starts, in `_source_file` and `_source_offset`.

To keep the column definitions of old versions, run
`stream lineage DIR --write` before you edit the SQL. `stream serve` does
this by itself, and `stream run` does not. Each definition is stored under
the `definition_fingerprint` that `--version N --json` prints, in
`_lake/_catalog/_lineage/shop/orders/`.

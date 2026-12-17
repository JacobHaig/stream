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

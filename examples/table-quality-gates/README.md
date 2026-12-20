# table-quality-gates

A table that may not publish an epoch until its declared rules clear. The
program shows a row-level rule that holds bad rows in a quarantine table,
and a table-level gate that stops the update when the table would hold a
key twice.

```sh
go run ./examples/table-quality-gates              # from the repo root
go run .                                           # from this folder
go run ./examples/table-quality-gates -keep        # keep that folder and say where it is
go run ./examples/table-quality-gates -dir ./demo  # choose the folder (new or empty)
```

## What it shows

```go
pipeline.StreamingTable("orders", orders,
	stream.Expect("has_customer", "customer_id IS NOT NULL", stream.Quarantine),
	stream.Gate("one_per_order", "unique(order_id)", stream.FailUpdate),
	stream.Gate("not_empty", "row_count() >= 1"))
```

`stream.Expect` is about one row. `stream.Quarantine` keeps the row out of
the table and writes it to the table's quarantine table:

```
orders_quarantine:
  _rules=has_customer _source=order_files _source_file=1.jsonl _source_offset=46 order_id=102 customer_id=NULL amount=40
```

The quarantine table is a sibling of the table, at
`engine.QuarantineLocation(pipeline.TableLocation("orders"))`, which is the
table's location with `_quarantine` after it. Read it as any other table.
It is committed with the same epoch as the table, so a reader never sees
the rows that were let through without the rows that were kept out. Its
`_rules` column names every rule the row broke. The next three say which
record it was: the source by its name, the file under the source's
location, and the byte of the file the record starts at, counted from 0.

```sh
tail -c +47 ./demo/landing/orders/1.jsonl | head -n 1   # 46 + 1
```

They are NULL for a row that is not one record of one file, such as the
result of a join or an aggregate, or a row read from another table. The
other columns are the row's own, so a table that quarantines rows may not
have a column with one of those four names. The epoch that held a row is
not a column: the quarantine table
commits once per epoch, so its own log already names it.

`stream.Gate` is about the table the epoch leaves behind, not about one
row. Its rule is one of `unique(col, ...)`, `row_count() >= n` (or
`BETWEEN a AND b`), `range(col, lo, hi)`, `outliers_iqr(col [, factor])`,
`schema_matches(...)` and `reconcile(...)`; the
[README](../../README.md#data-quality-gates) lists what each one measures.

A gate grades its result with levels: `stream.WarnAt(1)`,
`stream.ErrorAt(0.01).Then(stream.QuarantineRows)`,
`stream.CriticalAt(0.2).Then(stream.FailUpdate)`. Here `one_per_order`
takes `stream.FailUpdate` alone, which is `ERROR AT 1 THEN FAIL UPDATE`: one
duplicate key fails the update. In SQL that is
`CONSTRAINT one_per_order GATE (unique(order_id)) ON VIOLATION FAIL UPDATE`.

The second batch repeats order 101, so the table would hold that id twice
and the gate stops the epoch:

```
pipeline shop: table orders: gate one_per_order failed at level error: unique(order_id), measured 1 (first duplicate key (101))
```

The engine checks the gate before committing the epoch. Even order 104,
which breaks no rule, stays out of the table. The run stops. The planned
input remains on disk, and replacing a file in place will fail the next
run. See [how to recover](../guarantees/README.md#recover).

The committed offsets still point before the batch, so fixing the rule and running
again reads the same files: drop the `stream.FailUpdate` of `one_per_order` (a gate with no level only warns) and
the next run publishes the batch, duplicate and all, with the breach
recorded in the epoch's event instead.

Each gate updates its checkpointed state from the epoch's changes.
A uniqueness gate tracks each key. The engine restores the state on
restart and rolls it back on failure. If a definition change keeps
existing rows under `new_data_only`, the engine can read those rows
again to rebuild the gate.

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
	stream.Gate("one_per_order", "unique(order_id)", stream.Fail),
	stream.Gate("not_empty", "row_count() >= 1", stream.Warn))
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
row. Its rule is one of:

| Rule | Holds while | SQL |
|---|---|---|
| `unique(col, ...)` | no key is in the table twice | `CONSTRAINT c GATE (unique(col))` |
| `row_count() >= n` | the table has at least n rows; also `<=`, `<`, `>`, `=` | `CONSTRAINT c GATE (row_count() >= 1)` |
| `row_count() BETWEEN a AND b` | the row count is inside the bounds | `CONSTRAINT c GATE (row_count() BETWEEN 1 AND 1000)` |

A gate takes `stream.Warn` or `stream.Fail` only: one number about the
whole table names no row to drop or quarantine. In SQL, no `ON VIOLATION`
clause is the warn form, and `ON VIOLATION FAIL UPDATE` is the other.

The second batch repeats order 101, so the table would hold that id twice
and the gate stops the epoch:

```
pipeline shop: table orders: gate one_per_order failed: unique(order_id), measured 1 (first duplicate key (101))
```

The gate is measured after the epoch is computed and before anything of it
is written, so **nothing of the refused epoch was published**: order 104,
which breaks no rule, is not in the table either. A refused epoch is not
retried, because the same input would be refused the same way.

The offsets still point before the batch, so fixing the rule and running
again reads the same files: change `one_per_order` to `stream.Warn` and
the next run publishes the batch, duplicate and all, with the breach
recorded in the epoch's event instead.

A gate never rescans the table. Each one keeps a small running figure that
the epoch's delta updates, and the figures are part of the table's
checkpointed state: they are restored with it after a restart, rolled back
with it when an epoch fails, and rebuilt from nothing by a full refresh or
a recompute by difference.

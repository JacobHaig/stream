# table-expectations

This example uses three expectation policies on a table. It prints how
many rows passed and failed each rule, then shows how a failing row stops
the epoch before commit. For the quarantine policy, see
[table-quality-gates](../table-quality-gates/).

```sh
go run ./examples/table-expectations              # from the repo root
go run .                                          # from this folder
go run ./examples/table-expectations -keep        # keep that folder and say where it is
go run ./examples/table-expectations -dir ./demo  # choose the folder (new or empty)
```

## What it shows

```go
pipeline.StreamingTable("orders", orders,
	stream.Expect("amount_is_usual", "amount < 1000", stream.Warn),
	stream.Expect("amount_is_positive", stream.Col("amount").Gt(0), stream.Drop),
	stream.Expect("has_order_id", "order_id IS NOT NULL", stream.Fail))
```

| Policy | A row that fails the rule | SQL |
|---|---|---|
| `stream.Warn` | is kept, and counted | `CONSTRAINT c EXPECT (...)` |
| `stream.Drop` | is left out, and counted | `... ON VIOLATION DROP ROW` |
| `stream.Fail` | stops the update before the epoch commits | `... ON VIOLATION FAIL UPDATE` |

The condition is SQL text or an expression (`stream.Col("amount").Gt(0)`).
The counts come from the engine's status, `e.Status()[i].Tables[j].Expectations`;
the dashboard and the event log show them too.

The second batch has an order with no id, so the run fails with:

```
pipeline shop: table orders: expectation has_order_id failed for 1 row(s), first: (NULL, 3, 60)
```

The engine also logs the failure on stderr (the `ERROR engine:` lines).
The good order in the same batch is not written either: the update is all
or nothing. The checkpoints still point before the batch, so if you change
the rule (to `stream.Drop`, say), the next run reads the same files again
and keeps the good order. Input files must not change once written: the
engine refuses a file that changed after it was planned.

# stream

A Go framework for declarative streaming data pipelines: streaming tables,
materialized views, AUTO CDC (SCD type 1 and 2), expectations, joins and
aggregates, and an engine that runs many pipelines at the same time. It is in
the style of Databricks Lakeflow / Spark Declarative Pipelines, written in Go
with the standard library only.

Every dataset is a stream of changes (a Z-set: rows with +1/-1 weights), so
streaming tables, materialized views and CDC tables all run on one incremental
engine. Output is exactly-once: the engine works in micro-batch epochs with an
offset log and a commit log.

## A short example

```go
type Order struct {
    ID         int64 `json:"id"`
    CustomerID int64 `json:"customer_id"`
    Amount     int64 `json:"amount"`
}

func amountIsPositive(o Order) bool { return o.Amount > 0 }
func orderCustomer(o Order) int64   { return o.CustomerID }
func orderAmount(o Order) int64     { return o.Amount }

p := stream.NewPipeline("sales", stream.Storage("s3://lake/sales"))

// Read new order files. Nothing is stored yet.
rawOrders := p.Read(files.Source[Order]("s3://landing/orders/", format.JSONLines[Order]()))

// A streaming table that drops rows that break a rule.
orders := p.StreamingTable("orders", rawOrders,
    stream.Expect("amount_is_positive", amountIsPositive, stream.Drop))

// A materialized view, kept up to date incrementally.
p.MaterializedView("spend_per_customer", orders.GroupBy(orderCustomer).Sum(orderAmount))

// Run it.
e := engine.New(engine.Checkpoints("s3://lake/_checkpoints"))
e.Add(p, engine.Triggered())
err := e.Run(ctx)
```

## Examples

Runnable examples are in [examples/](examples/README.md). They run three
pipelines in one engine: file ingestion with an expectation and AUTO CDC
(SCD type 1 and 2), a pipeline of materialized views (aggregates, joins, an
anti-join, a left join) that reads the first pipeline's tables, and an
independent pipeline that runs at the same time.

```sh
go run ./examples/local      # on the local disk, in a new temporary folder
go run ./examples/s3 -bucket demo -endpoint http://localhost:9000 -path-style   # on MinIO
```

[examples/README.md](examples/README.md) walks through the pipelines step by
step and shows how to run the S3 example with MinIO.

## Status

Early development. The first milestone is a single-process engine that is
correct, exactly-once and well tested. The API above is the target shape; the
packages are being written now. See the plan:
[plans/development/2026-12-07-stream-engine-foundation.md](plans/development/2026-12-07-stream-engine-foundation.md).

Requires Go 1.27. No third-party modules.

## Conventions

- **[AGENTS.md](AGENTS.md)** — canonical operating instructions for AI agents.
- **[KICKSTART.md](KICKSTART.md)** — set up, run, and develop here.
- **[ARCHITECTURE.md](ARCHITECTURE.md)** — current-state architecture.
- **[plans/](plans/)** — development plans and architecture decision records.

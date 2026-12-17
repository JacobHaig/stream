# What a pipeline author needs next

Databricks distinguishes the open Spark Declarative Pipelines model from
its managed Lakeflow features in its [capability table](https://docs.databricks.com/aws/en/ldp/concepts/spark-declarative-pipelines).
The priorities below are for Stream. A matching feature name does not
imply compatible SQL, state, delivery guarantees or operating scale.

| Workflow | Stream today | Next acceptance check |
| --- | --- | --- |
| Read and join changing inputs | Stream tables, local and S3 files. Manual CSV, ADLS, Kafka and Delta integration is under test. | Select a source, inspect a sample, join a lookup, restart and verify changes appear once. Exercise a real broker and authenticated storage separately. |
| Express a query | SQL and Go, plus visual filters, derived columns, selection, grouping and joins | Edit multiple SQL expressions with aliases. Show field errors before save. Round-trip through SQL and prove DISTINCT handles the last copy of a row being withdrawn. |
| Maintain incremental outputs | Streaming tables, materialized views, append flows and AUTO CDC types 1 and 2 | Give the editor an explicit supported subset. Test snapshot CDC and external sinks separately before claiming parity. |
| Check quality and troubleshoot | Expectations, gates, quarantine, lineage and update history | Trace one rejected record to its file and byte offset and surface retention limits. Prove recovery with real storage failures. |
| Operate a pipeline | Dependency scheduling, continuous updates, retries and a local dashboard | Measure navigation and refresh with real data. Test one versus eight partitions before starting network execution. |

## Where custom SQL gets complicated

A projection can reuse the expression parser, type checker, incremental
operators and preview. Each expression must have a stable output name.
A complete SQL statement can introduce new inputs, joins, nested queries
or writes that do not correspond to the visible edges. Until those edges
and permissions can be checked, keep the custom step to a SELECT list.
Use full SQL projects for supported queries outside the visual subset.

## Release evidence

Record a passing test separately from a supported production configuration.
A local worker simulation does not validate network partitions or process
loss. A simulated storage account does not prove credential deployment.
Measure interactive latency separately from engine throughput.

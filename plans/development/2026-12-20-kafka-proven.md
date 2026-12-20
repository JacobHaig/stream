# Prove Kafka end to end, 2026-12-20

Row E4 of the [MVP milestone](2026-12-20-mvp-milestone.md). Branch
`feat/kafka-proven`. Decision: [ADR-0045](../architecture/2026/2026-12.md#adr-0045--size-a-kafka-epoch-by-records-and-bytes-set-in-read_kafka-give-each-record-its-broker-timestamp-and-read-a-long-range-in-pieces)
(Proposed).

## Done when (from the milestone)

| Item | Status |
| --- | --- |
| The broker timestamp is a column | Done. `timestamp` after `value`; `headers` (JSON text) with `includeHeaders => true` |
| Epochs are sized by bytes and rows | Done. `maxRecordsPerEpoch` (default 100,000, at least 1,024) and `maxBytesPerEpoch` (default 32 MiB) |
| The client is reused | Done. One client per source for every check, plan and read; closed after a minute without use |
| Throughput is measured on Redpanda | Done. See below |
| An example shows the raw-table-first pattern | Done. [`examples/kafka-raw-first`](../../examples/kafka-raw-first/) |

Also from the direction review's notes: a recompute no longer reads the
whole range in one batch. A range of more records than the record bound is
read in pieces (`plan.ChunkedSource`, ADR-0025).

## What changed

- `source/kafka`: `Settings` and `ParseOptions`; `New` takes the settings.
  `Latest` plans the records, then fetches them to cut each partition at its
  share of the byte bound, and keeps them for the `Read` of the same range.
  The record shares now go to the partitions with new records only, and a
  partition with less than its share leaves the rest to the others
  (before: a fixed `1024 / partitions` each, unused shares lost).
- `read_kafka` takes named options. `ConnectorSources.ReadKafka` gets them.
- The engine's quarantine schema kept only the name and kind of each
  column. A DECIMAL column lost its precision, so a recompute of a table
  with a DECIMAL column failed. The example found it; it is fixed with a
  test (`engine/quarantine_schema_test.go`).
- `scripts/test-services.sh` starts Redpanda with an internal listener for
  its HTTP proxy, makes the example's topic, and runs the example's test.

The offsets did not change format. Replay is exact: the offsets name each
partition's end, and a replay in a new process fetches exactly that range.

## Throughput

**Machine.** Apple M5, 10 cores, 24 GiB, macOS 26.7.3, Go 1.27.4. Redpanda
v26.3.2 (`--mode dev-container --smp 1 --memory 1G --overprovisioned`) in a
podman machine of 5 CPUs and 6 GiB on the same Mac. Other work streams ran
tests on the Mac at the same time, so the ranges are wide.

**Data.** One million records on a topic of three partitions: a key of
about 8 bytes (`user-123`) and a JSON value of about 45 bytes
(`{"n":1,"kind":"click","page":"/p/1"}`).

**Method.** `TestServiceKafkaThroughput` (engine package) produces the
records, then runs a triggered pipeline with one streaming table
(`SELECT *` from the topic) on local disk, and times `engine.Run`: every
epoch planned, read, written and committed. `TestServiceThroughput`
(source package) times the source alone: `Latest`, then `Read`, until
caught up. Five runs of each setting, one setting after another (not
alternating), so load from the other work streams can favour one setting.
The 40 times difference is far outside that; the smaller differences
(8 MiB against 32 MiB) are not. Medians with ranges.

| What | Settings | Epochs | Records a second, median (range) |
| --- | --- | --- | --- |
| Engine, `main` before this change (`0dea015`) | fixed 1,024 records, a new client per call | 978 | 22,730 (13,013 to 27,059) |
| Engine | `maxRecordsPerEpoch => 1024` | 977 | 26,660 (18,618 to 30,367) |
| Engine | `maxRecordsPerEpoch => 10000` | 100 | 150,140 (135,659 to 193,545) |
| **Engine, the defaults** | **100,000 records, 32 MiB** | **10** | **922,096 (822,410 to 1,038,829)** |
| Engine | 1,000,000 records, 8 MiB | 6 | 847,327 (784,952 to 991,727) |
| Engine | 1,000,000 records, 128 MiB | 1 | 1,225,932 (1,027,860 to 1,381,099) |
| Source alone, the defaults | 100,000 records, 32 MiB | 10 | 1,055,422 (829,969 to 1,141,242) |

**What limits it.** At 1,024 records an epoch the cost is the epoch: a
commit and a flush per thousand records. At the defaults the source's plan
(`Latest`, which fetches and decodes the records) takes about 95% of the
source's time; the read takes the kept records in about 50 ms for a
million. The engine runs about 13% slower than the source alone.

**Why these defaults.** 100,000 records a second is about 40 times the old
rate. A larger bound adds little (1.2 million a second for one epoch of a
million) and holds more in memory. The 32 MiB byte bound did not cut an
epoch of these small records (100,000 records are about 5 MiB); it is
there for large records: 32 MiB of 100 KiB records is about 330 records an
epoch. Memory was not measured.

**Measure again.**

```sh
STREAM_SERVICES=redpanda STREAM_KAFKA_THROUGHPUT=1000000 bash scripts/test-services.sh
# other settings:
STREAM_KAFKA_THROUGHPUT_OPTIONS=maxRecordsPerEpoch=10000,maxBytesPerEpoch=8MiB ...
```

The engine test needs MinIO in the script's set too
(`STREAM_SERVICES=minio,redpanda`), because the script tests the engine
package only with MinIO.

## Tests

- Unit (`source/kafka`, a fake broker in the process): the record shares
  (a table and a property test over 2,000 random cases), epochs cut by
  bytes with a replay from a new source after every epoch, the read taking
  the kept records with no fetch, one client over six checks and reads,
  the idle close, pieces equal to one read, the timestamp and headers
  columns, a binary header, and the options.
- `internal/sql/bind`: the options reach the source; a named option that
  is not a constant, an option before the topic and an option on
  `read_delta` are refused.
- Redpanda (`-tags integration`): epochs cut by bytes with headers and
  timestamps, a replay from a new source after each epoch while producers
  write; a read in pieces equal to one read; the record limit; a replaced
  topic; preview.
- Redpanda and MinIO (engine): the crash at each step of an epoch, with
  the defaults and with small epochs (64 bytes, so each run has several
  epochs and the crash is in the second one of its run), then a full
  refresh; and a table added later that reads 3,000 records in pieces.
- The example against Redpanda: six records, then three, then an edit
  that reads no record from Kafka.

## Open

- Compacted and transactional topics are still refused. A change feed on
  Kafka needs its own design (out of the MVP).
- A range within the record bound is read whole, whatever its bytes: the
  bytes are not known before the read. With 128 KiB records, 100,000
  records could be 12.5 GiB. Lower `maxRecordsPerEpoch` for large records.
- A scheduler check with a backlog fetches up to an epoch of data to plan
  it. The records are kept, so the epoch that follows does not fetch them
  again, but a paused pipeline holds them until the client's idle close.
- The editor's Kafka step has no fields for the options. SQL with options
  is kept as written.

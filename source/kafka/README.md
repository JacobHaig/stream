# Reading a Kafka topic

Use `kafka.New("orders_input", "sales", "orders", kafka.Settings{})` to build
a `plan.Source`. The SQL integration uses `read_kafka('sales', 'orders')`.
The first SQL argument selects a server profile. The second names one
existing topic. Options follow as `name => value`:

```sql
CREATE OR REFRESH STREAMING TABLE orders_raw AS
SELECT * FROM STREAM read_kafka('sales', 'orders',
  maxRecordsPerEpoch => 100000, maxBytesPerEpoch => '32MiB', includeHeaders => true);
```

| Option | Default | Meaning |
| --- | --- | --- |
| `maxRecordsPerEpoch` | 100000 | The most records one epoch reads. At least 1,024. |
| `maxBytesPerEpoch` | `32MiB` | The most key, value and header bytes one epoch reads. A size such as `'8MiB'` or a number of bytes. |
| `includeHeaders` | `false` | Add the `headers` column. |

In Go, `kafka.ParseOptions` reads the same options from a map with
lower-case names, and `kafka.Settings` holds them.

The epoch bounds change how the records are cut into epochs, not which
rows a table holds. A change to them keeps the offsets and the table.
A change to `includeHeaders` adds or removes a column, so it is a change
to the definition.

[`examples/kafka-raw-first`](../../examples/kafka-raw-first/) runs a raw
table, a parsed table and an aggregate against Redpanda.

## Server settings

Set these environment variables on the process that runs or previews the
pipeline. For example, configure the `sales` profile with
`STREAM_KAFKA_SALES_BROKERS=broker1.example.org:9093,broker2.example.org:9093`.

| Setting | Meaning |
| --- | --- |
| `STREAM_KAFKA_SALES_BROKERS` | Required comma-separated list of host and port pairs for one trusted cluster. Use brackets around IPv6 hosts. |
| `STREAM_KAFKA_SALES_TLS` | Defaults to `true`. TLS uses system roots, hostname verification and TLS 1.2 or later. Use `false` only for isolated development without credentials. |
| `STREAM_KAFKA_SALES_USERNAME`, `STREAM_KAFKA_SALES_PASSWORD` | Set both through the server's secret manager for SASL/PLAIN over TLS. Omit both for anonymous access. |

Profiles start with an ASCII letter and contain letters, digits and underscores.
Use uppercase in environment keys. Lookup ignores case. `Connections()`
returns sorted lowercase names with valid settings. Neither the picker nor
schema discovery dials Kafka. Rebuild the source after rotating credentials.
The plan fingerprint includes the profile and topic, so credential rotation
and changes to seed addresses leave it stable.

Grant the server principal read and describe access only to topics that
pipeline authors may inspect. Anyone who can preview a profile can see
keys and values from its accessible topics. Keep addresses and credentials
out of SQL. The connector does not create topics or use consumer groups.
It does not configure client certificates, SCRAM, OAuth or a schema registry.

## Rows and replay

Each record adds one row. In order, the columns are `topic` (string),
`partition` (integer), `offset` (integer), `key` and `value` (nullable UTF-8
strings) and `timestamp` (the record's timestamp, in UTC). With
`includeHeaders => true`, a last column `headers` holds the headers as a
JSON array in the record's order, such as
`[{"key":"trace","value":"a1"},{"key":"flag","value":null}]`, or `[]`.
A tombstone adds a row with NULL value. Empty strings stay empty. Decode
payloads and apply any desired delete semantics downstream.

The timestamp is the one the topic keeps: the producer's create time, or
the broker's append time when the topic sets
`message.timestamp.type=LogAppendTime`. Use it for watermarks and
freshness. A producer can set any create time, so an append time is the
safer choice for a watermark.

Use a broker that returns cluster and topic IDs and supports Fetch v13 or
later. Use append-only topics with contiguous, non-transactional records.
Compaction, transactions and internal topics are unsupported. A gap, invalid
UTF-8, failed checksum or missing batch fails the read without returning a
partial epoch.

The first epoch starts at each partition's earliest retained offset. Each
new partition starts there when first included. The engine stores the original
start and the exclusive end per partition, plus a digest of the cluster and
topic IDs. Reads run in partition number order, then offset order. A retry
uses the saved range even if producers have added data. Kafka receives no
offset commits.

## Epochs

An epoch plans up to `maxRecordsPerEpoch` records. The partitions with new
records share them: the partition with the fewest takes all it has or an
equal share of what is left, then the next. So a busy partition cannot
starve another, and no share is left unused. Then the source reads the
planned records and ends each partition where its bytes reach its share
of `maxBytesPerEpoch`. Each partition takes an equal share of the bytes the
partitions before it left, and always at least one record, so an epoch can
pass the byte bound by up to one record a partition.

The source keeps the records it read to measure the epoch, and the read of
that epoch takes them from memory instead of fetching them again. The
saved offsets name the exact range, so a replay after a crash reads the
same records, whatever the settings are then.

A read of more records than `maxRecordsPerEpoch`, such as the whole topic
when a new table reads the source or a table is computed again, runs in
pieces (ADR-0025). Each piece ends at `maxRecordsPerEpoch` records or once
it holds `maxBytesPerEpoch` bytes. The engine runs the pieces through the
pipeline and commits them as one epoch.

One client serves every check, plan and read of a source. It closes after
a minute without use, and the next use opens a new one.

## Limits

- **Compacted topics are refused.** Compaction removes records and leaves
  gaps in the offsets. A read that finds a gap fails. Database change
  feeds often arrive on compacted topics, so this source does not stand in
  for a change feed.
- **Transactional topics are refused.** A transactional record or a
  control record fails the read.
- **Kafka forgets.** Retention removes old records. A table that reads the
  topic directly can be computed again only while Kafka still has every
  record from the start. Read the topic into a raw table first (`SELECT *`)
  and point every other table at it. See
  [`examples/kafka-raw-first`](../../examples/kafka-raw-first/).

Keep the data needed for retries and recomputation. If retention passes a
required offset, the end moves backwards, a partition disappears or the topic
identity changes, the read fails. Investigate the loss before a full refresh,
which starts from the data still retained. The connector assumes Kafka
preserves committed history. It cannot detect a restored or rewritten log
that reuses the same IDs and offsets.

## Bounds

- One to 1,024 partitions.
- Keys, values and, when included, headers together may use up to 128 KiB
  per record. Fetch requests ask for at most 1 MiB. Kafka can return a
  larger first batch. The client caps a broker response and a
  decompressed batch at 4 MiB each.
- An epoch holds up to `maxRecordsPerEpoch` records and about
  `maxBytesPerEpoch` bytes of payload in memory. The read shares the rows
  the plan kept. They stay until the next plan replaces them or the client
  closes.
- Preview reads a prefix of the first epoch and honors the caller's row and
  byte limits. Bytes count key and value payloads. Kafka framing, headers
  and a whole compressed batch can cost more on the wire. Preview stops
  after 15 seconds or the caller's earlier deadline.

## Throughput

On an Apple M5 (10 cores, 24 GiB) with Redpanda in a podman machine of 5
CPUs and 6 GiB, the engine read one million records of about 60 bytes from
a topic of three partitions into a streaming table at about 920,000
records a second with the defaults, in 10 epochs. With 1,024 records an
epoch it read about 27,000 a second. See
[the plan](../../plans/development/2026-12-20-kafka-proven.md) for every
number and how to measure again.

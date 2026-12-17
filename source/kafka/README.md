# Reading a Kafka topic

Use `kafka.New("orders_input", "sales", "orders")` to build a `plan.Source`.
The SQL integration uses `read_kafka('sales', 'orders')`. The first SQL
argument selects a server profile. The second names one existing topic.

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
strings). A tombstone adds a row with NULL value. Empty strings stay empty.
Decode payloads and apply any desired delete semantics downstream.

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

Keep the data needed for retries and recomputation. If retention passes a
required offset, the end moves backwards, a partition disappears or the topic
identity changes, the read fails. Investigate the loss before a full refresh,
which starts from the data still retained. The connector assumes Kafka
preserves committed history. It cannot detect a restored or rewritten log
that reuses the same IDs and offsets.

## Bounds

- One to 1,024 partitions. Each gets up to `floor(1024 / partition count)`
  records per epoch, so a busy partition cannot starve another.
- Keys and values together may use up to 128 KiB per record. Fetch requests
  ask for at most 1 MiB. Kafka can return a larger first batch. The client
  caps a broker response and a decompressed batch at 4 MiB each.
- Preview uses a fresh client, reads a prefix of the first epoch and honors
  the caller's row and byte limits. Bytes count key and value payloads.
  Kafka framing, headers and a whole compressed batch can cost more on the
  wire. Preview stops after 15 seconds or the caller's earlier deadline.
- A read spanning several epochs, such as a recomputation, materializes
  the requested range in one batch. Size retention and available memory
  accordingly.

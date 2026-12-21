# kafka-raw-first

Read a Kafka topic the safe way: first a raw table that keeps every record,
then a parsed table and an aggregate that read the raw table, not Kafka.
Kafka forgets records when retention passes. A table that reads the raw
table can be edited and computed again at any time.

This example needs a Kafka API. It writes its records through an HTTP
proxy, so it does not need a Kafka client library. Redpanda has both.

## Run it

1. Start Redpanda with podman (or docker). The Kafka API is on port 19092
   and the HTTP proxy on 18082, on `127.0.0.1` only:

   ```sh
   podman run -d --rm --name redpanda -p 127.0.0.1:19092:19092 -p 127.0.0.1:18082:8082 \
     docker.io/redpandadata/redpanda:latest redpanda start --mode dev-container --smp 1 \
     --kafka-addr internal://0.0.0.0:9092,external://0.0.0.0:19092 \
     --advertise-kafka-addr internal://127.0.0.1:9092,external://127.0.0.1:19092 \
     --pandaproxy-addr 0.0.0.0:8082 --advertise-pandaproxy-addr 127.0.0.1:18082
   ```

   The proxy reaches the broker through the internal listener, and the
   example through the external one.

2. Make the topic. The proxy does not make topics:

   ```sh
   podman exec redpanda rpk topic create orders --partitions 3
   ```

3. Run the example:

   ```sh
   go run ./examples/kafka-raw-first              # from the repo root
   go run ./examples/kafka-raw-first -keep        # keep the data folder and say where it is
   go run ./examples/kafka-raw-first -topic other # another topic, which must exist
   ```

   Each run writes nine orders to the topic. To see the same output as
   below, use a new topic each time, or delete the topic and make it again
   (`rpk topic delete orders`).

4. Stop Redpanda: `podman rm -f redpanda`.

The flags `-brokers` (default `127.0.0.1:19092`) and `-proxy` (default
`http://127.0.0.1:18082`) choose another cluster. A Confluent REST Proxy
works as the proxy too.

## Files

- [`orders.sql`](orders.sql): the pipeline.
- [`main.go`](main.go): writes the orders, runs the pipeline three times,
  and prints the decisions and the tables.

## The pipeline

```sql
CREATE OR REFRESH STREAMING TABLE orders_raw AS
SELECT * FROM STREAM read_kafka('demo', 'orders',
  maxRecordsPerEpoch => 100000, maxBytesPerEpoch => '32MiB');

CREATE OR REFRESH STREAMING TABLE orders AS
SELECT CAST(get_json_object(value, '$.order_id') AS BIGINT) AS order_id,
       get_json_object(value, '$.customer') AS customer,
       CAST(get_json_object(value, '$.amount') AS DECIMAL(10, 2)) AS amount,
       timestamp AS ordered_at
FROM STREAM(orders_raw);

CREATE OR REFRESH MATERIALIZED VIEW revenue AS
SELECT customer, count(*) AS orders, sum(amount) AS revenue
FROM orders
GROUP BY customer;
```

- `orders_raw` keeps each record as Kafka gave it: `topic`, `partition`,
  `offset`, `key`, `value` and the broker's `timestamp`.
- `orders` parses the JSON value. The record timestamp becomes the time of
  the order, which a watermark can use.
- `revenue` is the aggregate.
- `'demo'` is a connection profile. The program sets
  `STREAM_KAFKA_DEMO_BROKERS` and `STREAM_KAFKA_DEMO_TLS=false` from its
  flags. SQL never holds an address or a credential.

## What it does

1. **Run 1.** Six orders go to the topic. The raw table reads six records
   from Kafka. The other tables are computed from it.
2. **Run 2.** Three more orders arrive. The raw table reads only the three
   new records. Bob's revenue goes up by 150, and dave is new.
3. **Run 3.** The `orders` query is edited to parse the `channel` field
   too. The engine prints its decisions:

   ```
   Decisions:
     orders_raw  unchanged  same definition and schema
     orders      recompute  definition changed, but it only adds columns: the other columns keep their values
     revenue     keep       an input changed (orders), but not the rows this table reads: it keeps its rows and is not computed again

   Records read from Kafka: 0
   ```

   `orders` is computed again from `orders_raw`. The old orders get their
   channel too. Kafka is not read, so this works even after retention has
   removed the records from the topic.

## Why a raw table first

A table that reads Kafka directly cannot be computed again once retention
passes: the records it needs are gone, and the read fails. With a raw
table first, only `orders_raw` reads Kafka. Its query is `SELECT *`, so it
seldom changes. Every query you will edit reads the raw table.

See [the Kafka source](../../source/kafka/README.md) for the settings and
the limits.

## Apply tombstones from a compacted topic

[compacted.sql](compacted.sql) is a separate pipeline for a keyed
`customers` topic on the same `demo` profile. The Go command above runs
`orders.sql`. Use the compacted example when each value replaces the
previous value for that customer.

The raw table keeps the key, value and broker offset. AUTO CDC uses
`KEYS (key)` and `SEQUENCE BY offset`. Give each customer a non-null key
and always send that key to the same partition. Offsets from different
partitions do not define an order. Keep the partition mapping stable.

| Offset | Key | Value | Effect on customers |
| --- | --- | --- | --- |
| 0 | alice | old | Insert alice |
| 7 | bob | kept | Insert bob |
| 9 | alice | NULL | Delete alice |

`APPLY AS DELETE WHEN value IS NULL` matches a Kafka tombstone. A zero-byte
string is a value and keeps the customer. Gaps need no special handling.
Retain tombstones long enough for the reader to catch up after an outage.
Compaction can remove a change before the raw table sees it.

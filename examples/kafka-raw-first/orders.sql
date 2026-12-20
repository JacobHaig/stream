-- Bronze: every record of the topic, as Kafka gave it, with its partition,
-- offset and the broker's timestamp. Kafka forgets: once retention passes,
-- the records are gone. This table keeps them, so every table below reads
-- it and never Kafka.
CREATE OR REFRESH STREAMING TABLE orders_raw AS
SELECT * FROM STREAM read_kafka('demo', 'orders',
  maxRecordsPerEpoch => 100000, maxBytesPerEpoch => '32MiB');

-- Silver: the JSON value parsed into columns. The record timestamp becomes
-- the time of the order.
CREATE OR REFRESH STREAMING TABLE orders AS
SELECT CAST(get_json_object(value, '$.order_id') AS BIGINT) AS order_id,
       get_json_object(value, '$.customer') AS customer,
       CAST(get_json_object(value, '$.amount') AS DECIMAL(10, 2)) AS amount,
       timestamp AS ordered_at
FROM STREAM(orders_raw);

-- Gold: the orders and the revenue of each customer.
CREATE OR REFRESH MATERIALIZED VIEW revenue AS
SELECT customer, count(*) AS orders, sum(amount) AS revenue
FROM orders
GROUP BY customer;

-- Every table of this pipeline has a Delta copy beside it ('delta.copy' =
-- 'true'): a Delta Lake table at <table location>_delta that Spark,
-- DuckDB, delta-rs and Polars read. stream writes it in the same epoch
-- as the table, after every commit.

-- Bronze: every order event, as it arrived. The hints give the columns
-- exact types: a DECIMAL is read from its digits, never through a double.
CREATE OR REFRESH STREAMING TABLE order_events
TBLPROPERTIES ('delta.copy' = 'true')
AS SELECT *, CAST(note AS BINARY) AS note_bytes
FROM STREAM read_files('landing/', format => 'json',
  schemaHints => 'order_id BIGINT, seq BIGINT, amount DECIMAL(10, 2), placed_at TIMESTAMP, ship_on DATE, express BOOLEAN, weight_kg DOUBLE');

-- Silver: the latest version of each order. An event with op = 'cancel'
-- deletes the order; a later event updates it. In the copy an update and
-- a delete remove a file and add another. Its copy writes a Delta
-- checkpoint every 2 versions (the default is 10), so that a reader
-- opens it from a checkpoint.
CREATE OR REFRESH STREAMING TABLE orders
TBLPROPERTIES ('delta.copy' = 'true', 'delta.copy.checkpointInterval' = '2');

CREATE FLOW orders_cdc AS AUTO CDC INTO orders
FROM STREAM(order_events)
KEYS (order_id)
APPLY AS DELETE WHEN op = 'cancel'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 1;

-- Every version of each order, with the sequence it started and ended at.
CREATE OR REFRESH STREAMING TABLE order_history
TBLPROPERTIES ('delta.copy' = 'true');

CREATE FLOW order_history_cdc AS AUTO CDC INTO order_history
FROM STREAM(order_events)
KEYS (order_id)
APPLY AS DELETE WHEN op = 'cancel'
SEQUENCE BY seq
COLUMNS (order_id, customer, amount, status)
STORED AS SCD TYPE 2;

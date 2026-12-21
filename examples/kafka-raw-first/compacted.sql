-- Each customer has a non-null key and always goes to the same partition.
-- Keep the original offset and NULL tombstones in the raw table.
CREATE OR REFRESH STREAMING TABLE customers_raw AS
SELECT * FROM STREAM read_kafka('demo', 'customers');

CREATE OR REFRESH STREAMING TABLE customers;

CREATE FLOW customer_changes AS AUTO CDC INTO customers
FROM STREAM(customers_raw)
KEYS (key)
APPLY AS DELETE WHEN value IS NULL
SEQUENCE BY offset
COLUMNS (key, value)
STORED AS SCD TYPE 1;

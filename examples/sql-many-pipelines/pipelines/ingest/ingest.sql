-- Pipeline "ingest": read the input files and store two tables.

-- Every order with an amount above zero.
CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT amount_is_positive EXPECT (amount > 0) ON VIOLATION DROP ROW
) AS
SELECT * FROM STREAM read_files('landing/orders/', format => 'json');

-- The latest version of each customer (AUTO CDC, SCD type 1).
CREATE OR REFRESH STREAMING TABLE customers;

CREATE FLOW customers_cdc AS AUTO CDC INTO customers
FROM STREAM read_files('landing/customers/', format => 'csv')
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 1;

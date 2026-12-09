-- Silver: the latest version of each customer (AUTO CDC, SCD type 1).
-- KEYS says which changes are about the same customer; SEQUENCE BY says
-- which change is newer; a change with op = 'delete' deletes the customer.
-- The op and seq columns are not stored.
CREATE OR REFRESH STREAMING TABLE customers;

CREATE FLOW customers_cdc AS AUTO CDC INTO customers
FROM STREAM(customer_changes)
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 1;

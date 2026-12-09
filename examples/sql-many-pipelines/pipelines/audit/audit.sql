-- Pipeline "audit": reads the order files itself, not the tables of
-- "ingest". It depends on no other pipeline, so the engine runs it at the
-- same time as "ingest".

-- Every order of 100 or more.
CREATE OR REFRESH STREAMING TABLE large_orders AS
SELECT * FROM STREAM read_files('landing/orders/', format => 'json')
WHERE amount >= 100;

-- The number of large orders of each customer.
CREATE OR REFRESH MATERIALIZED VIEW large_orders_per_customer AS
SELECT customer_id, count(*) AS large_orders
FROM large_orders
GROUP BY customer_id;

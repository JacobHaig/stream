-- Pipeline "reports": reads the tables orders and customers of pipeline
-- "ingest" by name. So the engine runs it after "ingest".

-- The total amount each customer spent.
CREATE OR REFRESH MATERIALIZED VIEW spend_per_customer AS
SELECT customer_id, sum(amount) AS spent
FROM orders
GROUP BY customer_id;

-- The total per region: each order joined with its customer.
CREATE OR REFRESH MATERIALIZED VIEW revenue_per_region AS
SELECT region, sum(amount) AS revenue
FROM orders JOIN customers ON customer_id = id
GROUP BY region;

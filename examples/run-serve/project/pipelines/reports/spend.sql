-- The total spend of each customer. It reads the table orders of the
-- pipeline ingest by its name, so reports runs after ingest.
CREATE OR REFRESH MATERIALIZED VIEW spend_per_customer AS
SELECT customer_id, sum(amount) AS spent
FROM orders
GROUP BY customer_id;

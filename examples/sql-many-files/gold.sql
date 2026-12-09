-- Gold: the total amount each customer spent. A materialized view is kept
-- up to date when orders changes.
CREATE OR REFRESH MATERIALIZED VIEW spend_per_customer AS
SELECT customer_id, sum(amount) AS spent, count(*) AS orders
FROM orders
GROUP BY customer_id;

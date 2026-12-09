-- Gold: reports, kept up to date as the silver tables change.

-- An aggregate: the total amount and the number of orders of each customer.
CREATE OR REFRESH MATERIALIZED VIEW spend_per_customer AS
SELECT customer_id, sum(amount) AS spent, count(*) AS orders
FROM orders
GROUP BY customer_id;

-- A join: each order with its customer, then the total per region. An
-- order whose customer does not exist (or was deleted) has no match, so it
-- is not counted.
CREATE OR REFRESH MATERIALIZED VIEW revenue_per_region AS
SELECT region, sum(amount) AS revenue
FROM orders JOIN customers ON customer_id = id
GROUP BY region;

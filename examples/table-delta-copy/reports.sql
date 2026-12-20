-- Gold: reports over the orders, kept up to date as orders change.

-- The revenue of each day, an exact DECIMAL sum.
CREATE OR REFRESH MATERIALIZED VIEW revenue_per_day
TBLPROPERTIES ('delta.copy' = 'true')
AS SELECT ship_on, sum(amount) AS revenue, count(*) AS orders
FROM orders
GROUP BY ship_on;

-- The status of each order, without its key, so the same row is there
-- more than once. In the copy a row that is there twice is two rows.
CREATE OR REFRESH MATERIALIZED VIEW statuses
TBLPROPERTIES ('delta.copy' = 'true')
AS SELECT status, express FROM orders;

-- The same rows, each distinct row once with its count in _weight.
CREATE OR REFRESH MATERIALIZED VIEW status_counts
TBLPROPERTIES ('delta.copy' = 'true', 'delta.copy.weights' = 'column')
AS SELECT status, express FROM orders;

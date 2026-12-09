-- Silver: the orders with an amount above zero. The rule drops the other
-- rows and counts them. It reads orders_raw, a table of bronze.sql.
CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT amount_is_positive EXPECT (amount > 0) ON VIOLATION DROP ROW
) AS
SELECT order_id, customer_id, amount FROM STREAM(orders_raw);

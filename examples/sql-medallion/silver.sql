-- Silver: the orders that can be used. Two rules check each order:
--   amount_is_positive drops an order whose amount is not above zero;
--   has_customer only counts an order with no customer id (a rule with no
--   ON VIOLATION clause keeps the row: it warns).
CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT amount_is_positive EXPECT (amount > 0) ON VIOLATION DROP ROW,
  CONSTRAINT has_customer EXPECT (customer_id IS NOT NULL)
) AS
SELECT order_id, customer_id, amount FROM STREAM(orders_raw);

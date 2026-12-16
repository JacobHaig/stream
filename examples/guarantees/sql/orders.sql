CREATE OR REFRESH STREAMING TABLE orders (
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION QUARANTINE,
  CONSTRAINT one_per_order GATE (unique(order_id)) ON VIOLATION FAIL UPDATE
)
CONTRACT (
  order_id BIGINT NOT NULL,
  amount BIGINT NOT NULL,
  VERSION '1.0',
  ON VIOLATION FAIL
)
AS SELECT order_id, amount FROM STREAM read_files('landing/', format => 'json');

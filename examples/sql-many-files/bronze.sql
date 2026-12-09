-- Bronze: every order, as it arrived in the files under landing/orders/.
CREATE OR REFRESH STREAMING TABLE orders_raw AS
SELECT * FROM STREAM read_files('landing/orders/', format => 'json');

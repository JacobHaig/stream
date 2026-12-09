-- One streaming table: every order in the files under landing/orders/.
-- The schema comes from the data; no column is declared.
CREATE OR REFRESH STREAMING TABLE orders AS
SELECT * FROM STREAM read_files('landing/orders/', format => 'json');
